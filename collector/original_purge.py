import json
import logging
from uuid import uuid4

from .config import MANUAL_SOURCE_ID
from .retention import THREAD_PURGE_PENDING, _remove_paths, original_path
from .source import now_ms


log = logging.getLogger(__name__)
_SELECTED_SOURCES = """
    (:sources IS NULL OR (
        m.owner_source_id IN (SELECT value FROM json_each(:sources))
        AND NOT EXISTS (
            SELECT 1 FROM media_occurrences o WHERE o.media_id = m.id
              AND o.source_id NOT IN (SELECT value FROM json_each(:sources))
        )
    ))
"""
_ELIGIBLE = f"""
    m.retention_state = 'original' AND m.archive_id IS NULL AND r.is_relevant = 0
    AND NOT {THREAD_PURGE_PENDING} AND {_SELECTED_SOURCES}
"""


def source_selection(argument, connection, configured):
    if not argument:
        return None
    groups = [part.strip().split() for part in argument.split(',')]
    if any(not names for names in groups):
        raise ValueError('Укажите ID источников через запятую или пробел. Для всех источников оставьте команду без аргументов.')
    names = tuple(dict.fromkeys(name for group in groups for name in group))
    known = set(configured) | {MANUAL_SOURCE_ID}
    known.update(row[0] for row in connection.execute("""
        SELECT source_id FROM scan_scopes UNION SELECT source_id FROM media_occurrences
        UNION SELECT source_id FROM retention_sources
    """))
    if names_not_found := set(names) - known:
        raise ValueError('Неизвестные ID источников: ' + ', '.join(sorted(names_not_found)))
    return names


def candidates(connection, sources):
    return connection.execute(f"""
        SELECT m.id, m.blake3, m.size, r.version
        FROM media m JOIN media_review r ON r.media_id = m.id
        WHERE {_ELIGIBLE} AND NOT EXISTS (
            SELECT 1 FROM original_purge_items p WHERE p.media_id = m.id AND p.state IN ('queued', 'deleting')
        )
        ORDER BY m.id
    """, {'sources': json.dumps(sources) if sources else None}).fetchall()


def schedule(db, sources, items):
    batch = uuid4().hex
    selection = json.dumps(sources) if sources else None
    with db._transaction():
        accepted = db._db.executemany("""
            INSERT OR IGNORE INTO original_purge_items
                (batch_id, blake3, media_id, review_version, sources_json, state, next_at, size)
            SELECT ?, blake3, id, ?, ?, 'queued', ?, size FROM media WHERE id = ? AND blake3 = ?
        """, ((batch, row['version'], selection, now_ms(), row['id'], row['blake3'])
              for row in items)).rowcount
    return batch, accepted


def counts(connection, batch):
    removed, skipped, pending, size = connection.execute("""
        SELECT count(*) FILTER (WHERE state = 'deleted'), count(*) FILTER (WHERE state = 'skipped'),
            count(*) FILTER (WHERE state IN ('queued', 'deleting')),
            coalesce(sum(size) FILTER (WHERE state = 'deleted'), 0)
        FROM original_purge_items WHERE batch_id = ?
    """, (batch,)).fetchone()
    return removed, skipped, pending, size


def process(db, storage, *, batch=None, limit=64):
    connection = db._db
    rows = connection.execute("""
        SELECT * FROM original_purge_items
        WHERE state IN ('queued', 'deleting') AND next_at <= ? AND (? IS NULL OR batch_id = ?)
        ORDER BY next_at, batch_id, blake3 LIMIT ?
    """, (now_ms(), batch, batch, limit)).fetchall()
    for row in rows:
        try:
            _delete(db, storage, row)
        except (OSError, RuntimeError) as error:
            connection.execute("""
                UPDATE original_purge_items SET next_at = ? WHERE batch_id = ? AND blake3 = ?
            """, (now_ms() + 30_000, row['batch_id'], row['blake3']))
            log.warning('original_purge_retry batch=%s media=%s reason=%s', row['batch_id'], row['media_id'],
                        type(error).__name__)


def _delete(db, storage, row):
    key = row['batch_id'], row['blake3']
    connection = db._db
    with db._transaction():
        connection.execute("""
            UPDATE original_purge_items SET state = 'deleting' WHERE batch_id = ? AND blake3 = ?
        """, key)
    with db._transaction():
        media = connection.execute("""
            SELECT * FROM media WHERE id = ? AND blake3 = ? AND retention_state = 'original' AND archive_id IS NULL
        """, (row['media_id'], row['blake3'])).fetchone()
        state = 'skipped'
        if media:
            directory = storage.media_dir.parent
            path = original_path(directory, media)
            eligible = connection.execute(f"""
                SELECT 1 FROM media m JOIN media_review r ON r.media_id = m.id
                WHERE m.id = :media AND r.version = :version AND {_ELIGIBLE}
            """, {'media': media['id'], 'version': row['review_version'], 'sources': row['sources_json']}).fetchone()
            # A crash after the unlink can leave the intent committed and the file already gone.
            if eligible or (row['state'] == 'deleting' and not path.exists()):
                digest = media['blake3']
                preview = directory / 'web-previews' / 'v1' / digest[:2] / f'{digest}.webp'
                paths = [path]
                if preview.resolve() == preview:
                    paths.append(preview)
                _remove_paths(paths, storage.check_current)
                connection.execute("""
                    UPDATE media SET retention_state = 'deleted', retention_changed_at = ?, deletion_requested_at = NULL
                    WHERE id = ?
                """, (now_ms(), media['id']))
                state = 'deleted'
        connection.execute("""
            UPDATE original_purge_items SET state = ? WHERE batch_id = ? AND blake3 = ?
        """, (state, *key))
