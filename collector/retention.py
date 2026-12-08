import logging
import os
import shutil
import zipfile
from pathlib import Path

from blake3 import blake3

from .config import DEFAULT_ORIGINALS_LIMIT_BYTES
from .source import now_ms
from .storage import BLAKE3_HASH, _file_io, _matches_content, _sync_directory
from .thread_queue import THREAD_JOIN


log = logging.getLogger(__name__)

THREAD_PURGE_PENDING = f"""EXISTS (
    SELECT 1 FROM media_occurrences o JOIN thread_controls t ON {THREAD_JOIN}
    WHERE o.media_id = m.id AND t.state = 'purging'
)"""


def archive_path(directory: Path, archive_id: int) -> Path:
    path = directory / 'archives' / f'{archive_id}.zip'
    if path.resolve() != path:
        raise OSError('Archive path is not a regular local path')
    return path


def original_path(directory: Path, media) -> Path:
    digest = media['blake3']
    if not BLAKE3_HASH.fullmatch(digest):
        raise OSError('Invalid media hash')
    expected = f'blake3/{digest[:2]}/{digest}'
    path = directory / 'media' / expected
    if media['storage_key'] != expected or path.resolve() != path:
        raise OSError('Invalid media path')
    return path


def _write_archive(directory, archive_id, items, min_free_bytes, check=lambda: None):
    check()
    path = archive_path(directory, archive_id)
    temporary = path.with_suffix('.part')
    if temporary.resolve() != temporary:
        raise OSError('Invalid temporary archive path')
    if shutil.disk_usage(directory).free < sum(item['size'] for item in items) + min_free_bytes + 65536:
        raise OSError('Insufficient temporary space to archive media')
    path.parent.mkdir(mode=0o700, exist_ok=True)
    with temporary.open('xb') as stream:
        with zipfile.ZipFile(stream, 'w', zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
            for item in items:
                with original_path(directory, item).open('rb') as source:
                    with archive.open(item['blake3'], 'w', force_zip64=True) as target:
                        shutil.copyfileobj(source, target, length=1024 * 1024)
        stream.flush()
        os.fsync(stream.fileno())
    with zipfile.ZipFile(temporary) as archive:
        for item in items:
            with archive.open(item['blake3']) as source:
                digest = blake3()
                size = 0
                for chunk in iter(lambda: source.read(1024 * 1024), b''):
                    digest.update(chunk)
                    size += len(chunk)
                if size != item['size'] or digest.hexdigest() != item['blake3']:
                    raise OSError(f'Archive verification failed for media {item["id"]}')
    check()
    os.replace(temporary, path)
    _sync_directory(path.parent)
    return path.stat().st_size


def _remove_paths(paths, check=lambda: None):
    for path in paths:
        check()
        path.unlink(missing_ok=True)
        if path.parent.is_dir():
            _sync_directory(path.parent)


def _restore_original(directory, media, min_free_bytes, check=lambda: None, current=lambda: True):
    check()
    path = original_path(directory, media)
    digest = media['blake3']
    expected_size = media['size']
    if _matches_content(path, digest, expected_size):
        return
    if shutil.disk_usage(directory).free < expected_size + min_free_bytes:
        raise OSError('Insufficient free disk space to restore media')
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_suffix('.restore-part')
    if temporary.resolve() != temporary:
        raise OSError('Invalid restore temporary path')
    temporary.unlink(missing_ok=True)
    try:
        with zipfile.ZipFile(archive_path(directory, media['archive_id'])) as archive:
            if archive.getinfo(digest).file_size != expected_size:
                raise OSError('Unexpected archived media size')
            with archive.open(digest) as source, temporary.open('xb') as output:
                shutil.copyfileobj(source, output, length=1024 * 1024)
                output.flush()
                os.fsync(output.fileno())
        if not _matches_content(temporary, digest, expected_size):
            raise OSError('Restored media hash does not match')
        check()
        os.replace(temporary, path)
        _sync_directory(path.parent)
    finally:
        if current():
            temporary.unlink(missing_ok=True)


def review_breakdown(relevant, irrelevant, unreviewed):
    counts = {'relevant': relevant, 'irrelevant': irrelevant, 'unreviewed': unreviewed}
    total = sum(counts.values())
    return {'total': total, **{
        label: {'count': count, 'percent': round(100 * count / total, 1) if total else 0.0}
        for label, count in counts.items()
    }}


def usage_rows(connection, policies=None):
    rows = {row['source_id']: dict(row) for row in connection.execute("""
        WITH saved AS (
            SELECT m.owner_source_id AS source_id,
                sum(m.size) FILTER (WHERE m.retention_state = 'original') AS original_bytes,
                sum(m.size) FILTER (WHERE m.retention_state = 'original' AND m.deletion_requested_at IS NOT NULL)
                    AS marked_bytes,
                count(*) FILTER (WHERE m.retention_state = 'original') AS original_count,
                count(*) FILTER (WHERE m.retention_state = 'archived') AS archive_count,
                count(*) FILTER (WHERE r.is_relevant = 1) AS relevant,
                count(*) FILTER (WHERE r.is_relevant = 0) AS irrelevant,
                count(*) FILTER (WHERE r.is_relevant IS NULL) AS unreviewed
            FROM media m LEFT JOIN media_review r ON r.media_id = m.id
            WHERE m.retention_state IN ('original', 'archived')
            GROUP BY m.owner_source_id
        ), archives AS (
            SELECT source_id, sum(size) AS archive_bytes
            FROM retention_archives WHERE state <> 'building' GROUP BY source_id
        ), sources AS (
            SELECT source_id FROM retention_sources
            UNION SELECT source_id FROM saved
            UNION SELECT source_id FROM archives
        )
        SELECT sources.source_id, s.originals_limit, s.archive_limit, s.batch_bytes, s.paused_reason,
            m.original_bytes, a.archive_bytes, m.marked_bytes, m.original_count, m.archive_count,
            m.relevant, m.irrelevant, m.unreviewed
        FROM sources
        LEFT JOIN retention_sources s ON s.source_id = sources.source_id
        LEFT JOIN saved m ON m.source_id IS sources.source_id
        LEFT JOIN archives a ON a.source_id = sources.source_id
    """)}
    for source_id, policy in (policies or {}).items():
        row = rows.setdefault(source_id, {'source_id': source_id})
        if row.get('originals_limit') is None:
            row.update(originals_limit=policy.originals_limit_bytes, archive_limit=policy.archive_limit_bytes,
                       batch_bytes=policy.batch_bytes)

    for row in rows.values():
        for field in ('originals_limit', 'archive_limit', 'batch_bytes', 'paused_reason'):
            row.setdefault(field, None)
        for field in ('original_bytes', 'archive_bytes', 'marked_bytes', 'original_count', 'archive_count'):
            row[field] = row.get(field) or 0
        row['review'] = review_breakdown(*(row.pop(label, None) or 0 for label in ('relevant', 'irrelevant', 'unreviewed')))
        for kind, limit_field in (('original', 'originals_limit'), ('archive', 'archive_limit')):
            limit = row[limit_field]
            row[f'{kind}_percent'] = round(100 * row[f'{kind}_bytes'] / limit, 1) if limit else None
    return sorted(rows.values(), key=lambda row: (row['source_id'] is None, row['source_id'] or ''))


def archive_statistics(connection, before=None, *, limit=30):
    rows = connection.execute("""
        WITH page AS (
            SELECT * FROM archive_inventory WHERE (? IS NULL OR archive_id < ?)
            ORDER BY archive_id DESC LIMIT ?
        ), ratings AS (
            SELECT i.archive_id,
                CASE WHEN page.removed_at IS NOT NULL OR r.media_id IS NULL
                     THEN i.last_rating ELSE r.is_relevant END AS rating
            FROM page JOIN archive_inventory_items i USING (archive_id)
            LEFT JOIN media_review r ON r.media_id = i.media_id
        )
        SELECT a.*, count(*) FILTER (WHERE r.rating = 1) AS relevant,
            count(*) FILTER (WHERE r.rating = 0) AS irrelevant,
            count(r.archive_id) FILTER (WHERE r.rating IS NULL) AS unreviewed
        FROM page a LEFT JOIN ratings r USING (archive_id)
        GROUP BY a.archive_id ORDER BY a.archive_id DESC
    """, (before, before, limit + 1)).fetchall()
    items = []
    for row in rows[:limit]:
        item = dict(row)
        item['review'] = review_breakdown(*(item.pop(key) for key in ('relevant', 'irrelevant', 'unreviewed')))
        items.append(item)
    return {'items': items, 'next_before': items[-1]['archive_id'] if len(rows) > limit else None}


class Retention:
    def __init__(self, db, storage, config):
        self.storage = storage
        self.db = db
        self.connection = db._db
        self.directory = storage.media_dir.parent
        self.config = config
        self.paused = {}
        self.retry_after = {}

    async def initialize(self):
        with self.db._transaction():
            self.connection.execute('DELETE FROM retention_sources')
            self.connection.executemany("""
                INSERT INTO retention_sources (source_id, originals_limit, archive_limit, batch_bytes)
                VALUES (?, ?, ?, ?)
            """, ((source_id, policy.originals_limit_bytes, policy.archive_limit_bytes, policy.batch_bytes)
                  for source_id, policy in self.config.retention_policies.items()))
        await self.recover()

    def _members(self, archive_id):
        return self.connection.execute('SELECT * FROM media WHERE archive_id = ?', (archive_id,)).fetchall()

    def _record_archive_inventory(self, archive_id):
        added = self.connection.execute("""
            INSERT OR IGNORE INTO archive_inventory (archive_id, source_id, size, created_at)
            SELECT id, source_id, size, created_at FROM retention_archives WHERE id = ?
        """, (archive_id,)).rowcount
        if added:
            self.connection.execute("""
                INSERT INTO archive_inventory_items (archive_id, blake3, media_id, last_rating)
                SELECT m.archive_id, m.blake3, m.id, r.is_relevant
                FROM media m LEFT JOIN media_review r ON r.media_id = m.id WHERE m.archive_id = ?
            """, (archive_id,))

    def _protected(self, archive_id):
        return self.config.protect_relevant and self.connection.execute("""
            SELECT 1 FROM media m JOIN media_review r ON r.media_id = m.id
            WHERE m.archive_id = ? AND r.is_relevant = 1 LIMIT 1
        """, (archive_id,)).fetchone() is not None

    def _has_restore(self, archive_id):
        return self.connection.execute("""
            SELECT 1 FROM media m JOIN media_restores r ON r.media_id = m.id
            WHERE m.archive_id = ? AND r.state = 'pending' LIMIT 1
        """, (archive_id,)).fetchone() is not None

    async def recover(self):
        rows = self.connection.execute("""
            SELECT a.*, NOT EXISTS (SELECT 1 FROM media m WHERE m.archive_id = a.id) AS empty
            FROM retention_archives a
            WHERE a.state <> 'ready' OR a.cleaned = 0
                OR NOT EXISTS (SELECT 1 FROM media m WHERE m.archive_id = a.id)
            ORDER BY a.id
        """).fetchall()
        for archive in rows:
            archive_id = archive['id']
            try:
                if archive['state'] == 'building':
                    await self._discard(archive_id)
                elif archive['state'] == 'purging' or archive['empty']:
                    self._purge(archive_id)
                else:
                    await self._clean_originals(archive_id)
            except (OSError, RuntimeError) as error:
                log.warning('archive_recovery_deferred archive=%s error=%s', archive_id, error)

    async def _discard(self, archive_id):
        path = archive_path(self.directory, archive_id)
        temporary = path.with_suffix('.part')
        await _file_io(_remove_paths, (temporary, path), self.storage.check_current)
        with self.db._transaction():
            self.connection.execute('UPDATE media SET archive_id = NULL WHERE archive_id = ?', (archive_id,))
            self.connection.execute('DELETE FROM retention_archives WHERE id = ?', (archive_id,))

    async def _clean_originals(self, archive_id):
        if not archive_path(self.directory, archive_id).is_file():
            raise OSError(f'Verified archive {archive_id} is missing')
        media = self._members(archive_id)
        await _file_io(_remove_paths, tuple(original_path(self.directory, item) for item in media),
                       self.storage.check_current)
        self.connection.execute('UPDATE retention_archives SET cleaned = 1 WHERE id = ?', (archive_id,))

    def _eligible(self, source_id):
        return self.connection.execute(f"""
            SELECT m.*, r.is_relevant FROM media m LEFT JOIN media_review r ON r.media_id = m.id
            WHERE m.owner_source_id = ? AND m.retention_state = 'original' AND m.archive_id IS NULL
                AND NOT {THREAD_PURGE_PENDING}
                AND NOT EXISTS (SELECT 1 FROM original_purge_items p WHERE p.media_id = m.id
                                AND p.state IN ('queued', 'deleting'))
                AND (? = 0 OR r.is_relevant IS NOT 1)
            ORDER BY (m.deletion_requested_at IS NULL),
                CASE r.is_relevant WHEN 0 THEN 0 WHEN 1 THEN 2 ELSE 1 END,
                m.first_saved_at, m.id
        """, (source_id, int(self.config.protect_relevant))).fetchall()

    def _set_pause(self, source_id, reason):
        previous = self.paused.get(source_id)
        if previous == reason:
            return
        if reason is None:
            self.paused.pop(source_id, None)
            log.info('retention_collection_resumed source=%s', source_id)
        else:
            self.paused[source_id] = reason
            log.warning('retention_collection_paused source=%s reason=%s', source_id, reason)
        self.connection.execute('UPDATE retention_sources SET paused_reason = ? WHERE source_id = ?',
                                (reason, source_id))

    async def _archive(self, source_id, items, *, manual=False):
        with self.db._transaction():
            archive_id = self.connection.execute("""
                INSERT INTO retention_archives (source_id, state, created_at) VALUES (?, 'building', ?)
            """, (source_id, now_ms())).lastrowid
            self.connection.executemany('UPDATE media SET archive_id = ? WHERE id = ?',
                                        ((archive_id, item['id']) for item in items))
        try:
            size = await _file_io(_write_archive, self.directory, archive_id, items, self.config.min_free_bytes,
                                  self.storage.check_current)
        except (OSError, EOFError, RuntimeError, ValueError, zipfile.BadZipFile):
            await self._discard(archive_id)
            raise
        with self.db._transaction():
            pending_purge = self.connection.execute(f"""
                SELECT 1 FROM media m WHERE m.archive_id = ? AND {THREAD_PURGE_PENDING} LIMIT 1
            """, (archive_id,)).fetchone()
            invalid = pending_purge or self._protected(archive_id) or (manual and self.connection.execute("""
                SELECT 1 FROM media WHERE archive_id = ? AND deletion_requested_at IS NULL LIMIT 1
            """, (archive_id,)).fetchone() is not None)
            if not invalid:
                self.connection.execute("UPDATE retention_archives SET state = 'ready', size = ? WHERE id = ?",
                                        (size, archive_id))
                self.connection.execute("""
                    UPDATE media SET retention_state = 'archived', retention_changed_at = ?, deletion_requested_at = NULL
                    WHERE archive_id = ?
                """, (now_ms(), archive_id))
                self._record_archive_inventory(archive_id)
        if invalid:
            await self._discard(archive_id)
            return
        log.info('media_archived source=%s archive=%s items=%s original_bytes=%s archive_bytes=%s',
                 source_id, archive_id, len(items), sum(item['size'] for item in items), size)
        await self._clean_originals(archive_id)

    def _purge(self, archive_id):
        path = archive_path(self.directory, archive_id)
        with self.db._transaction():
            if path.exists() and (self._protected(archive_id) or self._has_restore(archive_id)):
                self.connection.execute("UPDATE retention_archives SET state = 'ready' WHERE id = ?", (archive_id,))
                return False
            self._record_archive_inventory(archive_id)
            self.connection.execute("UPDATE retention_archives SET state = 'purging' WHERE id = ?", (archive_id,))
        # Keep the rating stable across the unlink. The committed purging state
        # makes this recoverable if the process exits before SQLite commits.
        with self.db._transaction():
            if path.exists() and (self._protected(archive_id) or self._has_restore(archive_id)):
                self.connection.execute("UPDATE retention_archives SET state = 'ready' WHERE id = ?", (archive_id,))
                return False
            preview_paths = []
            for item in self._members(archive_id):
                digest = item['blake3']
                if BLAKE3_HASH.fullmatch(digest):
                    preview = self.directory / 'web-previews' / 'v1' / digest[:2] / f'{digest}.webp'
                    if preview.resolve() == preview and preview.exists():
                        preview_paths.append(preview)
            _remove_paths((*preview_paths, path), self.storage.check_current)
            self.connection.execute("""
                UPDATE media SET archive_id = NULL, retention_state = 'deleted', retention_changed_at = ?
                WHERE archive_id = ?
            """, (now_ms(), archive_id))
            self.connection.execute("""
                UPDATE archive_inventory_items
                SET last_rating = (SELECT is_relevant FROM media_review WHERE media_id = archive_inventory_items.media_id)
                WHERE archive_id = ? AND media_id IS NOT NULL
            """, (archive_id,))
            self.connection.execute('UPDATE archive_inventory SET removed_at = ? WHERE archive_id = ?', (now_ms(), archive_id))
            self.connection.execute('DELETE FROM retention_archives WHERE id = ?', (archive_id,))
        log.info('archive_purged archive=%s', archive_id)
        return True

    def _trim_archives(self, source_id, limit):
        archives = self.connection.execute("""
            SELECT id, size, cleaned, state FROM retention_archives WHERE source_id = ? AND state <> 'building'
            ORDER BY created_at, id
        """, (source_id,)).fetchall()
        total = sum(row['size'] for row in archives)
        for archive in archives:
            if total <= limit:
                break
            if archive['cleaned'] and archive['state'] == 'ready' and self._purge(archive['id']):
                total -= archive['size']
        return total <= limit

    async def restore_pending(self):
        requests = self.connection.execute(f"""
            SELECT m.*, a.state AS archive_state
            FROM media_restores r JOIN media m ON m.id = r.media_id
            LEFT JOIN retention_archives a ON a.id = m.archive_id
            WHERE r.state = 'pending' AND NOT {THREAD_PURGE_PENDING} ORDER BY r.requested_at, m.id LIMIT 4
        """).fetchall()
        for media in requests:
            media_id, source_id, archive_id = media['id'], media['owner_source_id'], media['archive_id']
            policy = self.config.retention_policies.get(source_id)
            limit = policy.originals_limit_bytes if policy else DEFAULT_ORIGINALS_LIMIT_BYTES
            original_bytes = self.connection.execute("""
                SELECT coalesce(sum(size), 0) FROM media
                WHERE owner_source_id IS ? AND retention_state = 'original'
            """, (source_id,)).fetchone()[0]
            error = None
            if media['retention_state'] != 'archived' or media['archive_state'] != 'ready':
                error = 'archive_unavailable'
            elif (original_bytes + media['size']) * 100 >= limit * 95:
                error = 'originals_quota'
            else:
                try:
                    await _file_io(_restore_original, self.directory, media, self.config.min_free_bytes,
                                   self.storage.check_current, self.storage.current)
                except (OSError, KeyError, RuntimeError, zipfile.BadZipFile) as exc:
                    error = 'restore_io'
                    log.warning('media_restore_io_error media=%s archive=%s error=%s', media_id, archive_id, exc)
            if error:
                self.connection.execute("UPDATE media_restores SET state = 'failed', error = ? WHERE media_id = ?",
                                        (error, media_id))
                log.warning('media_restore_failed media=%s archive=%s reason=%s', media_id, archive_id, error)
                continue
            with self.db._transaction():
                self.connection.execute("""
                    UPDATE media SET archive_id = NULL, retention_state = 'original',
                        retention_changed_at = ?, deletion_requested_at = NULL WHERE id = ?
                """, (now_ms(), media_id))
                self.connection.execute('DELETE FROM media_restores WHERE media_id = ?', (media_id,))
            log.info('media_restored media=%s archive=%s bytes=%s', media_id, archive_id, media['size'])
            if not self._members(archive_id):
                try:
                    self._purge(archive_id)
                except OSError as exc:
                    log.warning('empty_archive_cleanup_deferred archive=%s error=%s', archive_id, exc)

    async def maintain(self, source_id, *, incoming=0):
        policy = self.config.retention_policies[source_id]
        used = self.connection.execute("""
            SELECT coalesce(sum(size), 0) FROM media
            WHERE owner_source_id = ? AND retention_state = 'original'
        """, (source_id,)).fetchone()[0]
        fits = used + incoming <= policy.originals_limit_bytes
        high = used * 100 >= policy.originals_limit_bytes * 95
        if self.retry_after.get(source_id, 0) > now_ms():
            return fits and source_id not in self.paused

        marked_bytes = self.connection.execute("""
            SELECT coalesce(sum(m.size), 0) FROM media m LEFT JOIN media_review r ON r.media_id = m.id
            WHERE owner_source_id = ? AND retention_state = 'original'
                AND deletion_requested_at IS NOT NULL AND archive_id IS NULL
                AND (? = 0 OR r.is_relevant IS NOT 1)
        """, (source_id, int(self.config.protect_relevant))).fetchone()[0]
        immediate = marked_bytes >= policy.batch_bytes
        chosen = []
        if immediate:
            chosen = [item for item in self._eligible(source_id) if item['deletion_requested_at'] is not None]
        elif high or not fits:
            target = max(policy.batch_bytes, used + incoming - policy.originals_limit_bytes)
            selected = 0
            for item in self._eligible(source_id):
                chosen.append(item)
                selected += item['size']
                if selected >= target:
                    break
        try:
            archive_room = self._trim_archives(source_id, policy.archive_limit_bytes)
            if chosen and archive_room:
                await self._archive(source_id, chosen, manual=immediate)
                archive_room = self._trim_archives(source_id, policy.archive_limit_bytes)
                used = self.connection.execute("""
                    SELECT coalesce(sum(size), 0) FROM media
                    WHERE owner_source_id = ? AND retention_state = 'original'
                """, (source_id,)).fetchone()[0]
            high = used * 100 >= policy.originals_limit_bytes * 95
            fits = used + incoming <= policy.originals_limit_bytes
            reason = None
            if high or not fits:
                reason = ('archive_quota_blocked' if not archive_room else
                          'protected_or_insufficient_media' if not self._eligible(source_id) or not fits else None)
            self._set_pause(source_id, reason)
            return fits and reason is None
        except (OSError, EOFError, RuntimeError, ValueError, zipfile.BadZipFile) as error:
            self.retry_after[source_id] = now_ms() + 30_000
            log.error('retention_failed source=%s error=%s', source_id, error)
            if high or not fits:
                self._set_pause(source_id, 'archive_io_error')
            return fits and source_id not in self.paused

    def existing_state(self, digest):
        row = self.connection.execute('SELECT retention_state FROM media WHERE blake3 = ?', (digest,)).fetchone()
        return row['retention_state'] if row is not None else None
