import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from .config import MANUAL_SOURCE_ID
from .manual_queue import ManualQueue
from .schema import (
    EXPORT_HISTORY_SCHEMA, INITIAL_SCHEMA, RESTORATION_SCHEMA, RETENTION_SCHEMA, REVIEW_UNDO_SCHEMA,
    SCHEMA_VERSION, SOURCE_START_SCHEMA, TELEGRAM_SCHEMA, THREAD_QUEUE_SCHEMA,
)
from .thread_queue import SOURCE_ENABLED, THREAD_FIELDS, THREAD_JOIN, ThreadQueue


JOB_COLUMNS = """
    j.id, j.queued_at, j.attempts, j.staged_hash, j.staged_size, j.staged_media_type,
    j.staged_temp_name, o.source_id, o.source_type, o.namespace, o.locator_json,
    o.expected_size AS size, o.expected_media_type AS media_type, {thread_fields}
""".format(thread_fields=THREAD_FIELDS)

MANUAL_DOWNLOAD_ENABLED = f"""(o.source_id <> '{MANUAL_SOURCE_ID}' OR EXISTS (
    SELECT 1 FROM manual_threads m WHERE m.namespace = o.namespace
        AND m.board = json_extract(o.metadata_json, '$.board')
        AND m.thread_id = json_extract(o.metadata_json, '$.thread') AND m.state IN ('active', 'gone')
))"""
SOURCE_NOT_REMOVED = """NOT EXISTS (SELECT 1 FROM source_cleanup x WHERE x.source_id = o.source_id)"""

SAVE_OCCURRENCE = """
    INSERT INTO media_occurrences (
        namespace, external_key, source_type, source_id, locator_json, source_created_at,
        source_url, original_name, source_text, metadata_json, metadata_version,
        expected_size, expected_media_type, discovered_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT (namespace, external_key) DO UPDATE SET
        source_id = excluded.source_id,
        locator_json = excluded.locator_json,
        source_created_at = excluded.source_created_at,
        source_url = excluded.source_url,
        original_name = excluded.original_name,
        source_text = excluded.source_text,
        metadata_json = excluded.metadata_json,
        metadata_version = excluded.metadata_version,
        expected_size = excluded.expected_size,
        expected_media_type = excluded.expected_media_type
    RETURNING id
"""


def _json(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False)


def _job_from_row(row):
    job = dict(row)
    job["locator"] = json.loads(job.pop("locator_json"))
    stage = {
        "hash": job.pop("staged_hash"),
        "size": job.pop("staged_size"),
        "media_type": job.pop("staged_media_type"),
        "temp_name": job.pop("staged_temp_name"),
    }
    job["stage"] = stage if stage["hash"] is not None else None
    return job


class CollectorDB:
    def __init__(self, path, readonly=False, *, existing=False):
        uri = readonly or existing
        mode = "ro" if readonly else "rw"
        location = f"{Path(path).absolute().as_uri()}?mode={mode}" if uri else path
        self._db = sqlite3.connect(location, timeout=5, isolation_level=None, uri=uri)
        self._db.row_factory = sqlite3.Row
        self.threads = ThreadQueue(self._db)
        self.manual = ManualQueue(self._db)
        self._db.execute("PRAGMA foreign_keys = ON")
        if not readonly:
            self._db.execute("PRAGMA synchronous = FULL")

    def close(self):
        self._db.close()

    @contextmanager
    def _transaction(self):
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self._db.commit()
        except BaseException:
            self._db.rollback()
            raise

    def migrate(self):
        with self._transaction():
            version = self._db.execute("PRAGMA user_version").fetchone()[0]
            if version == SCHEMA_VERSION:
                return
            if version < 0 or version > SCHEMA_VERSION:
                raise ValueError(f"Unsupported database schema version: {version}")
            scripts = (INITIAL_SCHEMA, RETENTION_SCHEMA, RESTORATION_SCHEMA, THREAD_QUEUE_SCHEMA,
                       REVIEW_UNDO_SCHEMA, TELEGRAM_SCHEMA, EXPORT_HISTORY_SCHEMA, SOURCE_START_SCHEMA)
            for script in scripts[version:SCHEMA_VERSION]:
                for statement in script.split(";"):
                    if statement.strip():
                        self._db.execute(statement)
            self._db.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    def control(self, key):
        row = self._db.execute("SELECT value FROM collector_controls WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def set_control(self, key, value):
        self._db.execute("""
            INSERT INTO collector_controls VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value
        """, (key, value))

    def paused(self):
        return self.control('paused') == '1'

    def validate_scopes(self, scopes):
        known = {row['source_id']: row for row in self._db.execute("""
            SELECT DISTINCT source_id, source_type, namespace FROM scan_scopes
        """)}
        for scope in scopes:
            prior = known.get(scope.source_id)
            if prior and (prior["source_type"], prior["namespace"]) != (scope.source_type, scope.namespace):
                raise ValueError(f"Source {scope.source_id} changed type or namespace. Configure it with a new id.")

    def sync_scopes(self, scopes, now, configured_ids=None):
        with self._transaction():
            self.validate_scopes(scopes)
            if configured_ids is not None:
                previous = {row[0] for row in self._db.execute(
                    """SELECT DISTINCT source_id FROM scan_scopes WHERE enabled = 1
                       UNION SELECT DISTINCT o.source_id FROM media_occurrences o
                         JOIN download_jobs j ON j.occurrence_id = o.id
                         WHERE o.source_id <> ? AND o.media_id IS NULL AND j.state <> 'done'""",
                    (MANUAL_SOURCE_ID,),
                )}
                self._db.executemany("INSERT OR IGNORE INTO source_cleanup VALUES (?)",
                                     ((source_id,) for source_id in previous - set(configured_ids)))
            self._db.execute("UPDATE scan_scopes SET enabled = 0 WHERE enabled = 1")
            for scope in scopes:
                self._db.execute("""
                    INSERT INTO scan_scopes (source_id, scope_key, source_type, namespace, enabled, next_at, start_at_ms)
                    VALUES (?, ?, ?, ?, 1, ?, ?)
                    ON CONFLICT (source_id, scope_key) DO UPDATE SET enabled = 1, start_at_ms = excluded.start_at_ms
                """, (scope.source_id, scope.scope_key, scope.source_type, scope.namespace, now, scope.start_at_ms))

    def reset_interrupted(self):
        self._db.execute("UPDATE download_jobs SET state = 'waiting' WHERE state = 'downloading'")

    def reschedule_config(self, now, manual_interval):
        with self._transaction():
            self._db.execute("""
                UPDATE scan_scopes SET next_at = ?, cursor_json = CASE WHEN cursor_json IS NULL THEN NULL
                    ELSE json_set(cursor_json, '$.nextListAt', ?) END
                WHERE enabled = 1 AND source_type IN ('4chan', '2ch')
            """, (now, now))
            self._db.execute("""
                UPDATE scan_scopes SET next_at = ? WHERE enabled = 1 AND source_type IN ('rule34', 'e621')
            """, (now,))
            if manual_interval is not None:
                self._db.execute("""
                    UPDATE manual_threads SET next_at = min(next_at, ?) WHERE state = 'active'
                """, (now + manual_interval,))

    def due_scopes(self, now, paused_namespaces=(), limit=-1, paused_sources=()):
        rows = self._db.execute("""
            SELECT * FROM scan_scopes
            WHERE enabled = 1 AND next_at <= ?
                AND source_id NOT IN (SELECT source_id FROM source_cleanup)
                AND namespace NOT IN (SELECT value FROM json_each(?))
                AND source_id NOT IN (SELECT value FROM json_each(?))
            ORDER BY next_at, source_id, scope_key LIMIT ?
        """, (now, _json(tuple(paused_namespaces)), _json(tuple(paused_sources)), limit))
        scopes = []
        for row in rows:
            scope = dict(row)
            cursor_json = scope.pop("cursor_json")
            scope["cursor"] = json.loads(cursor_json) if cursor_json is not None else None
            scopes.append(scope)
        return scopes

    def pending_count(self, paused_sources=(), *, manual=None):
        return self._db.execute(f"""
            SELECT count(*) FROM download_jobs AS j
            JOIN media_occurrences AS o ON o.id = j.occurrence_id
            LEFT JOIN thread_controls t ON {THREAD_JOIN}
            WHERE j.state IN ('waiting', 'downloading', 'staged')
                AND t.state IS NULL
                AND {MANUAL_DOWNLOAD_ENABLED}
                AND {SOURCE_NOT_REMOVED}
                AND {SOURCE_ENABLED}
                AND o.source_id NOT IN (SELECT value FROM json_each(?))
                AND (? IS NULL OR (o.source_id = ?) = ?)
        """, (_json(tuple(paused_sources)), manual, MANUAL_SOURCE_ID, manual)).fetchone()[0]

    def commit_scan(self, scope, occurrences, cursor, next_at, queue_limit, now, offset=0, warning=None, paused_sources=()):
        source_id, scope_key = scope["source_id"], scope["scope_key"]
        with self._transaction():
            identity = self._db.execute("""
                SELECT source_type, namespace FROM scan_scopes
                WHERE source_id = ? AND scope_key = ? AND enabled = 1
            """, (source_id, scope_key)).fetchone()
            if identity is None:
                raise ValueError(f"Unknown scan scope: {source_id}/{scope_key}")

            if self.paused():
                return False, offset
            if self.source_removed(source_id):
                return True, offset
            done, offset = self._save_discovered(identity, source_id, scope_key, occurrences,
                                                 queue_limit, now, offset, paused_sources)
            if not done:
                return False, offset

            self._db.execute("""
                UPDATE scan_scopes SET cursor_json = ?, next_at = ?, attempts = 0,
                    last_success_at = ?, last_error = ? WHERE source_id = ? AND scope_key = ?
            """, (_json(cursor), next_at, now, warning, source_id, scope_key))
            return True, len(occurrences)

    def _save_discovered(self, identity, source_id, board, occurrences, queue_limit, now, offset, paused_sources):
        namespace = identity["namespace"]
        ordinary = source_id != MANUAL_SOURCE_ID
        available = queue_limit - self.pending_count(paused_sources, manual=not ordinary)
        manual = self.manual.active_ids(namespace, board) if ordinary else set()
        controls = {row["thread_id"]: row["state"] for row in self._db.execute("""
            SELECT thread_id, state FROM thread_controls WHERE namespace = ? AND board = ?
        """, (namespace, board))}
        for index in range(offset, len(occurrences)):
            occurrence = occurrences[index]
            number = occurrence.metadata.get("thread")
            thread = number if type(number) is int else None
            state = controls.get(thread)
            if thread in manual or (state and state != "paused"):
                continue
            prior = self._db.execute(f"""
                SELECT o.source_id, j.state, {SOURCE_ENABLED} AS active
                FROM media_occurrences AS o JOIN download_jobs AS j ON j.occurrence_id = o.id
                WHERE o.namespace = ? AND o.external_key = ?
            """, (namespace, occurrence.external_key)).fetchone()
            rebind = prior and not prior["active"] and prior["state"] in ("waiting", "staged", "failed", "unavailable")
            promote = prior and not ordinary and prior["state"] == "waiting" and prior["source_id"] != source_id
            needs_slot = not prior or promote or (rebind and prior["state"] in ("waiting", "staged"))
            if needs_slot and available <= 0 and state != "paused":
                return False, index
            owner = source_id if not prior or rebind or promote else prior["source_id"]
            occurrence_id = self._db.execute(SAVE_OCCURRENCE, (
                namespace, occurrence.external_key, identity["source_type"], owner,
                _json(occurrence.locator), occurrence.source_created_at, occurrence.source_url,
                occurrence.original_name, occurrence.text, _json(occurrence.metadata), occurrence.metadata_version,
                occurrence.size, occurrence.media_type, now,
            )).fetchone()[0]
            if not prior:
                self._db.execute("""
                    INSERT INTO download_jobs (occurrence_id, state, next_at, queued_at)
                    VALUES (?, 'waiting', ?, ?)
                """, (occurrence_id, now, now))
            if needs_slot and state != "paused":
                available -= 1
        return True, len(occurrences)

    def commit_manual(self, row, result, next_at, queue_limit, now, offset, paused_sources):
        key = (row['namespace'], row['board'], row['thread_id'])
        with self._transaction():
            current = self.manual.row(key)
            if current['state'] != 'active' or current['generation'] != row['generation'] or self.threads.state(key):
                return True, offset
            if self.paused():
                return False, offset
            identity = {'source_type': key[0], 'namespace': key[0]}
            done, offset = self._save_discovered(identity, MANUAL_SOURCE_ID, key[1], result.occurrences,
                                                 queue_limit, now, offset, paused_sources)
            if done:
                self._db.execute("""
                    UPDATE manual_threads SET cursor_json = ?, next_at = ?, attempts = 0, last_error = NULL
                    WHERE namespace = ? AND board = ? AND thread_id = ?
                """, (_json(result.cursor), next_at, *key))
            return done, offset

    def set_scan_error(self, scope, error, next_at):
        self._db.execute("""
            UPDATE scan_scopes SET last_error = ?, next_at = ?, attempts = attempts + 1
            WHERE source_id = ? AND scope_key = ?
        """, (error, next_at, scope["source_id"], scope["scope_key"]))

    def pause_namespace(self, namespace, until, error):
        self._db.execute("""
            INSERT INTO namespace_pauses (namespace, until_at, error) VALUES (?, ?, ?)
            ON CONFLICT (namespace) DO UPDATE SET until_at = excluded.until_at, error = excluded.error
            WHERE excluded.until_at >= namespace_pauses.until_at
        """, (namespace, until, error))

    def get_namespace_pauses(self, now):
        rows = self._db.execute("""
            SELECT namespace, until_at AS until, error FROM namespace_pauses
            WHERE until_at > ? ORDER BY until_at, namespace
        """, (now,))
        return [dict(row) for row in rows]

    def get_pending(self, now, active_source_ids, limit, paused_namespaces=()):
        active_source_ids = tuple(active_source_ids)
        if not active_source_ids or limit <= 0:
            return []

        candidates = f"""FROM download_jobs AS j
            JOIN media_occurrences AS o ON o.id = j.occurrence_id
            LEFT JOIN thread_controls t ON {THREAD_JOIN}
            WHERE j.state = 'waiting' AND j.next_at <= ? AND {SOURCE_ENABLED}
                AND t.state IS NULL
                AND {MANUAL_DOWNLOAD_ENABLED}
                AND {SOURCE_NOT_REMOVED}
                AND o.source_id IN (SELECT value FROM json_each(?))
                AND o.namespace NOT IN (SELECT value FROM json_each(?))
        """
        params = (now, _json(active_source_ids), _json(tuple(paused_namespaces)))
        if self._db.execute(f"SELECT 1 {candidates} LIMIT 1", params).fetchone() is None:
            return []

        with self._transaction():
            if self.paused():
                return []
            rows = self._db.execute(f"""
                SELECT {JOB_COLUMNS} {candidates} ORDER BY j.next_at, j.id LIMIT ?
            """, (*params, limit)).fetchall()
            self._db.executemany("UPDATE download_jobs SET state = 'downloading' WHERE id = ?",
                                 ((row["id"],) for row in rows))
            return [_job_from_row(row) for row in rows]

    def stage(self, job_id, stage):
        result = self._db.execute("""
            UPDATE download_jobs SET state = 'staged', staged_hash = ?, staged_size = ?,
                staged_media_type = ?, staged_temp_name = ? WHERE id = ? AND state = 'downloading'
        """, (stage["hash"], stage["size"], stage["media_type"], stage["temp_name"], job_id))
        if not result.rowcount:
            raise ValueError(f"Download job {job_id} is not active")

    def get_staged(self, *, include_blocked=True):
        rows = self._db.execute(f"""
            SELECT {JOB_COLUMNS} FROM download_jobs AS j
            JOIN media_occurrences AS o ON o.id = j.occurrence_id
            LEFT JOIN thread_controls t ON {THREAD_JOIN}
            WHERE j.state = 'staged'
                AND (? OR (t.state IS NULL AND {SOURCE_ENABLED} AND {MANUAL_DOWNLOAD_ENABLED} AND {SOURCE_NOT_REMOVED}))
            ORDER BY j.id
        """, (include_blocked,))
        return [_job_from_row(row) for row in rows]

    def finish(self, job_id, media, now):
        with self._transaction():
            job = self._db.execute(f"""
                SELECT j.occurrence_id, o.source_id, o.namespace, {THREAD_FIELDS} FROM download_jobs AS j
                JOIN media_occurrences AS o ON o.id = j.occurrence_id
                WHERE j.id = ? AND j.state = 'staged' AND j.staged_hash = ? AND j.staged_size = ?
            """, (job_id, media["hash"], media["size"])).fetchone()
            if job is None:
                raise ValueError(f"Download job {job_id} has no matching staged file")
            if self.paused() or self.job_blocked(job["source_id"], (job["namespace"], job["board"], job["thread_id"])):
                return None

            self._db.execute("""
                INSERT INTO media (blake3, size, media_type, storage_key, first_saved_at, owner_source_id)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (blake3) DO NOTHING
            """, (media["hash"], media["size"], media["media_type"], media["storage_key"], now, job["source_id"]))
            media_id = self._db.execute("SELECT id FROM media WHERE blake3 = ?", (media["hash"],)).fetchone()[0]
            self._db.execute("UPDATE media_occurrences SET media_id = ?, linked_at = ? WHERE id = ?",
                             (media_id, now, job["occurrence_id"]))
            self._db.execute("""
                UPDATE download_jobs SET state = 'done', last_error = NULL, staged_hash = NULL,
                    staged_size = NULL, staged_media_type = NULL, staged_temp_name = NULL WHERE id = ?
            """, (job_id,))
            return media_id

    def fail(self, job_id, *, state, error, next_at, increment=True):
        self._db.execute("""
            UPDATE download_jobs SET state = ?, last_error = ?, next_at = ?, attempts = attempts + ?,
                staged_hash = NULL, staged_size = NULL, staged_media_type = NULL, staged_temp_name = NULL
            WHERE id = ? AND state IN ('downloading', 'staged')
        """, (state, error, next_at, int(increment), job_id))

    def retry(self, job_id, now):
        result = self._db.execute(f"""
            UPDATE download_jobs SET state = 'waiting', next_at = ?, queued_at = ?, attempts = 0, last_error = NULL
            WHERE id = ? AND state IN ('failed', 'unavailable')
              AND EXISTS (SELECT 1 FROM media_occurrences o WHERE o.id = download_jobs.occurrence_id
                  AND {SOURCE_ENABLED} AND {MANUAL_DOWNLOAD_ENABLED} AND {SOURCE_NOT_REMOVED})
        """, (now, now, job_id))
        return result.rowcount > 0

    def status(self, now, *, policies=None):
        from .retention import review_breakdown, usage_rows

        scopes = self._db.execute("""
            SELECT source_id AS sourceId, scope_key AS scopeKey, source_type AS sourceType,
                namespace, start_at_ms AS startAt, next_at AS nextAt, attempts, last_success_at AS lastSuccessAt,
                last_error AS lastError, enabled,
                CASE WHEN enabled = 1 THEN max(0, ? - next_at) END AS overdueMs
            FROM scan_scopes ORDER BY source_id, scope_key
        """, (now,))
        queue = dict.fromkeys(("waiting", "downloading", "staged", "done", "failed", "unavailable"), 0)
        queue.update(self._db.execute(f"""
            SELECT j.state, count(*)
            FROM download_jobs j JOIN media_occurrences o ON o.id = j.occurrence_id
            WHERE j.state NOT IN ('waiting', 'downloading', 'staged') OR {SOURCE_ENABLED}
            GROUP BY j.state
        """))
        oldest_pending_at, parked = self._db.execute(f"""
            SELECT min(j.queued_at) FILTER (WHERE {SOURCE_ENABLED}),
                count(*) FILTER (WHERE NOT {SOURCE_ENABLED})
            FROM download_jobs AS j JOIN media_occurrences AS o ON o.id = j.occurrence_id
            WHERE j.state IN ('waiting', 'downloading', 'staged')
        """).fetchone()
        errors = self._db.execute("""
            SELECT j.id, o.source_id AS sourceId, j.state, j.last_error AS error
            FROM download_jobs AS j JOIN media_occurrences AS o ON o.id = j.occurrence_id
            WHERE j.last_error IS NOT NULL ORDER BY j.id DESC LIMIT 20
        """)
        usage = usage_rows(self._db, policies)
        reviews = review_breakdown(*(sum(row['review'][label]['count'] for row in usage)
                                     for label in ('relevant', 'irrelevant', 'unreviewed')))
        return {
            "scopes": [dict(row) for row in scopes],
            "queue": queue,
            "oldestPendingAt": oldest_pending_at,
            "oldestPendingAgeMs": max(0, now - oldest_pending_at) if oldest_pending_at is not None else None,
            "parked": parked,
            "errors": [dict(row) for row in errors],
            "pauses": self.get_namespace_pauses(now),
            "retention": usage,
            "review": reviews,
            "paused": self.paused(),
        }

    def job_blocked(self, source_id, key):
        if self.threads.state(key):
            return True
        if source_id == MANUAL_SOURCE_ID:
            entry = self.manual.row(key)
            return not entry or entry['state'] in ('removing', 'removed')
        return self.source_removed(source_id)

    def source_removed(self, source_id):
        return self._db.execute("SELECT 1 FROM source_cleanup WHERE source_id = ?", (source_id,)).fetchone() is not None

    def schedule_source_removal(self, source_id):
        self._db.execute("INSERT OR IGNORE INTO source_cleanup VALUES (?)", (source_id,))
