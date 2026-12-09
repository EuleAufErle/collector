from .config import MANUAL_SOURCE_ID
from .source import now_ms


THREAD_JOIN = """t.namespace = o.namespace
    AND t.board = json_extract(o.metadata_json, '$.board')
    AND t.thread_id = json_extract(o.metadata_json, '$.thread')"""
THREAD_FIELDS = """json_extract(o.metadata_json, '$.board') AS board,
    json_extract(o.metadata_json, '$.thread') AS thread_id"""
THREAD_KEY = """o.namespace = ? AND json_extract(o.metadata_json, '$.board') = ?
    AND json_extract(o.metadata_json, '$.thread') = ?"""
SOURCE_ENABLED = f"""(o.source_id = '{MANUAL_SOURCE_ID}' OR EXISTS (
    SELECT 1 FROM scan_scopes AS s WHERE s.source_id = o.source_id AND s.enabled = 1
      AND (o.source_type NOT IN ('4chan', '2ch') OR json_type(o.metadata_json, '$.board') IS NOT 'text' OR
           s.scope_key = json_extract(o.metadata_json, '$.board'))
      AND (o.source_type NOT IN ('rule34', 'e621') OR s.scope_key = json_extract(o.metadata_json, '$.searchScope'))
      AND (s.start_at_ms IS NULL OR s.start_at_ms <= CASE WHEN o.source_type IN ('4chan', '2ch')
           THEN CASE WHEN json_type(o.metadata_json, '$.threadCreatedAt') = 'integer'
                THEN json_extract(o.metadata_json, '$.threadCreatedAt') END ELSE o.source_created_at END)
))"""
CHECK_INTERVAL_MS = 5 * 60 * 1000


def thread_key(row):
    return row["namespace"], row["board"], row["thread_id"]


class ThreadQueue:
    def __init__(self, connection):
        self.db = connection

    def state(self, key):
        row = self.db.execute("""
            SELECT state FROM thread_controls WHERE namespace = ? AND board = ? AND thread_id = ?
        """, key).fetchone()
        return row["state"] if row else None

    def excluded(self, namespace, board):
        return {row[0] for row in self.db.execute("""
            SELECT thread_id FROM thread_controls WHERE namespace = ? AND board = ?
        """, (namespace, board))}

    def set_action(self, key, action):
        now = now_ms()
        past = self.state(key)
        if action == "resume":
            if past != "paused":
                return None
            self.db.execute("DELETE FROM thread_controls WHERE namespace = ? AND board = ? AND thread_id = ?", key)
            self.db.execute("""
                UPDATE scan_scopes SET next_at = min(next_at, ?) WHERE namespace = ? AND scope_key = ? AND enabled = 1
            """, (now, *key[:2]))
            return "active"
        if past in {"purging", "expired_pending", "expired"} or (past in {"canceling", "canceled"} and action == "pause"):
            return None
        if not past and not self.db.execute(
            f"SELECT 1 FROM media_occurrences o WHERE {THREAD_KEY} LIMIT 1", key,
        ).fetchone():
            return None
        state = {"pause": "paused", "cancel": "canceling", "purge": "purging"}[action]
        self.db.execute("""
            INSERT INTO thread_controls VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (namespace, board, thread_id) DO UPDATE SET state = excluded.state,
                changed_at = excluded.changed_at, next_check_at = excluded.next_check_at
        """, (*key, state, now, now))
        return state

    def due_probes(self, now):
        return self.db.execute("""
            SELECT * FROM thread_controls WHERE state = 'paused' AND next_check_at <= ?
            ORDER BY next_check_at LIMIT 16
        """, (now,)).fetchall()

    def record_probe(self, row, *, gone, delay):
        return self.db.execute("""
            UPDATE thread_controls SET state = ?, next_check_at = ?
            WHERE namespace = ? AND board = ? AND thread_id = ? AND state = 'paused' AND changed_at = ?
        """, ("expired_pending" if gone else "paused", now_ms() + delay,
              *thread_key(row), row["changed_at"])).rowcount

    def pending_cleanup(self):
        return self.db.execute("""
            SELECT * FROM thread_controls WHERE state IN ('canceling', 'purging', 'expired_pending')
            ORDER BY changed_at LIMIT 16
        """).fetchall()

    def cleanup_rows(self, key, state):
        condition = ("(m.id IS NULL OR m.retention_state = 'original')" if state == "purging"
                     else "j.state <> 'done' AND m.id IS NULL")
        return self.db.execute(f"""
            SELECT o.id AS occurrence_id, j.id AS job_id, o.media_id, j.staged_temp_name,
                j.staged_hash, m.storage_key, m.blake3
            FROM media_occurrences o JOIN download_jobs j ON j.occurrence_id = o.id
            LEFT JOIN media m ON m.id = o.media_id
            WHERE {THREAD_KEY} AND {condition}
        """, key).fetchall()

    def forget(self, rows):
        occurrence_ids = [(row["occurrence_id"],) for row in rows]
        self.db.executemany("DELETE FROM download_jobs WHERE occurrence_id = ?", occurrence_ids)
        self.db.executemany("DELETE FROM media_occurrences WHERE id = ?", occurrence_ids)

    def forget_media(self, media_id):
        self.db.execute("""
            DELETE FROM export_media WHERE media_id = ? AND artifact_id IN (
                SELECT id FROM export_artifacts WHERE state IN ('failed', 'unconfirmed')
            )
        """, (media_id,))
        self.db.execute("""
            UPDATE archive_inventory_items
            SET last_rating = (SELECT is_relevant FROM media_review WHERE media_id = ?)
            WHERE media_id = ? AND archive_id IN (SELECT archive_id FROM archive_inventory WHERE removed_at IS NULL)
        """, (media_id, media_id))
        self.db.execute("DELETE FROM media_restores WHERE media_id = ?", (media_id,))
        self.db.execute("DELETE FROM media_review_history WHERE media_id = ?", (media_id,))
        self.db.execute("DELETE FROM media_review WHERE media_id = ?", (media_id,))
        self.db.execute("""
            DELETE FROM tag_session_items WHERE session_id IN (SELECT id FROM tag_sessions WHERE media_id = ?)
        """, (media_id,))
        self.db.execute("DELETE FROM tag_sessions WHERE media_id = ?", (media_id,))
        self.db.execute("DELETE FROM media WHERE id = ?", (media_id,))

    def list(self):
        return [dict(row) for row in self.db.execute(f"""
            WITH active AS (
                SELECT DISTINCT o.namespace, {THREAD_FIELDS}
                FROM download_jobs j JOIN media_occurrences o ON o.id = j.occurrence_id
                WHERE j.state IN ('waiting', 'downloading', 'staged')
                    AND o.source_type IN ('4chan', '2ch') AND {SOURCE_ENABLED}
                UNION
                SELECT namespace, board, thread_id FROM thread_controls
                WHERE state IN ('paused', 'canceling', 'purging', 'expired_pending')
            )
            SELECT a.namespace, a.board, a.thread_id, coalesce(t.state, 'active') AS state,
                coalesce(max(json_extract(o.metadata_json, '$.threadTitle')),
                    max(CASE WHEN json_extract(o.metadata_json, '$.post') = a.thread_id
                        THEN coalesce(nullif(json_extract(o.metadata_json, '$.subject'), ''), substr(o.source_text, 1, 100)) END)) AS title,
                count(DISTINCT json_extract(o.metadata_json, '$.post'))
                    FILTER (WHERE j.state IN ('waiting', 'downloading', 'staged')) AS posts,
                count(*) FILTER (WHERE j.state = 'waiting') AS waiting,
                count(*) FILTER (WHERE j.state = 'downloading') AS downloading,
                count(*) FILTER (WHERE j.state = 'staged') AS staged
            FROM active a
            LEFT JOIN media_occurrences o ON o.namespace = a.namespace
                AND json_extract(o.metadata_json, '$.board') = a.board
                AND json_extract(o.metadata_json, '$.thread') = a.thread_id
            LEFT JOIN download_jobs j ON j.occurrence_id = o.id
            LEFT JOIN thread_controls t ON t.namespace = a.namespace AND t.board = a.board AND t.thread_id = a.thread_id
            WHERE a.board IS NOT NULL AND a.thread_id IS NOT NULL
            GROUP BY a.namespace, a.board, a.thread_id
            ORDER BY downloading DESC, waiting DESC, a.namespace, a.board, a.thread_id
        """)]
