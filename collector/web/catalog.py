import base64
import binascii
import json
import logging
import re
import shutil
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit
from uuid import uuid4
from zipfile import BadZipFile

from starlette.concurrency import run_in_threadpool
from starlette.responses import FileResponse, JSONResponse
from starlette.routing import Route

from ..config import configured_policies
from ..db import CollectorDB
from ..exporting import (
    add_artifact, annotations, build_zip, finish_artifact, finish_export, history,
    records_for, start_export,
)
from ..retention import archive_statistics
from ..source import now_ms
from ..storage import BLAKE3_HASH
from ..thread_queue import ThreadQueue
from .media import MediaFiles
from .export import TrackedDownload, archived_download


_MAX_INTEGER = 2**63 - 1
_BATCH_LIMIT = 250
log = logging.getLogger(__name__)
_CURSOR = re.compile(r"[A-Za-z0-9_-]{1,64}")
_PAGE_COLUMNS = """
    m.id, m.media_type, m.size, m.first_saved_at, o.original_name AS name,
    o.source_type, o.source_id, json_extract(o.metadata_json, '$.board') AS board,
    CASE WHEN json_type(o.metadata_json, '$.artists') = 'array'
         THEN json_extract(o.metadata_json, '$.artists') END AS artist_tags,
    json_extract(o.metadata_json, '$.thread') AS thread,
    coalesce(nullif(json_extract(o.metadata_json, '$.threadTitle'), ''), (
        SELECT coalesce(nullif(json_extract(t.metadata_json, '$.threadTitle'), ''),
                        nullif(json_extract(t.metadata_json, '$.subject'), ''), substr(t.source_text, 1, 160))
        FROM media_occurrences t
        WHERE t.namespace = o.namespace
            AND json_extract(t.metadata_json, '$.board') = json_extract(o.metadata_json, '$.board')
            AND json_extract(t.metadata_json, '$.thread') = json_extract(o.metadata_json, '$.thread')
            AND (nullif(json_extract(t.metadata_json, '$.threadTitle'), '') IS NOT NULL
                 OR json_extract(t.metadata_json, '$.post') = json_extract(t.metadata_json, '$.thread'))
        ORDER BY nullif(json_extract(t.metadata_json, '$.threadTitle'), '') IS NULL, t.id
        LIMIT 1
    )) AS thread_title,
    r.is_relevant, coalesce(r.version, 0) AS review_version, m.owner_source_id,
    m.retention_state, m.deletion_requested_at, m.retention_changed_at,
    restore.state AS restore_state, restore.error AS restore_error
"""
_PAGE_FROM = """
    FROM media AS m
    LEFT JOIN media_review AS r ON r.media_id = m.id
    LEFT JOIN media_restores AS restore ON restore.media_id = m.id
    LEFT JOIN media_occurrences AS o ON o.id = (
        SELECT first.id FROM media_occurrences AS first
        WHERE first.media_id = m.id
          AND (:board IS NULL OR json_extract(first.metadata_json, '$.board') = :board)
          AND (:source_type IS NULL OR first.source_type = :source_type)
          AND (:source_id IS NULL OR first.source_id = :source_id)
        ORDER BY first.id LIMIT 1
    )
"""


def _error(message, status=400, **details):
    return JSONResponse({"error": message, **details}, status)


def _cursor_encode(item):
    data = json.dumps([item["first_saved_at"], item["id"]], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def _integer(value, minimum=0):
    return type(value) is int and minimum <= value <= _MAX_INTEGER


def _cursor_decode(cursor):
    if not _CURSOR.fullmatch(cursor):
        raise ValueError("Invalid cursor")
    try:
        pair = json.loads(base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True))
    except (binascii.Error, ValueError, RecursionError) as error:
        raise ValueError("Invalid cursor") from error
    if not (isinstance(pair, list) and len(pair) == 2 and _integer(pair[0]) and _integer(pair[1], 1)):
        raise ValueError("Invalid cursor")
    return pair


def _metadata_tags(value):
    return [tag for tag in value if isinstance(tag, str)] if isinstance(value, list) else []


def _item(row):
    item = dict(row)
    item["name"] = item["name"] or f"media-{item['id']}"
    item["board"] = item["board"] if isinstance(item["board"], str) else None
    item["thread"] = _metadata_value(item["thread"])
    title = item["thread_title"]
    item["thread_title"] = (" ".join(title.split())[:160] or None) if isinstance(title, str) else None
    item["artist_tags"] = _metadata_tags(json.loads(item["artist_tags"])) if isinstance(item["artist_tags"], str) else []
    if item["is_relevant"] is not None:
        item["is_relevant"] = bool(item["is_relevant"])
    return item


def _source_link(value):
    if not value or any(ord(char) < 32 or ord(char) == 127 for char in value) or "\\" in value:
        return None
    try:
        parsed = urlsplit(value)
        if parsed.scheme in {"http", "https"} and parsed.hostname and "@" not in parsed.netloc:
            return value
    except ValueError:
        pass
    return None


def _metadata_value(value):
    if isinstance(value, str) or _integer(value):
        return value
    return None


def _occurrence(row):
    item = dict(row)
    metadata = json.loads(item.pop("metadata_json"))
    if not isinstance(metadata, dict):
        metadata = {}
    item["source_url"] = _source_link(item["source_url"])
    item["board"] = metadata.get("board") if isinstance(metadata.get("board"), str) else None
    item["thread"] = _metadata_value(metadata.get("thread"))
    item["post"] = _metadata_value(metadata.get("post"))
    item["tags"] = _metadata_tags(metadata.get("tags"))
    item["artists"] = _metadata_tags(metadata.get("artists"))
    return item


class _InvalidBody(ValueError):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


async def _json_body(request):
    if request.headers.get("content-type", "").partition(";")[0].strip().lower() != "application/json":
        raise _InvalidBody("Expected a JSON request", 415)
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > 8192:
            raise _InvalidBody("Request body is too large", 413)
        body.extend(chunk)
    try:
        return json.loads(body)
    except (ValueError, RecursionError) as error:
        raise _InvalidBody("Invalid JSON request") from error


async def _mutation_body(request, field):
    data = await _json_body(request)
    if not isinstance(data, dict) or data.keys() != {"version", field} or not _integer(data["version"]):
        raise _InvalidBody(f"Expected {field} and a nonnegative version")

    value = data[field]
    if field == "is_relevant":
        if value is not None and type(value) is not bool:
            raise _InvalidBody("is_relevant must be a boolean or null")
    else:
        if not isinstance(value, list) or len(value) > 12:
            raise _InvalidBody("Expected up to 12 tags")
        tags = []
        for tag in value:
            if not isinstance(tag, str):
                raise _InvalidBody("Tags must be text")
            clean = tag.strip()
            if not 1 <= len(clean) <= 32 or not clean.isprintable():
                raise _InvalidBody("Each tag must have 1 to 32 printable characters")
            tags.append(clean)
        value = list(dict.fromkeys(tags))
    return data["version"], value


def _batch_ids(data, *fields):
    if not isinstance(data, dict) or data.keys() != {"ids", *fields}:
        raise _InvalidBody("Invalid batch request")
    ids = data["ids"]
    if not isinstance(ids, list) or not 1 <= len(ids) <= _BATCH_LIMIT or not all(_integer(i, 1) for i in ids):
        raise _InvalidBody(f"Expected between 1 and {_BATCH_LIMIT} media IDs")
    return list(dict.fromkeys(ids))


def _write_review(conn, media_id, version, value, now):
    changed = (media_id, value, version, now)
    conn.execute("""
        INSERT INTO media_review (media_id, is_relevant, version, updated_at) VALUES (?, ?, ?, ?)
        ON CONFLICT (media_id) DO UPDATE SET is_relevant = excluded.is_relevant,
            version = excluded.version, updated_at = excluded.updated_at
    """, changed)
    conn.execute("""
        INSERT INTO media_review_history (media_id, is_relevant, version, changed_at) VALUES (?, ?, ?, ?)
    """, changed)


class Catalog:
    def __init__(self, data_dir: Path, protect_relevant: bool = False, ffmpeg_path: Path | None = None,
                 *, current=lambda: True, config_path: Path | None = None):
        self.data_dir = Path(data_dir).resolve()
        self.db_path = self.data_dir / "collector.sqlite"
        self.current = current
        self.config_path = config_path
        self.files = MediaFiles(self.data_dir, ffmpeg_path, current=current)
        self.protect_relevant = protect_relevant

    def routes(self):
        return [
            Route("/api/media", self.list_media, methods=["GET"]),
            Route("/api/media/sources", self.media_sources, methods=["GET"]),
            Route("/api/media/batch", self.batch, methods=["POST"]),
            Route("/api/media/export", self.export, methods=["POST"]),
            Route("/api/exports/{digest}", self.export_history, methods=["GET"]),
            Route("/api/archives", self.archives, methods=["GET"]),
            Route("/api/media/{media_id:int}", self.detail, methods=["GET"]),
            Route("/api/media/{media_id:int}/review", self.review, methods=["PUT"]),
            Route("/api/media/{media_id:int}/tags", self.tags, methods=["PUT"]),
            Route("/api/media/{media_id:int}/restore", self.restore, methods=["POST"]),
            Route("/api/status", self.status, methods=["GET"]),
            Route("/api/threads/{namespace}/{board}/{thread_id:int}", self.thread_action, methods=["POST"]),
            Route("/media/{media_id:int}/preview", self.preview, methods=["GET", "HEAD"]),
            Route("/media/{media_id:int}/content", self.content, methods=["GET", "HEAD"]),
            Route("/media/{media_id:int}/download", self.download, methods=["GET", "HEAD"]),
        ]

    @contextmanager
    def _connect(self, *, writable=False, snapshot=False):
        if not self.current():
            raise OSError('Collector instance was replaced')
        mode = "rw" if writable else "ro"
        path = f"{self.db_path.as_uri()}?mode={mode}"
        with closing(sqlite3.connect(path, timeout=5, isolation_level=None, uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            if writable:
                connection.execute("PRAGMA foreign_keys = ON")
                connection.execute("PRAGMA synchronous = FULL")
                connection.execute("BEGIN IMMEDIATE")
            elif snapshot:
                connection.execute("BEGIN")
            yield connection
            if writable:
                connection.commit()

    def media_sources(self, _request):
        with self._connect() as conn:
            rows = conn.execute("""
                SELECT o.source_type, json_extract(o.metadata_json, '$.board') AS board,
                    CASE WHEN o.source_type IN ('rule34', 'e621') THEN o.source_id END AS source_id
                FROM media_occurrences o JOIN media m ON m.id = o.media_id
                WHERE m.retention_state = 'original' AND m.deletion_requested_at IS NULL
                GROUP BY o.source_type, board, 3 ORDER BY o.source_type, board, 3
            """).fetchall()
        return JSONResponse([dict(row) for row in rows])

    def list_media(self, request):
        params = request.query_params
        q, board = params.get("q", "").strip(), params.get("board", "").strip()
        source_type, storage = params.get("source_type", ""), params.get("storage", "")
        source_id = params.get("source_id", "")
        kind, review = params.get("kind", ""), params.get("review", "")
        order = params.get("order", "newest")
        limit_value = params.get("limit", "48")
        if not re.fullmatch(r"[0-9]{1,3}", limit_value) or not 1 <= int(limit_value) <= 100:
            return _error("Limit must be from 1 to 100")
        if len(q) > 200 or len(board) > 64 or (board and not board.isprintable()):
            return _error("Search filter is too long or invalid")
        if (kind not in {"", "image", "video", "other", "visual"} or review not in {"", "new", "yes", "no"}
                or order not in {"oldest", "newest"}):
            return _error("Invalid media kind, review filter or order")
        if (source_type and not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", source_type)) or storage not in {
            "", "marked", "archived", "deleted",
        }:
            return _error("Invalid source type or storage filter")
        if source_id and not re.fullmatch(r"(?:[A-Za-z0-9_-]{1,64}|@manual)", source_id):
            return _error("Invalid source ID")

        limit = int(limit_value)
        states = {"": "original", "marked": "original", "archived": "archived", "deleted": "deleted"}
        values = {"board": board or None, "source_type": source_type or None, "source_id": source_id or None,
                  "storage_state": states[storage], "limit": limit + 1}
        clauses = ["m.retention_state = :storage_state"]
        if storage == "marked":
            clauses.append("m.deletion_requested_at IS NOT NULL")
        elif storage == "":
            clauses.append("m.deletion_requested_at IS NULL")
        if board or source_type or source_id:
            clauses.append("o.id IS NOT NULL")
        if review == "new":
            clauses.append("r.is_relevant IS NULL")
        elif review:
            clauses.append("r.is_relevant = :is_relevant")
            values["is_relevant"] = int(review == "yes")
        if kind == "visual":
            clauses.append("(lower(m.media_type) LIKE 'image/%' OR lower(m.media_type) LIKE 'video/%')")
        elif kind == "other":
            clauses.append("lower(m.media_type) NOT LIKE 'image/%' AND lower(m.media_type) NOT LIKE 'video/%'")
        elif kind:
            clauses.append("lower(m.media_type) LIKE :kind")
            values["kind"] = f"{kind}/%"
        if q:
            values["q"] = q.casefold()
            clauses.append("""(
                EXISTS (
                    SELECT 1 FROM media_occurrences AS matching
                    WHERE matching.media_id = m.id
                      AND (:board IS NULL OR json_extract(matching.metadata_json, '$.board') = :board)
                      AND (:source_type IS NULL OR matching.source_type = :source_type)
                      AND (:source_id IS NULL OR matching.source_id = :source_id)
                      AND (instr(casefold(matching.original_name), :q) > 0
                           OR instr(casefold(matching.source_text), :q) > 0
                           OR instr(casefold(CAST(json_extract(matching.metadata_json, '$.tags') AS TEXT)), :q) > 0)
                )
                OR EXISTS (
                    SELECT 1 FROM tag_session_items AS t
                    WHERE t.session_id = (SELECT max(s.id) FROM tag_sessions AS s WHERE s.media_id = m.id)
                      AND instr(casefold(t.tag), :q) > 0
                )
            )""")
        if "cursor" in params:
            try:
                values["before_time"], values["before_id"] = _cursor_decode(params["cursor"])
            except ValueError as error:
                return _error(str(error))
            operator = ">" if order == "oldest" else "<"
            clauses.append(f"(m.first_saved_at, m.id) {operator} (:before_time, :before_id)")

        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        direction = "ASC" if order == "oldest" else "DESC"
        with self._connect() as conn:
            if q:
                conn.create_function("casefold", 1, lambda value: value.casefold() if value else "", deterministic=True)
            rows = conn.execute(f"""
                SELECT {_PAGE_COLUMNS} {_PAGE_FROM} {where}
                ORDER BY m.first_saved_at {direction}, m.id {direction} LIMIT :limit
            """, values).fetchall()

        items = [_item(row) for row in rows[:limit]]
        return JSONResponse({"items": items, "next_cursor": _cursor_encode(items[-1]) if len(rows) > limit else None})

    def _detail(self, conn, media_id):
        row = conn.execute(f"""
            SELECT {_PAGE_COLUMNS} {_PAGE_FROM} WHERE m.id = :id
        """, {"board": None, "source_type": None, "source_id": None, "id": media_id}).fetchone()
        if row is None:
            return None

        item = _item(row)
        occurrences = conn.execute("""
            SELECT source_type, source_id, source_url, source_created_at, source_text, original_name, metadata_json
            FROM media_occurrences WHERE media_id = ? ORDER BY id
        """, (media_id,))
        item["occurrences"] = [_occurrence(record) for record in occurrences]

        item.update(annotations(conn, media_id))
        digest = conn.execute("SELECT blake3 FROM media WHERE id = ?", (media_id,)).fetchone()[0]
        item["export_history"] = history(conn, digest)
        return item

    def detail(self, request):
        media_id = request.path_params["media_id"]
        if not _integer(media_id, 1):
            return _error("Media not found", 404)
        with self._connect(snapshot=True) as conn:
            item = self._detail(conn, media_id)
        return JSONResponse(item) if item is not None else _error("Media not found", 404)

    async def review(self, request):
        return await self._mutate(request, "is_relevant")

    async def tags(self, request):
        return await self._mutate(request, "tags")

    def restore(self, request):
        media_id = request.path_params["media_id"]
        if not _integer(media_id, 1):
            return _error("Media not found", 404)
        with self._connect(writable=True) as conn:
            row = conn.execute("""
                SELECT m.retention_state, a.state FROM media m
                LEFT JOIN retention_archives a ON a.id = m.archive_id WHERE m.id = ?
            """, (media_id,)).fetchone()
            if row is None:
                return _error("Media not found", 404)
            if row["retention_state"] != "archived" or row["state"] != "ready":
                return _error("Media has no restorable archive", 409)
            queued = conn.execute("""
                INSERT INTO media_restores (media_id, state, requested_at) VALUES (?, 'pending', ?)
                ON CONFLICT (media_id) DO UPDATE SET state = 'pending',
                    requested_at = excluded.requested_at, error = NULL WHERE media_restores.state = 'failed'
            """, (media_id, now_ms())).rowcount
        if queued:
            log.info('media_restore_requested media=%s', media_id)
        return JSONResponse({"restore_state": "pending"}, status_code=202)

    async def _mutate(self, request, field):
        media_id = request.path_params["media_id"]
        if not _integer(media_id, 1):
            return _error("Media not found", 404)
        try:
            version, value = await _mutation_body(request, field)
        except _InvalidBody as error:
            return _error(str(error), error.status)
        return await run_in_threadpool(self._save_annotation, media_id, field, version, value)

    def _save_annotation(self, media_id, field, version, value):
        with self._connect(writable=True) as conn:
            if conn.execute("SELECT id FROM media WHERE id = ?", (media_id,)).fetchone() is None:
                return _error("Media not found", 404)

            if field == "is_relevant":
                row = conn.execute("SELECT version, is_relevant FROM media_review WHERE media_id = ?", (media_id,)).fetchone()
                current_version = row["version"] if row is not None else 0
                if current_version != version:
                    return _error("Review was changed", 409, version=current_version)
                previous = bool(row["is_relevant"]) if row is not None and row["is_relevant"] is not None else None
                if previous != value:
                    _write_review(conn, media_id, version + 1, value, now_ms())
            else:
                current_version = conn.execute("SELECT coalesce(max(id), 0) FROM tag_sessions WHERE media_id = ?",
                                               (media_id,)).fetchone()[0]
                if current_version != version:
                    return _error("Tags were changed", 409, version=current_version)
                session_id = conn.execute("INSERT INTO tag_sessions (media_id, created_at) VALUES (?, ?)",
                                          (media_id, now_ms())).lastrowid
                conn.executemany("INSERT INTO tag_session_items (session_id, tag) VALUES (?, ?)",
                                 ((session_id, tag) for tag in value))

            item = self._detail(conn, media_id)
        log.info('media_annotation media=%s field=%s', media_id, field)
        return JSONResponse(item)

    async def batch(self, request):
        try:
            data = await _json_body(request)
            if not isinstance(data, dict):
                raise _InvalidBody("Invalid batch request")
            action = data.get("action")
            if action not in ("relevant", "irrelevant", "mark", "unmark"):
                raise _InvalidBody("Invalid batch action")
            ids = _batch_ids(data, "action")
        except _InvalidBody as error:
            return _error(str(error), error.status)
        return await run_in_threadpool(self._apply_batch, ids, action)

    def _apply_batch(self, ids, action):
        now = now_ms()
        updated = 0
        with self._connect(writable=True) as conn:
            rows = conn.execute("""
                SELECT m.id, m.retention_state, m.deletion_requested_at, r.is_relevant, coalesce(r.version, 0) AS version
                FROM media m LEFT JOIN media_review r ON r.media_id = m.id
                WHERE m.id IN (SELECT value FROM json_each(?))
            """, (json.dumps(ids),)).fetchall()
            for row in rows:
                if action in ("mark", "unmark"):
                    is_marked = row["deletion_requested_at"] is not None
                    if row["retention_state"] != "original" or is_marked == (action == "mark"):
                        continue
                    if action == "mark" and self.protect_relevant and row["is_relevant"] == 1:
                        continue
                    conn.execute("UPDATE media SET deletion_requested_at = ? WHERE id = ?",
                                 (now if action == "mark" else None, row["id"]))
                else:
                    value = action == "relevant"
                    if row["is_relevant"] == value:
                        continue
                    _write_review(conn, row["id"], row["version"] + 1, value, now)
                updated += 1
        log.info('media_batch action=%s requested=%s updated=%s', action, len(ids), updated)
        return JSONResponse({"updated": updated, "skipped": len(ids) - updated})

    async def export(self, request):
        try:
            ids = _batch_ids(await _json_body(request))
        except _InvalidBody as error:
            return _error(str(error), error.status)
        return await run_in_threadpool(self._export, ids)

    def _export(self, ids):
        with self._connect(snapshot=True) as conn:
            records = records_for(conn, ids)
        if not records:
            return _error("Media not found", 404)
        with self._connect(writable=True) as conn:
            run = start_export(conn, "web", "browser")
        artifact = uuid4().hex
        filename = f"collector-{run['id']}.zip"
        temporary = None
        try:
            with NamedTemporaryFile(prefix="collector-export-", suffix=".zip", delete=False) as output:
                temporary = Path(output.name)
            size, digest, members = build_zip(self.data_dir, temporary, run, artifact, 1, records, self.current)
            with self._connect(writable=True) as conn:
                add_artifact(conn, run, artifact, 1, filename, size, digest, members)
        except (OSError, RuntimeError, BadZipFile, sqlite3.Error) as error:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
            if self.current():
                with self._connect(writable=True) as conn:
                    finish_export(conn, run['id'], "failed")
            log.error('media_export_failed export=%s requested=%s reason=%s', run['id'], len(ids), type(error).__name__)
            return _error("Unable to build export", 503)
        full = len(members) == len(ids) and all(name for _, name in members)
        response = FileResponse(temporary, filename=filename, media_type="application/zip")
        return self._track_download(response, run, artifact, size, digest, full, temporary=temporary)

    def _track_download(self, response, run, artifact, size, digest, full, *, temporary=None):
        def finalize(delivered, sent):
            if not self.current():
                return
            with self._connect(writable=True) as conn:
                finish_artifact(conn, artifact, "delivered" if delivered else "unconfirmed",
                                {"bytes_sent": sent, "confirmation": "http_response"})
                status = ("completed" if full else "partial") if delivered else "failed"
                finish_export(conn, run['id'], status)
        return TrackedDownload(response, run['id'], size, digest, finalize, temporary=temporary)

    def export_history(self, request):
        digest = request.path_params["digest"]
        if not BLAKE3_HASH.fullmatch(digest):
            return _error("Invalid media hash")
        with self._connect() as conn:
            return JSONResponse(history(conn, digest))

    def archives(self, request):
        before = request.query_params.get("before")
        if before is not None and (not re.fullmatch(r"[0-9]{1,19}", before) or not _integer(int(before), 1)):
            return _error("Invalid archive cursor")
        with self._connect() as conn:
            return JSONResponse(archive_statistics(conn, int(before) if before is not None else None))

    def status(self, _request):
        if not self.current():
            return _error('Collector instance was replaced', 503)
        with closing(CollectorDB(self.db_path, readonly=True)) as db:
            status = db.status(now_ms(), policies=configured_policies(self.config_path))
            status["threads"] = db.threads.list()
        status["scopes"] = [scope for scope in status["scopes"] if scope["enabled"]]
        try:
            status["freeBytes"] = shutil.disk_usage(self.files.media_dir).free
        except OSError:
            status["freeBytes"] = None
        for scope in status["scopes"]:
            if scope["lastError"]:
                scope["lastError"] = "Source scan issue"
        for error in status["errors"]:
            error["error"] = "Media download issue"
        for pause in status["pauses"]:
            pause["error"] = "Source temporarily paused"
        return JSONResponse(status)

    async def thread_action(self, request):
        namespace, board, thread_id = (request.path_params[field] for field in ("namespace", "board", "thread_id"))
        if namespace not in {"4chan", "2ch"} or not re.fullmatch(r"[a-z0-9]{1,16}", board) or not _integer(thread_id, 1):
            return _error("Thread not found", 404)
        try:
            data = await _json_body(request)
            if not isinstance(data, dict) or data.keys() != {"action"} or data["action"] not in (
                "pause", "resume", "cancel", "purge",
            ):
                raise _InvalidBody("Invalid thread action")
        except _InvalidBody as error:
            return _error(str(error), error.status)
        return await run_in_threadpool(self._thread_action, (namespace, board, thread_id), data["action"])

    def _thread_action(self, key, action):
        with self._connect(writable=True) as conn:
            state = ThreadQueue(conn).set_action(key, action)
        if state is None:
            return _error("Thread status has changed", 409)
        log.info("thread_action namespace=%s board=%s thread=%s action=%s", *key, action)
        return JSONResponse({"state": state}, status_code=202)

    def _file_record(self, media_id):
        if not _integer(media_id, 1):
            return None
        with self._connect() as conn:
            row = conn.execute("""
                SELECT m.id, m.blake3, m.storage_key, m.size, m.archive_id, m.retention_state,
                    (SELECT o.original_name FROM media_occurrences AS o
                     WHERE o.media_id = m.id AND o.original_name IS NOT NULL ORDER BY o.id LIMIT 1) AS name
                FROM media AS m WHERE m.id = ?
            """, (media_id,)).fetchone()
            return dict(row) if row is not None else None

    async def preview(self, request):
        media = await run_in_threadpool(self._file_record, request.path_params["media_id"])
        return await self.files.preview(request, media)

    def content(self, request):
        return self.files.content(request, self._file_record(request.path_params["media_id"]))

    def download(self, request):
        record = self._file_record(request.path_params["media_id"])
        if record is not None and record["retention_state"] == "archived":
            response = archived_download(request, self.data_dir, record)
        else:
            response = self.files.content(request, record, download=True)
        if response.status_code != 200 or request.method != "GET":
            return response
        artifact = uuid4().hex
        filename = f"media-{record['id']}"
        with self._connect(writable=True) as conn:
            run = start_export(conn, "web", "browser")
            add_artifact(conn, run, artifact, 1, filename, record['size'], record['blake3'], [(record, filename)])
        return self._track_download(response, run, artifact, record['size'], record['blake3'], True)
