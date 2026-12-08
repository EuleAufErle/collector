import json
import re
import shutil
import zipfile
from contextlib import contextmanager
from pathlib import Path
from tempfile import SpooledTemporaryFile
from uuid import uuid4

from blake3 import blake3

from .retention import archive_path, original_path
from .source import now_ms
from .storage import BLAKE3_HASH


_WINDOWS_DEVICES = re.compile(r"(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)", re.IGNORECASE)


def download_name(name, media_id, media_type=None):
    component = (name or "").replace("\\", "/").rsplit("/", 1)[-1]
    clean = "".join(char if char.isprintable() and char not in '<>:"|?*' else "_" for char in component)
    clean = clean[:180].strip(" .") or f"media-{media_id}"
    if _WINDOWS_DEVICES.match(clean):
        clean = "_" + clean
    if media_type is None and clean.lower().endswith((".htm", ".html", ".svg", ".js", ".xml", ".exe", ".cmd")):
        clean += ".bin"
    return clean


def start_export(connection, destination, target):
    run = {'id': uuid4().hex, 'destination': destination, 'target': str(target), 'requested_at': now_ms()}
    connection.execute("""
        INSERT INTO export_runs (id, destination, target, requested_at, state)
        VALUES (:id, :destination, :target, :requested_at, 'preparing')
    """, run)
    return run


def add_artifact(connection, run, artifact, part, filename, size, digest, members):
    connection.execute("""
        INSERT INTO export_artifacts (id, run_id, part, filename, size, blake3, state)
        VALUES (?, ?, ?, ?, ?, ?, 'prepared')
    """, (artifact, run['id'], part, filename, size, digest))
    connection.executemany("""
        INSERT INTO export_media (artifact_id, blake3, media_id, includes_file, source_archive_id)
        VALUES (?, ?, (SELECT id FROM media WHERE id = ? AND blake3 = ?), ?, ?)
    """, ((artifact, row['blake3'], row['id'], row['blake3'], bool(name), row['archive_id']) for row, name in members))


def finish_artifact(connection, artifact, state, receipt=None):
    connection.execute("""
        UPDATE export_artifacts SET state = ?, completed_at = ?, receipt_json = ?
        WHERE id = ? AND state = 'prepared'
    """, (state, now_ms(), json.dumps(receipt) if receipt else None, artifact))
    if state in ('failed', 'unconfirmed'):
        connection.execute('DELETE FROM export_media WHERE artifact_id = ? AND media_id IS NULL', (artifact,))


def finish_export(connection, run_id, state):
    connection.execute("""
        UPDATE export_runs SET state = ?, finished_at = ? WHERE id = ? AND state = 'preparing'
    """, (state, now_ms(), run_id))


def settle_interrupted(connection, destination):
    now = now_ms()
    connection.execute("""
        UPDATE export_artifacts SET state = 'unconfirmed', completed_at = ?
        WHERE state = 'prepared' AND run_id IN (
            SELECT id FROM export_runs WHERE destination = ? AND state = 'preparing'
        )
    """, (now, destination))
    connection.execute("""
        DELETE FROM export_media WHERE media_id IS NULL AND artifact_id IN (
            SELECT a.id FROM export_artifacts a JOIN export_runs e ON e.id = a.run_id
            WHERE e.destination = ? AND a.state IN ('failed', 'unconfirmed')
        )
    """, (destination,))
    connection.execute("""
        UPDATE export_runs SET finished_at = ?,
            state = CASE WHEN EXISTS (SELECT 1 FROM export_artifacts a
              WHERE a.run_id = export_runs.id AND a.state = 'delivered') THEN 'partial' ELSE 'failed' END
        WHERE destination = ? AND state = 'preparing'
    """, (now, destination))


def history(connection, digest):
    rows = connection.execute("""
        SELECT e.id AS export_id, e.destination, e.target, e.requested_at,
            a.id AS artifact_id, a.part, a.filename, a.size AS artifact_size, a.blake3 AS artifact_blake3,
            a.state, a.completed_at, a.receipt_json,
            m.includes_file, m.source_archive_id
        FROM export_media m JOIN export_artifacts a ON a.id = m.artifact_id
        JOIN export_runs e ON e.id = a.run_id WHERE m.blake3 = ?
        ORDER BY e.requested_at DESC, a.part DESC
    """, (digest,))
    entries = []
    for row in rows:
        entry = dict(row)
        receipt = entry.pop('receipt_json')
        entry['receipt'] = json.loads(receipt) if receipt else None
        entry['includes_file'] = bool(entry['includes_file'])
        entries.append(entry)
    return entries


def annotations(connection, media_id):
    sessions = {}
    for session_id, created_at, tag in connection.execute("""
        SELECT s.id, s.created_at, t.tag FROM tag_sessions s
        LEFT JOIN tag_session_items t ON t.session_id = s.id
        WHERE s.media_id = ? ORDER BY s.id, t.tag COLLATE NOCASE, t.tag
    """, (media_id,)):
        session = sessions.setdefault(session_id, {"kind": "tags", "created_at": created_at, "tags": []})
        if tag is not None:
            session["tags"].append(tag)
    latest = next(reversed(sessions), 0)
    changes = list(reversed(sessions.values()))
    for when, value in connection.execute("""
        SELECT changed_at, is_relevant FROM media_review_history WHERE media_id = ? ORDER BY version DESC
    """, (media_id,)):
        changes.append({"kind": "review", "created_at": when,
                        "is_relevant": None if value is None else bool(value)})
    changes.sort(key=lambda entry: entry["created_at"], reverse=True)
    return {"tag_session_id": latest, "tags": sessions[latest]["tags"] if latest else [], "history": changes}


def relevant_ids(connection, sources):
    return [row[0] for row in connection.execute("""
        SELECT m.id FROM media m JOIN media_review r ON r.media_id = m.id
        WHERE r.is_relevant = 1 AND (
            :sources IS NULL OR m.owner_source_id IN (SELECT value FROM json_each(:sources))
            OR EXISTS (SELECT 1 FROM media_occurrences o WHERE o.media_id = m.id
                       AND o.source_id IN (SELECT value FROM json_each(:sources)))
        )
        ORDER BY m.id
    """, {'sources': json.dumps(sources) if sources else None})]


def records_for(connection, ids):
    records = []
    for media_id in ids:
        row = connection.execute("""
            SELECT m.*, r.is_relevant, coalesce(r.version, 0) AS review_version,
                restore.state AS restore_state, restore.error AS restore_error
            FROM media m LEFT JOIN media_review r ON r.media_id = m.id
            LEFT JOIN media_restores restore ON restore.media_id = m.id WHERE m.id = ?
        """, (media_id,)).fetchone()
        if row is None:
            continue
        record = dict(row)
        record['occurrences'] = [dict(item) for item in connection.execute("""
            SELECT namespace, external_key, source_id, source_type, source_url, original_name,
                source_created_at, source_text, metadata_json, metadata_version, discovered_at, linked_at
            FROM media_occurrences WHERE media_id = ? ORDER BY id
        """, (media_id,))]
        for occurrence in record['occurrences']:
            occurrence['metadata'] = json.loads(occurrence.pop('metadata_json'))
        first = record['occurrences'][0] if record['occurrences'] else {}
        metadata = first.get('metadata', {})
        record.update(
            name=first.get('original_name') or f'media-{media_id}', source_type=first.get('source_type'),
            board=metadata.get('board'), thread=metadata.get('thread'), thread_title=metadata.get('threadTitle'),
        )
        if record['is_relevant'] is not None:
            record['is_relevant'] = bool(record['is_relevant'])
        record.update(annotations(connection, media_id), export_history=history(connection, record['blake3']))
        records.append(record)
    return records


@contextmanager
def open_archived(data_dir, record):
    digest = record["blake3"]
    if not BLAKE3_HASH.fullmatch(digest):
        raise OSError("Invalid archive member")
    with zipfile.ZipFile(archive_path(data_dir, record["archive_id"])) as archive:
        if archive.getinfo(digest).file_size != record["size"]:
            raise OSError("Invalid archive member size")
        with archive.open(digest) as stream:
            yield stream


def build_zip(directory, path, run, artifact, part, records, current):
    members = []
    with (zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=3) as output,
          SpooledTemporaryFile(max_size=1024 * 1024) as manifest):
        info = {**run, 'artifact_id': artifact, 'part': part, 'schema_version': 1}
        output.writestr('export.json', json.dumps(info, ensure_ascii=False, separators=(',', ':')))
        for row in records:
            if not current():
                raise OSError('Collector instance was replaced')
            name = _write_member(directory, output, row)
            members.append((row, name))
            metadata = {key: value for key, value in row.items() if key not in {'storage_key', 'archive_id'}}
            metadata.update(schema_version=1, file=name, source_archive_id=row['archive_id'])
            manifest.write((json.dumps(metadata, ensure_ascii=False, separators=(',', ':')) + '\n').encode())
        manifest.seek(0)
        with output.open('manifest.jsonl', 'w', force_zip64=True) as target:
            shutil.copyfileobj(manifest, target, length=1024 * 1024)
    digest = blake3()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return path.stat().st_size, digest.hexdigest(), members


def _write_member(directory, output, record):
    if record['retention_state'] == 'deleted':
        return None
    name = f"media/{record['blake3']}/{download_name(record['name'], record['id'])}"
    try:
        source = (original_path(directory, record).open('rb') if record['retention_state'] == 'original'
                  else open_archived(directory, record))
        with source as stream:
            digest = blake3()
            size = 0
            with output.open(name, 'w', force_zip64=True) as target:
                for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                    size += len(chunk)
                    digest.update(chunk)
                    target.write(chunk)
            if size != record['size'] or digest.hexdigest() != record['blake3']:
                raise OSError('Export member failed verification')
    except (OSError, KeyError, zipfile.BadZipFile):
        if name in output.NameToInfo:
            raise
        return None
    return name
