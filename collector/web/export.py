import json
import logging
import os
import shutil
import zipfile
from contextlib import contextmanager
from pathlib import Path
from tempfile import mkstemp
from urllib.parse import quote

from starlette.background import BackgroundTask
from starlette.responses import FileResponse, Response, StreamingResponse

from ..retention import archive_path, original_path
from ..storage import BLAKE3_HASH
from .media import _filename


log = logging.getLogger(__name__)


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


def archived_download(request, data_dir, record):
    try:
        with open_archived(data_dir, record):
            pass
    except (OSError, KeyError, zipfile.BadZipFile):
        return Response(status_code=404)
    filename = quote(_filename(record["name"], record["id"], None), safe="")
    headers = {"Content-Disposition": f"attachment; filename*=utf-8''{filename}",
               "Content-Length": str(record["size"]), "X-Content-Type-Options": "nosniff"}
    if request.method == "HEAD":
        return Response(headers=headers, media_type="application/octet-stream")

    def chunks():
        with open_archived(data_dir, record) as stream:
            yield from iter(lambda: stream.read(1024 * 1024), b"")

    return StreamingResponse(chunks(), headers=headers, media_type="application/octet-stream")


def export_response(data_dir, records):
    descriptor, filename = mkstemp(prefix="collector-export-", suffix=".zip")
    os.close(descriptor)
    temporary = Path(filename)
    available = 0
    try:
        with zipfile.ZipFile(temporary, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=3) as output:
            manifest = []
            for record in records:
                member = _add_media(data_dir, output, record)
                available += int(member is not None)
                metadata = {key: value for key, value in record.items() if key not in {"storage_key", "archive_id"}}
                metadata["schema_version"] = 1
                metadata["file"] = member
                manifest.append(json.dumps(metadata, ensure_ascii=False, separators=(",", ":")))
            output.writestr("manifest.jsonl", "\n".join(manifest) + "\n")
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    log.info("media_export items=%s files=%s bytes=%s", len(records), available, temporary.stat().st_size)
    return FileResponse(
        temporary, filename="collector-export.zip", media_type="application/zip",
        background=BackgroundTask(temporary.unlink, missing_ok=True),
    )


def _add_media(data_dir, output, record):
    state = record["retention_state"]
    if state == "deleted":
        return None
    member = f'media/{record["blake3"]}/{_filename(record["name"], record["id"], None)}'
    if state == "original":
        try:
            source = original_path(data_dir, record).open("rb")
        except OSError:
            log.warning("export_original_missing media=%s", record["id"])
            return None
        with source, output.open(member, "w", force_zip64=True) as target:
            shutil.copyfileobj(source, target, length=1024 * 1024)
    else:
        try:
            with open_archived(data_dir, record) as source:
                with output.open(member, "w", force_zip64=True) as target:
                    shutil.copyfileobj(source, target, length=1024 * 1024)
        except (OSError, KeyError, zipfile.BadZipFile) as error:
            if member in output.NameToInfo:
                raise OSError("Archived file read failed") from error
            log.warning("export_archive_missing media=%s", record["id"])
            return None
    return member
