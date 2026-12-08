import logging
import sqlite3
import zipfile
from urllib.parse import quote

from anyio import CancelScope
from blake3 import blake3
from starlette.concurrency import run_in_threadpool
from starlette.responses import Response, StreamingResponse

from ..exporting import download_name, open_archived


log = logging.getLogger(__name__)


def archived_download(request, data_dir, record):
    try:
        with open_archived(data_dir, record):
            pass
    except (OSError, KeyError, zipfile.BadZipFile):
        return Response(status_code=404)
    filename = quote(download_name(record["name"], record["id"]), safe="")
    headers = {"Content-Disposition": f"attachment; filename*=utf-8''{filename}",
               "Content-Length": str(record["size"]), "X-Content-Type-Options": "nosniff"}
    if request.method == "HEAD":
        return Response(headers=headers, media_type="application/octet-stream")

    def chunks():
        with open_archived(data_dir, record) as stream:
            yield from iter(lambda: stream.read(1024 * 1024), b"")

    return StreamingResponse(chunks(), headers=headers, media_type="application/octet-stream")


class TrackedDownload:
    def __init__(self, response, run_id, size, digest, finalize, *, temporary=None):
        self.response = response
        self.response.headers["X-Collector-Export-Id"] = run_id
        self.size = size
        self.digest = digest
        self.finalize = finalize
        self.temporary = temporary

    async def __call__(self, scope, receive, send):
        # Count actual body bytes, including on servers that support file offload.
        extensions = {k: v for k, v in scope.get("extensions", {}).items() if k != "http.response.pathsend"}
        status, sent, complete = None, 0, False
        hasher = blake3()

        async def send_tracked(message):
            nonlocal status, sent, complete
            await send(message)
            if message["type"] == "http.response.start":
                status = message["status"]
            elif message["type"] == "http.response.body":
                body = message.get("body", b"")
                sent += len(body)
                hasher.update(body)
                complete = not message.get("more_body", False)

        try:
            await self.response({**scope, "extensions": extensions}, receive, send_tracked)
        finally:
            delivered = status in (200, 206) and complete and sent == self.size and hasher.hexdigest() == self.digest
            with CancelScope(shield=True):
                try:
                    await run_in_threadpool(self.finalize, delivered, sent)
                except (OSError, sqlite3.Error):
                    log.warning("web_export_receipt_unavailable", exc_info=True)
                finally:
                    if self.temporary is not None:
                        self.temporary.unlink(missing_ok=True)
