import logging
import os
import re
import stat
import subprocess
from pathlib import Path
from shutil import which
from tempfile import NamedTemporaryFile

from anyio import Lock
from PIL import Image, ImageOps
from starlette.concurrency import run_in_threadpool
from starlette.responses import FileResponse, JSONResponse

from ..storage import BINARY_MEDIA_TYPE, BLAKE3_HASH


_RANGE = re.compile(r"bytes=(?:[0-9]{1,19}-[0-9]{0,19}|-[0-9]{1,19})")
_MEDIA_HEADERS = {"X-Content-Type-Options": "nosniff"}
_PREVIEW_SIZE = 384
_PREVIEW_INPUT_LIMIT = 24 * 1024**2
_PREVIEW_PIXEL_LIMIT = 12_000_000
_PREVIEW_FILE_LIMIT = 512 * 1024
_VIDEO_FORMATS = {"video/mp4": "mov", "video/webm": "matroska"}
log = logging.getLogger(__name__)
_IMAGE_FORMATS = {
    "image/jpeg": "JPEG", "image/png": "PNG", "image/gif": "GIF",
    "image/webp": "WEBP", "image/avif": "AVIF",
}
_MP4_BRANDS = {b"isom", b"iso2", b"iso4", b"iso5", b"iso6", b"mp41", b"mp42", b"avc1", b"M4V "}
_WINDOWS_DEVICE_NAMES = re.compile(r"(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)", re.IGNORECASE)


def find_ffmpeg():
    executable = which("ffmpeg")
    if executable:
        return Path(executable).resolve()
    try:
        from imageio_ffmpeg import get_ffmpeg_exe
        executable = which(get_ffmpeg_exe())
    except (ImportError, OSError, RuntimeError):
        return None
    return Path(executable).resolve() if executable else None


def _media_type(header):
    if header.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if header.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if header.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if header.startswith(b"RIFF") and header[8:12] == b"WEBP" and header[12:16] in (b"VP8 ", b"VP8L", b"VP8X"):
        return "image/webp"
    if header.startswith(b"\x1a\x45\xdf\xa3") and b"\x42\x82\x84webm" in header:
        return "video/webm"
    if len(header) >= 16 and header[4:8] == b"ftyp":
        length = int.from_bytes(header[:4], "big")
        if 16 <= length <= len(header) and length % 4 == 0:
            brands = {header[8:12], *(header[pos:pos + 4] for pos in range(16, length, 4))}
            if brands & {b"avif", b"avis"}:
                return "image/avif"
            if brands & _MP4_BRANDS:
                return "video/mp4"
    return None


def _filename(name, media_id, media_type):
    component = (name or "").replace("\\", "/").rsplit("/", 1)[-1]
    clean = "".join(char if char.isprintable() and char not in '<>:"|?*' else "_" for char in component)
    clean = clean[:180].strip(" .")
    if not clean:
        clean = f"media-{media_id}"
    if _WINDOWS_DEVICE_NAMES.match(clean):
        clean = "_" + clean
    if media_type is None and clean.lower().endswith((".htm", ".html", ".svg", ".js", ".xml", ".exe", ".cmd")):
        clean += ".bin"
    return clean


def _file_response(request, path, info, media_type, filename=None):
    # FileResponse can serve disjoint byte ranges. Full originals and a single
    # range suffice for seek/resume, and keep work bounded per request.
    ranges = request.headers.getlist("range")
    if ranges and (len(ranges) != 1 or not _RANGE.fullmatch(ranges[0])):
        return JSONResponse({"error": "Invalid byte range"}, 416, {
            **_MEDIA_HEADERS, "Content-Range": f"bytes */{info.st_size}",
        })
    return FileResponse(path, stat_result=info, media_type=media_type, filename=filename, headers=_MEDIA_HEADERS)


def _missing():
    return JSONResponse({"error": "Media file not found"}, 404)


def _regular_file(path):
    if path.resolve(strict=True) != path:
        return None
    info = path.lstat()
    return info if stat.S_ISREG(info.st_mode) else None


class MediaFiles:
    def __init__(self, data_dir: Path, ffmpeg_path: Path | None = None, *, current=lambda: True):
        self.media_dir = data_dir / "media"
        self.preview_dir = data_dir / "web-previews" / "v1"
        self._preview_lock = Lock()
        self._video_preview_lock = Lock()
        self.ffmpeg_path = ffmpeg_path
        self.current = current

    def _original(self, media):
        if not self.current() or media is None or media["retention_state"] != "original":
            return None
        digest = media["blake3"]
        if not isinstance(digest, str) or not BLAKE3_HASH.fullmatch(digest):
            return None
        expected = f"blake3/{digest[:2]}/{digest}"
        if media["storage_key"] != expected:
            return None
        path = self.media_dir / expected
        try:
            info = _regular_file(path)
            if info is None or info.st_size != media["size"]:
                return None
            with path.open("rb") as stream:
                media_type = _media_type(stream.read(4096))
        except (OSError, RuntimeError):
            return None
        return path, info, media_type

    def content(self, request, media, *, download=False):
        original = self._original(media)
        if original is None:
            return _missing()
        path, info, media_type = original
        if not download and media_type is None:
            return JSONResponse({"error": "This file is available for download"}, 415)
        filename = _filename(media["name"], media["id"], media_type) if download else None
        return _file_response(request, path, info, media_type or BINARY_MEDIA_TYPE, filename)

    def _cached(self, path):
        try:
            info = _regular_file(path)
            if info is not None and 16 <= info.st_size <= _PREVIEW_FILE_LIMIT:
                with path.open("rb") as stream:
                    if _media_type(stream.read(16)) == "image/webp":
                        return info
        except (OSError, RuntimeError):
            pass
        return None

    def _generate(self, source_path, cache_path, image_format):
        # Require canonical paths before and after creating directories so a
        # misplaced symlink cannot point writes outside the preview cache.
        parent = cache_path.parent
        temporary = None
        try:
            if parent.resolve() != parent:
                return None
            with Image.open(source_path, formats=(image_format,)) as source:
                if source.width * source.height > _PREVIEW_PIXEL_LIMIT:
                    return None
                source.thumbnail((_PREVIEW_SIZE, _PREVIEW_SIZE), Image.Resampling.LANCZOS)
                with ImageOps.exif_transpose(source) as oriented:
                    with oriented.convert("RGBA") as thumbnail:
                        thumbnail.info.clear()
                        parent.mkdir(parents=True, mode=0o700, exist_ok=True)
                        if parent.resolve() != parent:
                            return None
                        with NamedTemporaryFile(dir=parent, suffix=".part", delete=False) as stream:
                            temporary = Path(stream.name)
                            thumbnail.save(stream, "WEBP", quality=82, method=2)
            if not self.current():
                return None
            os.replace(temporary, cache_path)
            if not source_path.is_file():
                cache_path.unlink(missing_ok=True)
                return None
            return self._cached(cache_path)
        except (OSError, ValueError, SyntaxError, RuntimeError, Image.DecompressionBombError):
            return None
        finally:
            if temporary is not None and self.current():
                temporary.unlink(missing_ok=True)

    def _generate_video(self, source, cache_path, format_name):
        parent = cache_path.parent
        temporary = None
        try:
            if parent.resolve() != parent:
                return None
            parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            if parent.resolve() != parent:
                return None
            with NamedTemporaryFile(dir=parent, suffix=".part", delete=False) as output:
                temporary = Path(output.name)
            for timestamp in ("0.5", "0"):
                result = subprocess.run([
                    str(self.ffmpeg_path), "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
                    "-protocol_whitelist", "file", "-threads", "1", "-f", format_name, "-ss", timestamp,
                    "-i", str(source), "-map", "0:v:0", "-an", "-sn", "-dn", "-frames:v", "1",
                    "-filter_threads", "1", "-vf", f"scale={_PREVIEW_SIZE}:{_PREVIEW_SIZE}:force_original_aspect_ratio=decrease",
                    "-c:v", "libwebp", "-f", "webp", str(temporary),
                ], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=8,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
                if result.returncode == 0 and self._cached(temporary) is not None:
                    if not self.current() or not source.is_file():
                        return None
                    os.replace(temporary, cache_path)
                    if not source.is_file():
                        cache_path.unlink(missing_ok=True)
                        return None
                    return self._cached(cache_path)
            log.debug("video_preview_unavailable format=%s", format_name)
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            log.warning("video_preview_failed format=%s reason=%s", format_name, type(error).__name__)
        finally:
            if temporary is not None and self.current():
                temporary.unlink(missing_ok=True)
        return None

    async def preview(self, request, media):
        original = await run_in_threadpool(self._original, media)
        if original is None:
            return _missing()
        source_path, source_info, media_type = original
        image_format = _IMAGE_FORMATS.get(media_type)
        video_format = _VIDEO_FORMATS.get(media_type)
        if not video_format and (image_format is None or source_info.st_size > _PREVIEW_INPUT_LIMIT):
            return _missing()

        digest = media["blake3"]
        path = self.preview_dir / digest[:2] / f"{digest}.webp"
        info = await run_in_threadpool(self._cached, path)
        if info is None and video_format and not self.ffmpeg_path:
            return _missing()
        if info is None:
            lock = self._video_preview_lock if video_format else self._preview_lock
            async with lock:
                info = await run_in_threadpool(self._cached, path)
                if info is None:
                    if video_format:
                        info = await run_in_threadpool(self._generate_video, source_path, path, video_format)
                    else:
                        info = await run_in_threadpool(self._generate, source_path, path, image_format)
        if info is None:
            return _missing()
        return _file_response(request, path, info, "image/webp")
