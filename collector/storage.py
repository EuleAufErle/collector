import asyncio
import errno
import os
import re
import shutil
import stat
from collections.abc import AsyncIterator, Iterable
from pathlib import Path
from uuid import uuid4

from blake3 import blake3

from .source import SourceError


TEMP_NAME = re.compile(r"[0-9]+-[0-9a-f-]{36}\.part")
BLAKE3_HASH = re.compile(r"[0-9a-f]{64}")
BINARY_MEDIA_TYPE = "application/octet-stream"
CHUNK_BYTES = 128 * 1024


async def _file_io(function, *args):
    # Cancellation must wait for filesystem work before we close
    # the file, clean up its name, or release the service's lifetime lock.
    task = asyncio.create_task(asyncio.to_thread(function, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not task.cancelled():
            task.exception()
        raise


def _raise_storage_error(error):
    if error.errno in (errno.ENOSPC, errno.EDQUOT):
        raise SourceError(f"Media storage is full ({error.strerror})", kind="disk") from error
    raise error


def _sync_directory(path):
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    except OSError as error:
        if error.errno not in (errno.EINVAL, errno.ENOTSUP):
            raise
    finally:
        os.close(fd)


def _write_chunk(output, digest, chunk):
    remaining = memoryview(chunk)
    while remaining:
        written = output.write(remaining)
        if not written:
            raise OSError("Could not write the media body")
        remaining = remaining[written:]
    digest.update(chunk)


def _matches_content(path, digest, size):
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size != size:
            return False
        hasher = blake3()
        with path.open("rb") as source:
            while chunk := source.read(CHUNK_BYTES):
                hasher.update(chunk)
        return hasher.hexdigest() == digest
    except FileNotFoundError:
        return False


class LocalStorage:
    def __init__(
        self, media_dir: str | Path, *,
        max_file_bytes: int = 100 * 1024**2, min_free_bytes: int = 128 * 1024**2,
        current=lambda: True,
    ):
        if type(max_file_bytes) is not int or max_file_bytes < 1:
            raise ValueError("max_file_bytes must be a positive integer")
        if type(min_free_bytes) is not int or min_free_bytes < 0:
            raise ValueError("min_free_bytes must be a nonnegative integer")
        self.media_dir = Path(media_dir).resolve()
        self.staging = self.media_dir / ".staging"
        self.objects = self.media_dir / "blake3"
        self.max_file_bytes = max_file_bytes
        self.min_free_bytes = min_free_bytes
        self._reserved_bytes = 0
        self._fresh_stages = {}
        self.current = current

    def check_current(self):
        if not self.current():
            raise OSError('Collector data directory was replaced')

    async def init(self) -> None:
        await _file_io(self._init)

    def _init(self):
        self.check_current()
        created = not self.media_dir.exists()
        self.media_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.staging.mkdir(exist_ok=True, mode=0o700)
        self.objects.mkdir(exist_ok=True, mode=0o700)
        _sync_directory(self.media_dir)
        if created:
            _sync_directory(self.media_dir.parent)

    def _stage_path(self, temp_name):
        if not isinstance(temp_name, str) or not TEMP_NAME.fullmatch(temp_name):
            raise ValueError("Invalid media staging filename")
        return self.staging / temp_name

    def _reserve(self, additional_bytes):
        self.check_current()
        available = shutil.disk_usage(self.media_dir).free
        if available - self._reserved_bytes - additional_bytes < self.min_free_bytes:
            raise SourceError("Media storage has reached the free-space reserve", kind="disk")
        self._reserved_bytes += additional_bytes

    async def free_bytes(self) -> int:
        self.check_current()
        return (await _file_io(shutil.disk_usage, self.media_dir)).free

    async def stage(
        self, job_id: int, stream: AsyncIterator[bytes], *,
        size: int | None = None, media_type: str | None = None,
    ) -> dict:
        temp_name = f"{job_id}-{uuid4()}.part"
        temp_path = self._stage_path(temp_name)
        iterator = aiter(stream)
        created = False
        succeeded = False
        remaining = 0
        bytes_read = 0
        hasher = blake3()

        try:
            try:
                if size is not None and (type(size) is not int or size < 0):
                    raise SourceError("Source returned an invalid media size")
                if size is not None and size > self.max_file_bytes:
                    raise SourceError("Media exceeds the configured maximum file size", kind="unavailable")

                self._reserve(size or 0)
                remaining = size or 0
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
                fd = os.open(temp_path, flags, 0o600)
                created = True
                with os.fdopen(fd, "wb", buffering=0) as output:
                    async for chunk in iterator:
                        if not isinstance(chunk, (bytes, bytearray)):
                            raise TypeError("Media stream must return bytes")
                        bytes_read += len(chunk)
                        if bytes_read > self.max_file_bytes:
                            raise SourceError("Media exceeds the configured maximum file size", kind="unavailable")
                        if size is None:
                            self._reserve(len(chunk))
                            remaining += len(chunk)
                        elif len(chunk) > remaining:
                            raise SourceError("Media body exceeds its declared size")

                        await _file_io(_write_chunk, output, hasher, chunk)
                        remaining -= len(chunk)
                        self._reserved_bytes -= len(chunk)

                    if size is not None and bytes_read != size:
                        raise SourceError("Media body is shorter than its declared size")
                    await _file_io(os.fsync, output.fileno())
            finally:
                close = getattr(iterator, "aclose", None)
                if close is not None:
                    await close()

            self.check_current()
            await _file_io(_sync_directory, self.staging)
            digest = hasher.hexdigest()
            self._fresh_stages[temp_name] = (digest, bytes_read)
            succeeded = True
            return {
                "hash": digest,
                "size": bytes_read,
                "media_type": media_type or BINARY_MEDIA_TYPE,
                "temp_name": temp_name,
            }
        except OSError as error:
            _raise_storage_error(error)
        finally:
            self._reserved_bytes -= remaining
            if created and not succeeded and self.current():
                temp_path.unlink(missing_ok=True)

    async def publish(self, stage: dict) -> dict:
        digest = stage["hash"]
        size = stage["size"]
        temp_name = stage["temp_name"]
        if not isinstance(digest, str) or not BLAKE3_HASH.fullmatch(digest) or type(size) is not int or size < 0:
            raise SourceError("Staged media has an invalid digest or size")
        temp_path = self._stage_path(temp_name)
        prefix = digest[:2]
        directory = self.objects / prefix
        fresh = self._fresh_stages.pop(temp_name, None) == (digest, size)
        try:
            await _file_io(self._publish, temp_path, directory, digest, size, fresh)
        except OSError as error:
            _raise_storage_error(error)
        return {
            "hash": digest,
            "size": size,
            "media_type": stage["media_type"],
            "storage_key": f"blake3/{prefix}/{digest}",
        }

    def _publish(self, temp_path, directory, digest, size, fresh):
        self.check_current()
        destination = directory / digest
        if fresh or _matches_content(temp_path, digest, size):
            directory.mkdir(exist_ok=True, mode=0o700)
            try:
                # Keep the staged name until the new directory entry is durable.
                os.link(temp_path, destination)
            except (FileExistsError, FileNotFoundError) as error:
                if not _matches_content(destination, digest, size):
                    raise SourceError("Published media is missing or failed its digest check") from error
        elif not _matches_content(destination, digest, size):
            raise SourceError("No valid copy of the staged media could be recovered")

        self.check_current()
        _sync_directory(directory)
        _sync_directory(self.objects)
        temp_path.unlink(missing_ok=True)

    async def discard(self, temp_name: str) -> None:
        temp_path = self._stage_path(temp_name)
        self._fresh_stages.pop(temp_name, None)
        await _file_io(lambda: temp_path.unlink(missing_ok=True) if self.current() else None)

    async def cleanup(self, retained_temp_names: Iterable[str] = ()) -> None:
        retained = set(retained_temp_names)
        await _file_io(self._cleanup, retained)
        self._fresh_stages = {name: item for name, item in self._fresh_stages.items() if name in retained}

    def _cleanup(self, retained):
        self.check_current()
        for path in self.staging.iterdir():
            if TEMP_NAME.fullmatch(path.name) and path.name not in retained:
                path.unlink(missing_ok=True)
