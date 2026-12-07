import asyncio
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from collector.source import SourceError
from collector.storage import LocalStorage


ABC_BLAKE3 = "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"


async def body(*chunks):
    for chunk in chunks:
        yield chunk


class LocalStorageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory(prefix="collector-storage-")
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)

    async def storage(self, *, max_file_bytes=1024, min_free_bytes=0):
        storage = LocalStorage(self.path, max_file_bytes=max_file_bytes, min_free_bytes=min_free_bytes)
        await storage.init()
        return storage

    def staged_names(self):
        return {path.name for path in (self.path / ".staging").iterdir()}

    async def test_streams_blake3_and_reconciles_concurrent_and_restarted_publications(self):
        storage = await self.storage()
        stages = await asyncio.gather(
            storage.stage(1, body(b"a", b"bc"), size=3, media_type="text/plain"),
            storage.stage(2, body(b"abc"), media_type="text/plain"),
        )
        self.assertEqual([item["hash"] for item in stages], [ABC_BLAKE3, ABC_BLAKE3])

        first, second = await asyncio.gather(*(storage.publish(item) for item in stages))
        self.assertEqual(first, second)
        self.assertEqual((self.path / first["storage_key"]).read_bytes(), b"abc")
        self.assertEqual(self.staged_names(), set())

        reopened = await self.storage()
        self.assertEqual(await reopened.publish(stages[0]), first)

    async def test_reconciles_valid_staging_after_restart_and_detects_damaged_media(self):
        storage = await self.storage()
        pending = await storage.stage(1, body(b"abc"))
        corrupted = await storage.stage(2, body(b"def"))
        (self.path / ".staging" / corrupted["temp_name"]).write_bytes(b"xyz")

        reopened = await self.storage()
        published = await reopened.publish(pending)
        with self.assertRaisesRegex(SourceError, "valid copy"):
            await reopened.publish(corrupted)
        (self.path / published["storage_key"]).write_bytes(b"xyz")
        with self.assertRaisesRegex(SourceError, "valid copy"):
            await reopened.publish(pending)

    async def test_checks_declared_size_actual_size_and_reserve(self):
        storage = await self.storage(max_file_bytes=3)
        for stream, size in [(body(b"x"), 4), (body(b"ab", b"cd"), None)]:
            with self.assertRaises(SourceError) as error:
                await storage.stage(1, stream, size=size)
            self.assertEqual(error.exception.kind, "unavailable")
        with self.assertRaisesRegex(SourceError, "shorter"):
            await storage.stage(2, body(b"a"), size=3)
        with self.assertRaisesRegex(SourceError, "exceeds"):
            await storage.stage(3, body(b"ab"), size=1)

        low_space = await self.storage(min_free_bytes=8)
        with patch("collector.storage.shutil.disk_usage", return_value=SimpleNamespace(free=8)):
            with self.assertRaises(SourceError) as error:
                await low_space.stage(4, body(b"x"), size=1)
            self.assertEqual(error.exception.kind, "disk")
        self.assertEqual(self.staged_names(), set())

    async def test_cleans_abandoned_parts_and_checks_names(self):
        storage = await self.storage()
        retained = await storage.stage(1, body(b"abc"))
        await storage.stage(2, body(b"def"))
        (self.path / ".staging" / "user-files").mkdir()

        await storage.cleanup([retained["temp_name"]])
        self.assertEqual(self.staged_names(), {retained["temp_name"], "user-files"})
        with self.assertRaisesRegex(ValueError, "Invalid media staging filename"):
            await storage.discard("../danger.part")

    async def test_cancellation_removes_partial_file_and_releases_disk_reservation(self):
        storage = await self.storage()
        transfer_started = asyncio.Event()
        transfer_closed = asyncio.Event()

        async def interrupted_body():
            try:
                yield b"a"
                transfer_started.set()
                await asyncio.Event().wait()
            finally:
                transfer_closed.set()

        with patch("collector.storage.shutil.disk_usage", return_value=SimpleNamespace(free=3)):
            pending = asyncio.create_task(storage.stage(1, interrupted_body(), size=3))
            try:
                await asyncio.wait_for(transfer_started.wait(), timeout=5)
                with self.assertRaises(SourceError) as error:
                    await storage.stage(2, body(b"ab"), size=2)
                self.assertEqual(error.exception.kind, "disk")
            finally:
                pending.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await pending
            self.assertTrue(transfer_closed.is_set())
            self.assertEqual(self.staged_names(), set())
            published = await storage.publish(await storage.stage(3, body(b"abc"), size=3))
            self.assertEqual(published["hash"], ABC_BLAKE3)

    async def test_cancellation_drains_an_active_publication_before_returning(self):
        storage = await self.storage()
        stage = await storage.stage(1, body(b"abc"))
        worker_started = threading.Event()
        continue_publication = threading.Event()
        original_publish = storage._publish

        def delayed_publish(*args):
            worker_started.set()
            if not continue_publication.wait(5):
                raise TimeoutError("Test was unable to release publication")
            original_publish(*args)

        with patch.object(storage, "_publish", delayed_publish):
            pending = asyncio.create_task(storage.publish(stage))
            try:
                self.assertTrue(await asyncio.to_thread(worker_started.wait, 5))
                pending.cancel()
                await asyncio.sleep(0)
                self.assertFalse(pending.done())
            finally:
                continue_publication.set()
            with self.assertRaises(asyncio.CancelledError):
                await pending

        reopened = await self.storage()
        self.assertEqual((await reopened.publish(stage))["hash"], ABC_BLAKE3)
