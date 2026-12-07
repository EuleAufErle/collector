import asyncio
import unittest
from contextlib import asynccontextmanager, closing
from pathlib import Path
from tempfile import TemporaryDirectory

from collector.adapters.fourchan import FourChan
from collector.config import Config, SourceConfig
from collector.db import CollectorDB
from collector.service import CollectorService
from collector.source import MediaStream, Occurrence, ScanResult, ScopeConfig, now_ms
from collector.storage import LocalStorage
from test_fourchan import HTTP, Response
from test_service import eventually


class Fixture(FourChan):
    def __init__(self):
        super().__init__({"boards": ["po"]}, HTTP())
        self.started = asyncio.Event()
        self.interrupted = asyncio.Event()
        self.deliver = asyncio.Event()

    async def scan(self, scope, cursor, **kwargs):
        return ScanResult([], None)

    @asynccontextmanager
    async def open_media(self, locator):
        async def stream():
            self.started.set()
            try:
                await self.deliver.wait()
                yield b"attachment"
            finally:
                if not self.deliver.is_set():
                    self.interrupted.set()
        yield MediaStream(stream())


class ThreadQueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.db = self.enterContext(closing(CollectorDB(self.root / "collector.sqlite")))
        self.db.migrate()
        self.storage = LocalStorage(self.root / "media", min_free_bytes=0)
        await self.storage.init()
        self.adapter = Fixture()
        self.config = Config(None, {"test": SourceConfig(self.adapter, 60_000)},
                             [ScopeConfig("test", "po", "4chan", "4chan")], min_free_bytes=0)
        self.db.sync_scopes(self.config.scopes, 1)
        self.service = CollectorService(self.db, self.storage, self.config, tick_s=0.01)
        self.key = ("4chan", "po", 42)

    def add(self, thread, post, attachment=1):
        occurrence = Occurrence(f"po/{post}/{attachment}", {}, metadata={
            "board": "po", "thread": thread, "post": post, "threadTitle": "Origami",
        })
        self.db.commit_scan({"source_id": "test", "scope_key": "po"}, [occurrence], None, 1, 100, 1)

    async def save(self, contents):
        job, = self.db.get_pending(1, ["test"], 1)

        async def stream():
            yield contents

        stage = await self.storage.stage(job["id"], stream())
        self.db.stage(job["id"], stage)
        media = await self.storage.publish(stage)
        return self.db.finish(job["id"], media, 1), self.storage.media_dir / media["storage_key"]

    async def test_pausing_running_download_keeps_queue_until_manually_resumed(self):
        self.add(42, 43)
        self.add(42, 43, 2)
        thread, = self.db.threads.list()
        self.assertEqual((thread["title"], thread["posts"], thread["waiting"]), ("Origami", 1, 2))
        self.adapter._http.responses.append(Response(200))
        task = asyncio.create_task(self.service.run())
        try:
            async with asyncio.timeout(4):
                await self.adapter.started.wait()
                self.assertEqual(self.db.threads.set_action(self.key, "pause"), "paused")
                await self.adapter.interrupted.wait()
                await eventually(lambda: self.db.threads.list()[0]["waiting"] == 2)
                self.assertEqual(self.db.pending_count(), 0)
                self.assertEqual(self.db.threads.set_action(self.key, "resume"), "active")
                self.adapter.deliver.set()
                await eventually(lambda: self.db.status(now_ms())["queue"]["done"] == 2)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_404_retires_paused_thread_and_discards_queue(self):
        self.add(42, 43)
        self.db.threads.set_action(self.key, "pause")
        self.adapter._http.responses.append(Response(404))
        task = asyncio.create_task(self.service.run())
        try:
            await eventually(lambda: self.db.threads.state(self.key) == "expired")
            self.assertEqual(self.db.threads.list(), [])
            self.add(42, 44)
            self.assertEqual(self.db.threads.list(), [])
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_purge_removes_exclusive_original_and_metadata_only(self):
        self.add(42, 42)
        exclusive, original = await self.save(b"exclusive")
        self.add(42, 43)
        shared, shared_path = await self.save(b"shared")
        self.add(46, 47)
        await self.save(b"shared")
        self.add(42, 44)
        archived, archived_path = await self.save(b"archived")
        self.add(42, 45)
        connection = self.db._db
        connection.execute("INSERT INTO media_review VALUES (?, 1, 1, 1)", (exclusive,))
        await self.service.retention._archive("test", connection.execute(
            "SELECT * FROM media WHERE id = ?", (archived,),
        ).fetchall())
        self.assertFalse(archived_path.exists())
        archive_path, = (self.root / "archives").glob("*.zip")
        archived_bytes = archive_path.read_bytes()
        self.assertEqual(self.db.threads.set_action(self.key, "purge"), "purging")
        await self.service._clean_threads(set())
        self.assertEqual(self.db.threads.state(self.key), "canceled")
        self.assertFalse(original.exists())
        self.assertTrue(shared_path.exists())
        self.assertEqual(archive_path.read_bytes(), archived_bytes)
        self.assertIsNone(connection.execute("SELECT id FROM media WHERE id = ?", (exclusive,)).fetchone())
        self.assertIsNone(connection.execute("SELECT media_id FROM media_review WHERE media_id = ?", (exclusive,)).fetchone())
        self.assertEqual(connection.execute("SELECT count(*) FROM media_occurrences WHERE media_id = ?", (shared,)).fetchone()[0], 1)
        self.assertEqual(connection.execute("SELECT count(*) FROM media_occurrences WHERE media_id = ?", (archived,)).fetchone()[0], 1)

    async def test_cancel_during_publication_removes_unlinked_original(self):
        self.add(42, 42)
        job, = self.db.get_pending(1, ["test"], 1)

        async def stream():
            yield b"attachment"

        stage = await self.storage.stage(job["id"], stream())
        self.db.stage(job["id"], stage)
        media = await self.storage.publish(stage)
        original = self.storage.media_dir / media["storage_key"]
        self.assertTrue(original.is_file())
        self.db.threads.set_action(self.key, "cancel")
        self.assertIsNone(self.db.finish(job["id"], media, 1))
        await self.service._clean_threads(set())
        self.assertFalse(original.exists())
        self.assertEqual(self.db.threads.state(self.key), "canceled")
        self.assertEqual(self.db.status(1)["queue"]["staged"], 0)
