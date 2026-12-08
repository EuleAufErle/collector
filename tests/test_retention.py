import asyncio
import os
import sqlite3
import unittest
import zipfile
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from blake3 import blake3

from collector.config import Config, SourceConfig
from collector.db import CollectorDB
from collector.retention import Retention, archive_statistics
from collector.schema import INITIAL_SCHEMA
from collector.service import CollectorService
from collector.source import Occurrence, ScanResult, ScopeConfig
from collector.storage import LocalStorage


class Adapter:
    namespace = "fixture"
    scopes = ["board"]

    def __init__(self):
        self.polled = asyncio.Event()

    async def scan(self, scope, cursor, **options):
        self.polled.set()
        return ScanResult([], cursor)


class RetentionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.db = self.enterContext(closing(CollectorDB(self.directory / "collector.sqlite")))
        self.db.migrate()
        self.connection = self.db._db
        self.storage = LocalStorage(self.directory / "media", min_free_bytes=0)
        await self.storage.init()

    def config(self, *, protect=False, archive_percent=50):
        return Config({"demo": SourceConfig(Adapter(), 60_000, 4096, 20, archive_percent)},
                      [ScopeConfig("demo", "board", "fixture", "fixture")],
                      protect_relevant=protect, min_free_bytes=0)

    def media(self, contents, *, date=0, marked=False, rating=None):
        digest = blake3(contents).hexdigest()
        key = f"blake3/{digest[:2]}/{digest}"
        target = self.storage.media_dir / key
        target.parent.mkdir(exist_ok=True)
        target.write_bytes(contents)
        media_id = self.connection.execute("""
            INSERT INTO media (blake3, storage_key, size, media_type, first_saved_at,
                               owner_source_id, deletion_requested_at)
            VALUES (?, ?, ?, 'image/png', ?, 'demo', ?)
        """, (digest, key, len(contents), date, 1 if marked else None)).lastrowid
        if rating is not None:
            self.connection.execute("INSERT INTO media_review VALUES (?, ?, 1, 1)", (media_id, rating))
        return media_id, target

    def state(self, media_id):
        return self.connection.execute("SELECT * FROM media WHERE id = ?", (media_id,)).fetchone()

    async def test_marked_bytes_trigger_one_lossless_batch(self):
        retention = Retention(self.db, self.storage, self.config())
        await retention.initialize()
        first, path = self.media(b"a" * 410, marked=True)
        await retention.maintain("demo")
        self.assertTrue(path.exists())
        second, second_path = self.media(b"b" * 410, marked=True)
        await retention.maintain("demo")

        first_state, second_state = self.state(first), self.state(second)
        self.assertEqual(first_state["retention_state"], "archived")
        self.assertEqual(first_state["archive_id"], second_state["archive_id"])
        self.assertFalse(path.exists())
        self.assertFalse(second_path.exists())
        with zipfile.ZipFile(self.directory / "archives" / f'{first_state["archive_id"]}.zip') as archive:
            self.assertEqual(archive.read(first_state["blake3"]), b"a" * 410)
            self.assertEqual(archive.read(second_state["blake3"]), b"b" * 410)

    async def test_quota_orders_by_marks_then_rating_and_age(self):
        old, _ = self.media(b"o" * 500, rating=0)
        recent, _ = self.media(b"r" * 500, date=2, rating=0)
        marked, _ = self.media(b"m" * 500, date=10, marked=True, rating=1)
        relevant, _ = self.media(b"a" * 1200, rating=1)
        unreviewed, _ = self.media(b"u" * 1300)
        retention = Retention(self.db, self.storage, self.config())
        await retention.initialize()
        await retention.maintain("demo")
        self.assertEqual([self.state(media_id)["retention_state"]
                          for media_id in (marked, old, recent, unreviewed, relevant)],
                         ["archived", "archived", "original", "original", "original"])

    async def test_archive_budget_purges_oldest_and_preserves_metadata(self):
        retention = Retention(self.db, self.storage, self.config(archive_percent=35))
        await retention.initialize()
        first, _ = self.media(os.urandom(900), marked=True)
        await retention.maintain("demo")
        first_archive = self.state(first)["archive_id"]
        self.connection.execute("INSERT INTO media_review VALUES (?, 0, 1, 1)", (first,))
        stats = archive_statistics(self.connection)["items"][0]
        self.assertEqual(stats["review"]["irrelevant"]["count"], 1)
        second, _ = self.media(os.urandom(900), marked=True)
        await retention.maintain("demo")
        self.assertEqual(self.state(first)["retention_state"], "deleted")
        self.assertEqual(self.state(first)["size"], 900)
        self.assertFalse((self.directory / "archives" / f"{first_archive}.zip").exists())
        self.assertEqual(self.state(second)["retention_state"], "archived")
        self.connection.execute("UPDATE media_review SET is_relevant = 1 WHERE media_id = ?", (first,))
        stats = archive_statistics(self.connection)["items"][-1]
        self.assertEqual(stats["archive_id"], first_archive)
        self.assertIsNotNone(stats["removed_at"])
        self.assertEqual(stats["review"]["irrelevant"]["count"], 1)

    async def test_archive_inventory_migrates_from_database_without_reading_zip(self):
        with closing(CollectorDB(self.directory / "old.sqlite")) as legacy:
            with patch("collector.db.SCHEMA_VERSION", 6):
                legacy.migrate()
            legacy._db.execute("INSERT INTO retention_archives VALUES (1, 'demo', 'ready', 8, 1, 123)")
            legacy._db.execute("""
                INSERT INTO media (blake3, storage_key, size, media_type, first_saved_at, retention_state, archive_id)
                VALUES (?, 'example', 8, 'image/png', 1, 'archived', 1)
            """, ("a" * 64,))
            legacy.migrate()
            stats = archive_statistics(legacy._db)["items"][0]
            self.assertEqual((stats["archive_id"], stats["size"], stats["legacy"]), (1, 8, 1))
            self.assertEqual(stats["review"]["unreviewed"]["count"], 1)

    async def test_full_protected_source_stops_scanning_and_resumes(self):
        media_id, path = self.media(b"p" * 4096, rating=1, marked=True)
        config = self.config(protect=True)
        service = CollectorService(self.db, self.storage, config, tick_s=0.01)
        adapter = config.sources["demo"].adapter
        task = asyncio.create_task(service.run())
        try:
            async with asyncio.timeout(4):
                while "demo" not in service.retention.paused:
                    await asyncio.sleep(0.01)
                self.assertFalse(adapter.polled.is_set())
                self.assertTrue(path.exists())
                self.connection.execute("UPDATE media_review SET is_relevant = 0 WHERE media_id = ?", (media_id,))
                await adapter.polled.wait()
                self.assertNotIn("demo", service.retention.paused)
                self.assertEqual(self.state(media_id)["retention_state"], "archived")
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_interrupted_build_keeps_original_and_releases_rows(self):
        media_id, path = self.media(b"uncommitted")
        archive_id = self.connection.execute("""
            INSERT INTO retention_archives (source_id, state, created_at) VALUES ('demo', 'building', 1)
        """).lastrowid
        self.connection.execute("UPDATE media SET archive_id = ? WHERE id = ?", (archive_id, media_id))
        archive_path = self.directory / "archives" / f"{archive_id}.zip"
        archive_path.parent.mkdir()
        archive_path.write_bytes(b"incomplete")
        retention = Retention(self.db, self.storage, self.config())
        await retention.initialize()
        self.assertTrue(path.exists())
        self.assertFalse(archive_path.exists())
        self.assertIsNone(self.state(media_id)["archive_id"])

    async def test_protection_also_applies_to_existing_archives(self):
        retention = Retention(self.db, self.storage, self.config())
        await retention.initialize()
        media_id, _ = self.media(b"a" * 900, marked=True)
        await retention.maintain("demo")
        self.connection.execute("INSERT INTO media_review VALUES (?, 1, 1, 1)", (media_id,))

        protected = Retention(self.db, self.storage, self.config(protect=True, archive_percent=0))
        await protected.initialize()
        await protected.maintain("demo")
        self.assertEqual(self.state(media_id)["retention_state"], "archived")
        self.connection.execute("UPDATE media_review SET is_relevant = 0 WHERE media_id = ?", (media_id,))
        await protected.maintain("demo")
        self.assertEqual(self.state(media_id)["retention_state"], "deleted")

    async def test_new_publication_of_purged_file_does_not_recreate_original(self):
        data = b"s" * 900
        media_id, path = self.media(data, marked=True)
        config = self.config(archive_percent=0)
        service = CollectorService(self.db, self.storage, config)
        await service.retention.initialize()
        await service.retention.maintain("demo")
        self.assertEqual(self.state(media_id)["retention_state"], "deleted")
        self.db.sync_scopes(config.scopes, 1)
        scope, = self.db.due_scopes(1)
        self.db.commit_scan(scope, [Occurrence("new", {})], None, 10, 10, 1)
        job, = self.db.get_pending(1, ["demo"], 1)

        async def body():
            yield data

        stage = await self.storage.stage(job["id"], body())
        self.db.stage(job["id"], stage)
        await service._finish_staged(dict(job, stage=stage))
        self.assertFalse(path.exists())
        self.assertEqual(self.connection.execute("SELECT media_id FROM media_occurrences").fetchone()[0], media_id)

    async def test_restore_keeps_other_batch_members_and_cleans_empty_archive(self):
        retention = Retention(self.db, self.storage, self.config())
        await retention.initialize()
        first, first_path = self.media(b"i" * 500, marked=True)
        second, second_path = self.media(b"j" * 500, marked=True)
        await retention.maintain("demo")
        archive_id = self.state(first)["archive_id"]
        archive = self.directory / "archives" / f"{archive_id}.zip"
        for media_id, path, body in ((first, first_path, b"i" * 500), (second, second_path, b"j" * 500)):
            self.connection.execute("INSERT INTO media_restores VALUES (?, 'pending', 1, NULL)", (media_id,))
            self.assertFalse(retention._purge(archive_id))
            await retention.restore_pending()
            restored = self.state(media_id)
            self.assertEqual(restored["retention_state"], "original")
            self.assertIsNone(restored["archive_id"])
            self.assertEqual(path.read_bytes(), body)
            self.assertEqual(archive.exists(), media_id == first)

    async def test_rejects_restore_that_would_trigger_immediate_archiving(self):
        retention = Retention(self.db, self.storage, self.config())
        await retention.initialize()
        archived, path = self.media(b"a" * 900, marked=True)
        await retention.maintain("demo")
        self.media(b"b" * 3500)
        self.connection.execute("INSERT INTO media_restores VALUES (?, 'pending', 1, NULL)", (archived,))
        await retention.restore_pending()
        self.assertFalse(path.exists())
        self.assertEqual(self.state(archived)["retention_state"], "archived")
        self.assertEqual(tuple(self.connection.execute("SELECT state, error FROM media_restores").fetchone()),
                         ("failed", "originals_quota"))

    def test_v1_migration_uses_first_source_to_link_shared_media(self):
        path = self.directory / "old.sqlite"
        with closing(sqlite3.connect(path)) as conn:
            conn.executescript(INITIAL_SCHEMA + "PRAGMA user_version = 1;")
            conn.execute("INSERT INTO media VALUES (1, ?, 'original', 42, 'image/png', 1)", ("a" * 64,))
            conn.executemany("""
                INSERT INTO media_occurrences (namespace, external_key, source_type, source_id, locator_json,
                    metadata_json, metadata_version, discovered_at, media_id, linked_at)
                VALUES ('fixture', ?, 'fixture', ?, '{}', '{}', 1, 1, 1, ?)
            """, (("one", "later", 4), ("two", "owner", 2)))
            conn.commit()
        with closing(CollectorDB(path)) as old:
            old.migrate()
            self.assertEqual(tuple(old._db.execute(
                "SELECT owner_source_id, retention_state, size FROM media"
            ).fetchone()), ("owner", "original", 42))
