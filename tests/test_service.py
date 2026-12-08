import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import asynccontextmanager, closing
from pathlib import Path

from collector.cli import main
from collector.config import Config, SourceConfig, read_config
from collector.db import CollectorDB
from collector.instance import Instance
from collector.run_lock import run_lock
from collector.service import CollectorService
from collector.source import MediaStream, Occurrence, ScanResult, ScopeConfig, SourceError, now_ms
from collector.storage import LocalStorage


SCOPE = ScopeConfig('fixture', 'inbox', 'fixture', 'fixture')
MINUTE = 60_000


def occurrence(key):
    return Occurrence(key, {'id': key})


async def body():
    yield b'same bytes'


async def eventually(condition):
    async with asyncio.timeout(3):
        while not condition():
            await asyncio.sleep(0.005)


class Adapter:
    namespace = SCOPE.namespace
    scopes = [SCOPE.scope_key]

    def __init__(self, scan, open_media=None):
        self.scan = scan
        self._open = open_media

    @asynccontextmanager
    async def open_media(self, locator):
        if self._open:
            await self._open(locator['id'])
        yield MediaStream(body())


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory(prefix='collector-python-')
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.path = self.directory / 'collector.sqlite'
        self.db = CollectorDB(self.path)
        self.addCleanup(self.db.close)
        self.db.migrate()
        self.storage = LocalStorage(self.directory / 'media', min_free_bytes=0)
        await self.storage.init()

    @asynccontextmanager
    async def run_service(self, adapter, **overrides):
        config = Config({SCOPE.source_id: SourceConfig(adapter, MINUTE)}, [SCOPE],
                        min_free_bytes=0, **overrides)
        task = asyncio.create_task(CollectorService(self.db, self.storage, config, tick_s=0.005).run())
        try:
            yield
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    def queue(self):
        return self.db.status(now_ms())['queue']

    async def test_scans_while_downloading_and_deduplicates_publications(self):
        started = asyncio.Event()
        release = asyncio.Event()
        reads = []

        async def scan(_scope, cursor, *, timeout_s):
            if cursor is None:
                return ScanResult([occurrence('a')], 1, delay_ms=0)
            await asyncio.wait_for(started.wait(), timeout_s)
            return ScanResult([occurrence('a'), occurrence('b')], 2)

        async def download(key):
            reads.append(key)
            if key == 'a':
                started.set()
                await release.wait()

        async with self.run_service(Adapter(scan, download)):
            await eventually(lambda: self.queue()['done'] == 1)
            self.assertEqual(self.queue()['downloading'], 1)
            release.set()
            await eventually(lambda: self.queue()['done'] == 2)

        self.assertEqual(sorted(reads), ['a', 'b'])
        with closing(sqlite3.connect(self.path)) as database:
            self.assertEqual(database.execute('SELECT count(*) FROM media').fetchone()[0], 1)
            self.assertEqual(database.execute(
                'SELECT count(*) FROM media_occurrences WHERE media_id IS NOT NULL',
            ).fetchone()[0], 2)

    async def test_backpressure_preserves_cursor_until_the_whole_batch_is_emitted(self):
        release = asyncio.Event()
        reads = []

        async def scan(_scope, cursor, *, timeout_s):
            reads.append(cursor)
            return ScanResult([occurrence('a'), occurrence('b'), occurrence('c')], 'saved')

        async def download(key):
            if key == 'a':
                await release.wait()

        async with self.run_service(Adapter(scan, download), queue_limit=1):
            await eventually(lambda: self.queue()['downloading'] == 1)
            self.assertIsNone(self.db.due_scopes(now_ms())[0]['cursor'])
            self.assertEqual(self.db.pending_count(), 1)
            release.set()
            await eventually(lambda: self.queue()['done'] == 3)
            self.assertEqual(self.db.due_scopes(now_ms() + 2 * MINUTE)[0]['cursor'], 'saved')
            self.assertEqual(reads, [None])

    async def test_restart_recovers_published_bytes_and_retries_interrupted_download(self):
        now = now_ms()
        self.db.sync_scopes([SCOPE], now)
        self.db.commit_scan(self.db.due_scopes(now)[0], [occurrence(key) for key in ['published', 'active', 'gone']],
                            'saved', now + MINUTE, 10, now)
        jobs = self.db.get_pending(now, [SCOPE.source_id], 2)
        stage = await self.storage.stage(jobs[0]['id'], body())
        self.db.stage(jobs[0]['id'], stage)
        await self.storage.publish(stage)

        self.db.close()
        self.db = CollectorDB(self.path)
        self.addCleanup(self.db.close)
        reads = []

        async def scan(_scope, cursor, *, timeout_s):
            self.fail('saved scan is not due')

        async def download(key):
            reads.append(key)
            if key == 'gone':
                raise SourceError('gone upstream', kind='unavailable')

        with self.assertLogs('collector.service', level='WARNING'):
            async with self.run_service(Adapter(scan, download)):
                await eventually(lambda: self.queue()['done'] == 2 and self.queue()['unavailable'] == 1)

        self.assertEqual(sorted(reads), ['active', 'gone'])
        self.assertEqual(self.db.due_scopes(now + MINUTE)[0]['cursor'], 'saved')
        error = self.db.status(now_ms())['errors'][0]
        self.assertEqual(error['error'], 'gone upstream')
        self.assertTrue(self.db.retry(error['id'], now_ms()))


class CliTests(unittest.TestCase):
    def test_init_status_and_exclusive_lock(self):
        with tempfile.TemporaryDirectory(prefix='collector-cli-') as directory:
            root = Path(directory)
            self.assertEqual(main(['init', str(root)]), 0)
            config = root / 'collector.yaml'
            self.assertEqual(read_config(config, object()).scopes, [])
            config.write_text('sources: []\n# keep this edit\n', encoding='utf-8')
            instance = Instance.open(root)
            for _ in range(2):
                self.assertEqual(main(['init', str(root)]), 0)
                self.assertTrue(instance.current())
            self.assertIn('# keep this edit', config.read_text(encoding='utf-8'))
            lock = root / 'data' / '.run-lock.sqlite'
            with run_lock(lock):
                self.assertEqual(main(['init', str(root)]), 1)
                self.assertEqual(json.loads(self._command(root, 'status').stdout)['queue']['waiting'], 0)
            with run_lock(lock):
                pass

    def _command(self, root, *args):
        env = os.environ | {'PYTHONPATH': str(Path(__file__).resolve().parents[1])}
        return subprocess.run([sys.executable, '-m', 'collector', *args], cwd=root, env=env,
                              text=True, encoding='utf-8', capture_output=True, timeout=15)

    def test_instances_keep_separate_queues_and_ignore_parent_configuration(self):
        with tempfile.TemporaryDirectory(prefix='collector-instances-') as directory:
            parent = Path(directory)
            first, second = parent / 'first', parent / 'second'
            for root in (first, second):
                self.assertEqual(main(['init', str(root)]), 0)
            a, b = Instance.open(first), Instance.open(second)
            self.assertNotEqual(a.cookie_scope, b.cookie_scope)
            with closing(CollectorDB(a.database)) as db:
                db.sync_scopes([SCOPE], 1)
                db.commit_scan(db.due_scopes(1)[0], [occurrence('only in first')], None, 60_000, 10, 1)
            self.assertEqual(json.loads(self._command(first, 'status').stdout)['queue']['waiting'], 1)
            self.assertEqual(json.loads(self._command(second, 'status').stdout)['queue']['waiting'], 0)

            (parent / 'collector.yaml').write_text('sources: []\n', encoding='utf-8')
            (second / 'collector.yaml').unlink()
            for args in (('run',), ('web', 'serve'), ('web', 'check'), ('telegram', 'run')):
                missing = self._command(second, *args)
                self.assertEqual(missing.returncode, 1, missing.stderr)
                self.assertIn(str(second / 'collector.yaml'), missing.stderr)

            a.database.unlink()
            self.assertEqual(main(['init', str(first)]), 0)
            self.assertFalse(a.current())
            self.assertTrue(b.current())
            self.assertEqual(json.loads(self._command(first, 'status').stdout)['queue']['waiting'], 0)

    def test_example_uses_the_same_scope_and_defaults(self):
        example = Path(__file__).resolve().parents[1] / 'collector.example.yaml'
        config = read_config(example, object())
        self.assertEqual([scope.scope_key for scope in config.scopes], ['po', 'wg'])
        self.assertEqual(config.sources['imageboards'].poll_interval_ms, 120_000)
