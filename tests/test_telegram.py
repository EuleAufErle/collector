import asyncio
import importlib.util
import json
import unittest
import zipfile
from contextlib import asynccontextmanager, closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from blake3 import blake3

from collector.adapters.fourchan import FourChan
from collector.bot_config import BotConfig
from collector.config import Config, MANUAL_SOURCE_ID, ManualConfig, SourceConfig, TelegramConfig, read_config
from collector.db import CollectorDB
from collector.exporting import history
from collector.manual_queue import parse_thread_url
from collector.retention import Retention
from collector.service import CollectorService
from collector.source import MediaStream, Occurrence, ScanResult, ScopeConfig, now_ms
from collector.storage import LocalStorage
from collector.telegram import TelegramBot, read_logs
from test_fourchan import HTTP, attachment, snapshot
from test_service import eventually


class Fixture(FourChan):
    def __init__(self):
        super().__init__({'boards': ['b']}, None)
        self.calls = []

    async def scan_thread(self, board, thread_id, cursor, **kwargs):
        self.calls.append((board, thread_id))
        return ScanResult([Occurrence('one', {}, metadata={'board': board, 'thread': thread_id, 'post': thread_id})], {})

    @asynccontextmanager
    async def open_media(self, locator):
        async def body():
            yield b'fixture'
        yield MediaStream(body())


class TelegramTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.db = self.enterContext(closing(CollectorDB(self.root / 'collector.sqlite')))
        self.db.migrate()
        self.storage = LocalStorage(self.root / 'media', min_free_bytes=0)
        await self.storage.init()
        self.yaml = self.root / 'collector.yaml'
        self.yaml.write_text('# keep me\nsources:\n  - id: regular\n    type: 4chan\n    boards: [b]\n', encoding='utf-8')

    def _media(self, content, owner, rating, other_owner=None):
        digest = blake3(content).hexdigest()
        key = f'blake3/{digest[:2]}/{digest}'
        path = self.storage.media_dir / key
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(content)
        connection = self.db._db
        media_id = connection.execute("""
            INSERT INTO media (blake3, storage_key, size, media_type, first_saved_at, owner_source_id)
            VALUES (?, ?, ?, 'image/png', 1, ?)
        """, (digest, key, len(content), owner)).lastrowid
        if rating is not None:
            connection.execute('INSERT INTO media_review VALUES (?, ?, 1, 1)', (media_id, rating))
        if other_owner:
            connection.execute("""
                INSERT INTO media_occurrences (namespace, external_key, source_id, source_type, locator_json,
                    metadata_json, metadata_version, discovered_at, media_id)
                VALUES ('4chan', ?, ?, '4chan', '{}', '{}', 1, 1, ?)
            """, (digest, other_owner, media_id))
        return media_id, path, digest

    async def test_purge_selected_sources_rechecks_rating_and_never_modifies_archives(self):
        files = {
            'regular': self._media(b'original', 'regular', 0),
            'manual': self._media(b'manual', '@manual', 0),
            'changed': self._media(b'changed', 'regular', 0),
            'shared': self._media(b'shared', 'regular', 0, 'other'),
            'outside': self._media(b'outside', 'other', 0),
            'unreviewed': self._media(b'unreviewed', 'regular', None),
            'archive': self._media(b'archive', 'regular', 0),
        }
        retention = Retention(self.db, self.storage, read_config(self.yaml, None))
        archive_row = self.db._db.execute('SELECT * FROM media WHERE id = ?', (files['archive'][0],)).fetchone()
        await retention._archive('regular', [archive_row])
        archive, = (self.root / 'archives').glob('*.zip')
        before = archive.read_bytes()
        bot = TelegramBot(None, self.db, self.yaml, self.root, TelegramConfig('test-only', 12))
        messages = []

        async def transport(method, payload):
            if method == 'sendMessage':
                messages.append(payload)

        bot.api = transport
        await bot.message('/purge_irrelevant regular, @manual', [])
        self.assertIn('3 оригиналов', messages[-1]['text'])
        self.assertTrue(files['regular'][1].exists())
        button = messages[-1]['reply_markup']['inline_keyboard'][0][0]['callback_data']
        self.db._db.execute("UPDATE media_review SET is_relevant = 1, version = 2 WHERE media_id = ?", (files['changed'][0],))
        await bot.callback(*bot.buttons.pop(button))
        self.assertIn('Удалено оригиналов: 2', messages[-1]['text'])
        for label in ('regular', 'manual'):
            media_id, path, _ = files[label]
            self.assertFalse(path.exists())
            self.assertEqual(self.db._db.execute('SELECT retention_state FROM media WHERE id = ?', (media_id,)).fetchone()[0], 'deleted')
        for label in ('changed', 'shared', 'outside', 'unreviewed'):
            self.assertTrue(files[label][1].exists(), label)
        self.assertEqual(archive.read_bytes(), before)
        await bot.message('/purge_irrelevant', [])
        self.assertIn('2 оригиналов', messages[-1]['text'])

    async def test_export_selected_sources_records_only_confirmed_telegram_documents(self):
        original = self._media(b'first file', 'regular', 1)
        archived = self._media(b'archived', '@manual', 1)
        outside = self._media(b'outside', 'outside', 1)
        self._media(b'irrelevant', '@manual', 0)
        retention = Retention(self.db, self.storage, read_config(self.yaml, None))
        item = self.db._db.execute('SELECT * FROM media WHERE id = ?', (archived[0],)).fetchone()
        await retention._archive('@manual', [item])
        bot = TelegramBot(None, self.db, self.yaml, self.root, TelegramConfig('test-only', 12))
        documents = []
        messages = []

        async def tell(text, actions=()):
            messages.append(text)

        async def doc(path, filename, run_id, part):
            with zipfile.ZipFile(path) as export:
                entry, = map(json.loads, export.read('manifest.jsonl').splitlines())
                documents.append((filename, entry, export.read(entry['file'])))
            return {'chat_id': 12, 'message_id': 32, 'file_id': 'receipt'} if part == 1 else None

        bot.tell = tell
        bot.send_export_document = doc
        with patch('collector.telegram_export.DOCUMENT_LIMIT', 6000):
            await bot.message('/export_relevant regular @manual', [])
            await asyncio.wait_for(bot.export_task, 8)
        self.assertEqual([item[2] for item in documents], [b'first file', b'archived'])
        self.assertTrue(original[1].exists())
        self.assertTrue(outside[1].exists())
        delivered, = history(self.db._db, original[2])
        retriable, = history(self.db._db, archived[2])
        self.assertEqual(delivered['receipt']['message_id'], 32)
        self.assertEqual(delivered['state'], 'delivered')
        self.assertEqual(retriable['state'], 'unconfirmed')
        self.assertEqual(retriable['source_archive_id'], 1)
        self.assertEqual(delivered['export_id'], retriable['export_id'])
        self.assertIn('Файлы: 1 из 2', messages[-1])

    def test_canonical_urls_support_fragments_and_validate_the_domain(self):
        self.assertEqual(parse_thread_url('https://boards.4chan.org/biz/thread/00052/example#p990'), ('4chan', 'biz', 52))
        self.assertEqual(parse_thread_url('https://2ch.hk/pr/res/42.html?foo=bar#55'), ('2ch', 'pr', 42))
        self.assertIsNone(parse_thread_url('https://boards.4chan.org.evil.example/pr/thread/42'))
        self.assertIsNone(parse_thread_url('https://evil.example@2ch.org/pr/res/42.html'))

    async def test_status_includes_the_manual_source_before_collector_start(self):
        bot = TelegramBot(None, self.db, self.yaml, self.root, TelegramConfig('test-only', 12))
        messages = []

        async def transport(method, payload):
            self.assertEqual(method, 'sendMessage')
            messages.append(payload['text'])

        bot.api = transport
        await bot.message('/status', [])
        self.assertEqual(len(messages), 1)
        self.assertIn('Ручные треды', messages[0])
        self.assertIn('regular', messages[0])
        self.assertIn('Оригиналы · 0 / 1024 МиБ (0%)', messages[0])
        self.assertIn('неотмеченные 0 (0%)', messages[0])

    async def test_bot_owner_only_duplicate_and_confirmed_rewatch(self):
        bot = TelegramBot(None, self.db, self.yaml, self.root, TelegramConfig('test-only', 12))
        messages = []

        async def transport(method, payload):
            if method == 'sendMessage':
                messages.append(payload)

        bot.api = transport
        url = 'https://2ch.hk/pr/res/42.html#666'
        key = ('2ch', 'pr', 42)

        async def incoming(sender, kind):
            await bot.dispatch({'message': {'text': url, 'from': {'id': sender}, 'chat': {'id': 12, 'type': kind}}})

        await incoming(99, 'private')
        await incoming(12, 'group')
        self.assertFalse(messages)
        self.assertIsNone(self.db.manual.row(key))
        await incoming(12, 'private')
        await incoming(12, 'private')
        self.assertIn('уже отслеживается', messages[-1]['text'])
        self.db.manual.remove(key)
        await CollectorService(self.db, self.storage, read_config(self.yaml, None))._clean_removed(set())
        await incoming(12, 'private')
        button = messages[-1]['reply_markup']['inline_keyboard'][0][0]
        self.assertEqual(button['text'], 'Снова отслеживать')
        self.assertEqual(self.db.manual.row(key)['state'], 'removed')
        await bot.dispatch({'callback_query': {'id': 'callback', 'data': button['callback_data'], 'from': {'id': 12},
                                               'message': {'chat': {'id': 12, 'type': 'private'}}}})
        self.assertEqual(self.db.manual.row(key)['state'], 'active')
        self.assertEqual(self.db.manual.row(key)['generation'], 3)

    async def test_manual_adapter_bypasses_the_catalog_and_source_filter(self):
        http = HTTP()
        http.responses.append(snapshot(attachment(42, 4200, sub='Unlisted thread')))
        adapter = FourChan({'boards': ['b'], 'thread_include': ['unrelated keyword']}, http)
        result = await adapter.scan_thread('po', 42, None, timeout_s=4)
        self.assertEqual([url for url, _ in http.requests], ['https://a.4cdn.org/po/thread/42.json'])
        self.assertEqual(result.occurrences[0].metadata['threadTitle'], 'Unlisted thread')
        self.assertEqual(result.cursor['lastPost'], 42)

    async def test_manual_queue_polls_unconfigured_board_and_respects_pause(self):
        fixture = Fixture()
        config = Config({}, [], min_free_bytes=0, manual_threads=ManualConfig(60_000, 999, 20, 50),
                        manual_adapters={'4chan': fixture})
        self.db.manual.add(('4chan', 'zz', 90))
        self.db.set_control('paused', '1')
        task = asyncio.create_task(CollectorService(self.db, self.storage, config, tick_s=0.01).run())
        try:
            await asyncio.sleep(0.12)
            self.assertEqual(fixture.calls, [])
            self.db.set_control('paused', '0')
            await eventually(lambda: self.db.status(now_ms())['queue']['done'] == 1)
            self.assertEqual(fixture.calls, [('zz', 90)])
            self.assertEqual(self.db.status(now_ms())['retention'][0]['source_id'], MANUAL_SOURCE_ID)
            self.assertEqual(self.db.status(now_ms())['retention'][0]['original_bytes'], 7)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_removing_regular_source_clears_queue_and_keeps_downloaded(self):
        fixture = Fixture()
        scopes = [ScopeConfig('regular', 'b', '4chan', '4chan')]
        config = Config({'regular': SourceConfig(fixture, 60_000)}, scopes, min_free_bytes=0)
        self.db.sync_scopes(scopes, 1)
        scope = {'source_id': 'regular', 'scope_key': 'b'}
        self.db.commit_scan(scope, [Occurrence('saved', {})], None, 120_000, 100, 1)
        worker = CollectorService(self.db, self.storage, config)
        job, = self.db.get_pending(1, ['regular'], 1)
        await worker._download(job)
        self.db.commit_scan(scope, [Occurrence('waiting', {})], {'nextListAt': 120_000}, 120_000, 100, 1)
        self.db.sync_scopes([], 2, configured_ids=set())
        await CollectorService(self.db, self.storage, Config({}, []))._clean_removed(set())
        status = self.db.status(2)
        self.assertEqual((status['queue']['done'], status['queue']['waiting']), (1, 0))
        self.assertEqual(self.db._db.execute('SELECT count(*) FROM media_occurrences').fetchone()[0], 1)
        self.assertEqual(self.db._db.execute('SELECT count(*) FROM media').fetchone()[0], 1)
        self.assertIsNone(self.db._db.execute('SELECT cursor_json FROM scan_scopes').fetchone()[0])

    @unittest.skipUnless(importlib.util.find_spec('ruamel'), 'Telegram YAML extra required')
    def test_editor_keeps_comments_and_validates_updates(self):
        settings = BotConfig(self.yaml, self.db)
        _, revision = settings.read()
        changed = settings.save(revision, 'manual', '@manual', ('poll_interval', '4m'))
        self.assertIn('# keep me', self.yaml.read_text(encoding='utf-8'))
        self.assertEqual(read_config(self.yaml, None).manual_threads.poll_interval_ms, 240_000)
        with self.assertRaises(ValueError):
            settings.save(revision, 'edit', 'regular', ('boards', ['biz']))
        with self.assertRaises(ValueError):
            settings.save(changed, 'manual', '@manual', ('archive_limit_percent', 120))
        self.assertEqual(settings.read()[1], changed)
        settings.save(changed, 'remove', 'regular')
        self.assertEqual(read_config(self.yaml, None).sources, {})

    @unittest.skipUnless(importlib.util.find_spec('ruamel'), 'Telegram YAML extra required')
    async def test_source_forms_create_edit_and_change_type(self):
        bot = TelegramBot(None, self.db, self.yaml, self.root, TelegramConfig('test-only', 12))
        sent = []
        sender = {'id': 12}
        chat = {'id': 12, 'type': 'private'}

        async def api(method, payload):
            if method == 'sendMessage':
                sent.append(payload)

        def buttons():
            return {row[0]['text']: row[0]['callback_data']
                    for row in sent[-1]['reply_markup']['inline_keyboard']}

        async def click(label):
            await bot.dispatch({'callback_query': {'id': 'test', 'data': buttons()[label],
                                                   'from': sender, 'message': {'chat': chat}}})

        async def send(text):
            await bot.dispatch({'message': {'from': sender, 'chat': chat, 'text': text}})

        async def enter(field, value):
            await click(field)
            await send(value)

        def source(source_id):
            data, _ = bot.config.read()
            return next(entry for entry in data['sources'] if entry['id'] == source_id)

        with patch.object(bot, 'api', new=api):
            await send('/sources')
            await click('Добавить источник')
            self.assertEqual(set(buttons()), {'4chan', '2ch', 'rule34', 'e621'})
            await click('e621')
            await send('art-feed')
            await click('Сохранить')
            self.assertIn('requires at least one tag or artist', sent[-1]['text'])
            self.assertNotIn('art-feed', read_config(self.yaml, None).sources)
            await enter('tags', 'scenery, landscape')
            await enter('artists', '["artist_a", "artist_b"]')
            await enter('start_date', '2025-01-01')
            await click('Сохранить')
            entry = source('art-feed')
            self.assertEqual((entry['tags'], entry['artists']), (['scenery', 'landscape'], ['artist_a', 'artist_b']))
            configured = read_config(self.yaml, None)
            scope = next(scope for scope in configured.scopes if scope.source_id == 'art-feed')
            self.assertEqual(scope.start_at_ms, 1_735_689_600_000)

            await send('/source art-feed')
            await enter('artists', 'artist_c, artist_d')
            await click('Применить')
            await send('/set art-feed start_date -')
            await click('Применить')
            self.assertEqual(source('art-feed')['artists'], ['artist_c', 'artist_d'])
            self.assertIsNone(source('art-feed')['start_date'])

            self.db.sync_scopes(configured.scopes, 1)
            row = {'source_id': 'regular', 'scope_key': 'b'}
            self.db.commit_scan(row, [Occurrence('pending', {})], None, 100, 100, 1)
            _, downloaded, _ = self._media(b'keep after replacement', 'regular', None)
            await send('/source regular')
            await click('Тип источника')
            self.assertEqual(set(buttons()), {'4chan', '2ch', 'rule34', 'e621'})
            await click('rule34')
            await send('adult-feed')
            self.assertIn('очистит его очередь', sent[-1]['text'])
            await enter('artists', 'artist_a')
            await enter('user_id', '123')
            await click('Сохранить')

        self.assertEqual(source('adult-feed')['type'], 'rule34')
        self.assertEqual(source('adult-feed')['user_id'], 123)
        self.assertNotIn('regular', read_config(self.yaml, None).sources)
        self.assertEqual(self.db.status(1)['queue']['waiting'], 0)
        self.assertTrue(downloaded.is_file())
        self.assertIn('# keep me', self.yaml.read_text(encoding='utf-8'))

    def test_logs_are_combined_chronologically_by_exact_level(self):
        logs = self.root / 'logs'
        logs.mkdir()
        (logs / 'collector.log.1').write_text('2026-12-07 20:00:00,000 WARNING root old\n', encoding='utf-8')
        (logs / 'collector.log').write_text('2026-12-07 20:03:00,000 WARNING root latest test-token\n', encoding='utf-8')
        (logs / 'web.log').write_text('2026-12-07 20:04:00,000 ERROR root error\n'
                                      '2026-12-07 20:02:00,000 WARNING root middle\n', encoding='utf-8')
        result = read_logs(self.root, 'WARNING', 'test-token')
        self.assertEqual(len(result), 3)
        self.assertIn('old', result[0])
        self.assertIn('middle', result[1])
        self.assertIn('latest [скрыто]', result[2])
