import asyncio
import logging
import re
import secrets
import sqlite3
from collections import deque
from dataclasses import dataclass
from datetime import date

import aiohttp
import yaml

from .bot_config import POLICY_DEFAULTS, BotConfig, source_fields
from .config import (
    IMAGEBOARD_TYPES, MANUAL_SOURCE_ID, POLICY_FIELDS, SOURCE_TYPES, ConfigLoader, configured_policies, read_config,
)
from .exporting import relevant_ids, settle_interrupted
from .manual_queue import canonical_url, parse_thread_url, thread_key
from .original_purge import candidates, counts, process, schedule, source_selection
from .run_lock import run_lock
from .runtime import service_lock
from .service import CollectorService
from .source import now_ms
from .storage import LocalStorage
from .telegram_export import send_export


log = logging.getLogger(__name__)
LOG_PATTERN = re.compile(r'^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d+ (DEBUG|INFO|WARNING|ERROR|CRITICAL) ')
REDACTIONS = re.compile(
    r'https?://[^\s<>"\']+|\b[0-9]{4,20}:[A-Za-z0-9_-]{20,100}\b|'
    r'\$argon2id\$[^\s]+|\b(?:token|password|key_hash)\s*[:=]\s*[^\s]+', re.I,
)
HELP = """Пришлите ссылку на тред 4chan или 2ch.
/threads — ручная очередь
/sources — источники и настройки
/source ID — настройки указанного источника
/manual — интервал и квоты ручной очереди
/add — добавить источник и выбрать его тип
/set ID tags ["tag_a", "tag_b"] — изменить настройку
/set ID type — выбрать другой тип источника
/set @manual poll_interval 5m — настройка ручной очереди
/cancel — закрыть форму без сохранения
/remove ID — удалить источник
/pause и /resume — пауза и запуск опроса обеих очередей
/status — состояние сбора
/export_relevant [ID, ID] — выгрузить актуальные медиа в чат
/purge_irrelevant [ID, ID] — без архивации удалить неактуальные оригиналы
/logs warning — десять записей указанного уровня"""

LIST_FIELDS = {'boards', 'thread_include', 'tags', 'artists'}
FIELD_PROMPTS = {
    'id': 'Пришлите ID источника, например art-feed. Допустимы латиница, цифры, дефис и подчёркивание.',
    'boards': 'Укажите доски через запятую, например b,biz.',
    'thread_include': 'Пришлите список слов, например ["crypto", "bitcoin"]. Чтобы очистить, пришлите [].',
    'tags': 'Укажите теги через запятую, например tag_a, tag_b. Чтобы очистить список, пришлите [].',
    'artists': 'Укажите артистов через запятую, например artist_a, artist_b. Чтобы очистить список, пришлите [].',
    'start_date': 'Пришлите дату в формате ГГГГ-ММ-ДД, например 2025-01-01. Чтобы очистить дату, пришлите «-».',
    'user_id': 'Пришлите числовой ID аккаунта Rule34.',
    'api_key_env': 'Пришлите имя переменной окружения, например RULE34_API_KEY. Сам ключ задаётся на сервере.',
}
SOURCE_DEFAULTS = {**POLICY_DEFAULTS, 'boards': [], 'thread_include': [], 'tags': [], 'artists': [],
                   'api_key_env': 'RULE34_API_KEY'}


@dataclass
class SourceDraft:
    revision: str
    entry: dict
    previous_id: str | None


def _field_line(options, field):
    value = options.get(field, SOURCE_DEFAULTS.get(field))
    return f'{field} = {value if value is not None else "не задано"}'


class TelegramError(Exception):
    def __init__(self, code, retry_after=0):
        super().__init__(f'Telegram request failed ({code})')
        self.code = code
        self.retry_after = retry_after


def read_logs(directory, level, token=''):
    records = []
    # Read a fixed set of bounded rotating files. Keep multiline tracebacks out of chat.
    for role in ('collector', 'web', 'telegram'):
        role_records = deque(maxlen=10)
        for suffix in ('.3', '.2', '.1', ''):
            path = directory / 'logs' / (role + '.log' + suffix)
            try:
                with path.open(encoding='utf-8', errors='replace') as source:
                    for line in source:
                        match = LOG_PATTERN.match(line)
                        if match and match[1] == level:
                            safe = line.rstrip()
                            if token:
                                safe = safe.replace(token, '[скрыто]')
                            safe = REDACTIONS.sub('[скрыто]', safe)
                            role_records.append((line[:23], f'[{role}] {safe[:335]}'))
            except FileNotFoundError:
                pass
        records.extend(role_records)
    return [line for _, line in sorted(records)[-10:]]


def _review_text(review):
    return ', '.join(f"{label} {review[key]['count']} ({review[key]['percent']:g}%)"
                     for key, label in (('relevant', 'актуальные'), ('irrelevant', 'неактуальные'),
                                        ('unreviewed', 'неотмеченные')))


def _usage_text(used, limit, percent):
    def mib(size):
        return f'{size / 1024**2:.2f}'.rstrip('0').rstrip('.').replace('.', ',')

    if limit is None:
        return f'{mib(used)} МиБ, без указанного лимита'
    fraction = f' ({percent:g}%)' if percent is not None else ''
    return f'{mib(used)} / {mib(limit)} МиБ{fraction}'


def _status_pages(state, status):
    queue = status['queue']
    review = status['review']
    page = (f'{state}\nОжидают {queue["waiting"]}, скачиваются {queue["downloading"] + queue["staged"]}, '
            f'сохранены {queue["done"]}, ошибки {queue["failed"] + queue["unavailable"]}.\n'
            f'Разметка сохранённых медиа · {_review_text(review)}')
    for row in status['retention']:
        name = 'Ручные треды' if row['source_id'] == MANUAL_SOURCE_ID else row['source_id'] or 'Без источника'
        originals = _usage_text(row['original_bytes'], row['originals_limit'], row['original_percent'])
        archives = _usage_text(row['archive_bytes'], row['archive_limit'], row['archive_percent'])
        detail = (f'{name}\nОригиналы · {originals} · медиа {row["original_count"]}\n'
                  f'Архивы · {archives} · медиа {row["archive_count"]}\n'
                  f'Разметка · {_review_text(row["review"])}')
        if len(page) + len(detail) + 2 > 3900:
            yield page
            page = detail
        else:
            page += '\n\n' + detail
    yield page


class TelegramBot:
    def __init__(self, session, db, config_path, directory, settings, *, current=lambda: True):
        self.session = session
        self.db = db
        self.settings = settings
        self.directory = directory
        self.current = current
        self.config = BotConfig(config_path, db, current=current)
        self.buttons = {}
        self.prompt = None
        self.draft = None
        self.export_task = None

    async def api(self, method, payload):
        params = {'data': payload, 'timeout': aiohttp.ClientTimeout(total=180, sock_connect=10)} \
            if isinstance(payload, aiohttp.FormData) else {'json': payload}
        try:
            async with self.session.post(
                f'https://api.telegram.org/bot{self.settings.token}/{method}', allow_redirects=False, **params,
            ) as response:
                result = await response.json(content_type=None)
                if response.status != 200 or not result.get('ok'):
                    retry = result.get('parameters', {}).get('retry_after', 0)
                    raise TelegramError(response.status, retry if type(retry) is int else 0)
                return result['result']
        except (aiohttp.ClientError, TimeoutError, KeyError, ValueError, AttributeError) as error:
            raise TelegramError(type(error).__name__) from None

    async def tell(self, message, actions=()):
        payload = {'chat_id': self.settings.owner_user_id, 'text': message[:3900],
                   'link_preview_options': {'is_disabled': True}}
        if actions:
            rows = []
            for title, *command in list(actions)[:48]:
                key = secrets.token_hex(6)
                self.buttons[key] = command
                rows.append([{'text': title[:55], 'callback_data': key}])
            while len(self.buttons) > 256:
                self.buttons.pop(next(iter(self.buttons)))
            payload['reply_markup'] = {'inline_keyboard': rows}
        await self.api('sendMessage', payload)

    def authorized(self, sender, chat):
        return chat.get('type') == 'private' and chat.get('id') == sender.get('id') == self.settings.owner_user_id

    async def run(self):
        with self.db._transaction():
            settle_interrupted(self.db._db, 'telegram')
        purge_worker = asyncio.create_task(self._offline_purge_loop())
        try:
            await self._poll()
        finally:
            purge_worker.cancel()
            tasks = [purge_worker]
            if self.export_task and not self.export_task.done():
                self.export_task.cancel()
                tasks.append(self.export_task)
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _offline_purge_loop(self):
        while self.current():
            if self.db._db.execute("""
                SELECT 1 FROM original_purge_items WHERE state IN ('queued', 'deleting') AND next_at <= ? LIMIT 1
            """, (now_ms(),)).fetchone():
                try:
                    with run_lock(service_lock(self.directory, 'collector')):
                        storage = LocalStorage(self.directory / 'media', current=self.current)
                        process(self.db, storage)
                except RuntimeError:
                    pass
                except (OSError, sqlite3.Error):
                    log.warning('telegram_purge_recovery_deferred')
            await asyncio.sleep(2)

    async def _poll(self):
        offset = int(self.db.control('telegram_offset') or 0)
        while self.current():
            try:
                updates = await self.api('getUpdates', {
                    'offset': offset, 'timeout': 25, 'allowed_updates': ['message', 'callback_query'],
                })
                for update in updates:
                    if not self.current():
                        return
                    try:
                        await self.dispatch(update)
                    except ValueError as error:
                        await self.tell(str(error))
                    except OSError:
                        log.warning('telegram_local_operation_failed')
                        await self.tell('Не удалось выполнить операцию с файлами сервера.')
                    offset = update['update_id'] + 1
                    self.db.set_control('telegram_offset', str(offset))
            except TelegramError as error:
                log.warning('telegram_transport error=%s', error)
                await asyncio.sleep(max(3, error.retry_after))

    async def dispatch(self, update):
        callback = update.get('callback_query')
        if callback:
            if self.authorized(callback.get('from', {}), callback.get('message', {}).get('chat', {})):
                await self.api('answerCallbackQuery', {'callback_query_id': callback['id']})
                command = self.buttons.pop(callback.get('data'), None)
                if command is None:
                    await self.tell('Кнопка устарела. Откройте меню снова.')
                else:
                    await self.callback(*command)
            return
        message = update.get('message', {})
        if not self.authorized(message.get('from', {}), message.get('chat', {})):
            return
        text = message.get('text', '').strip()
        if text:
            await self.message(text, message.get('entities', []))

    async def message(self, text, entities):
        command, _, argument = text.partition(' ')
        command = command.split('@', 1)[0].lower()
        argument = argument.strip()
        if not command.startswith('/'):
            if self.prompt:
                await self.accept_field(text)
                return
            links = [item['url'] for item in entities if item.get('type') == 'text_link' and 'url' in item]
            links.extend(match.rstrip('.,);>') for match in re.findall(r'https?://\S+', text))
            keys = list(dict.fromkeys(key for url in links if (key := parse_thread_url(url)) is not None))
            if not keys:
                await self.tell('Пришлите ссылку на тред 4chan или 2ch либо откройте /help.')
            else:
                for key in keys[:10]:
                    await self.watch(key)
            return

        self.prompt = None
        self.draft = None
        if command in {'/start', '/help'}:
            await self.tell(HELP)
        elif command == '/cancel':
            await self.tell('Ввод отменён.')
        elif command in {'/pause', '/resume'}:
            paused = command == '/pause'
            self.db.set_control('paused', '1' if paused else '0')
            await self.tell('Обе очереди поставлены на паузу.' if paused else 'Опрос обеих очередей разрешён.')
        elif command == '/status':
            status = self.db.status(now_ms(), policies=configured_policies(self.config.path))
            try:
                with run_lock(service_lock(self.directory, 'collector')):
                    state = 'Сборщик остановлен'
            except RuntimeError:
                state = 'Сборщик запущен'
            state += ' · Пауза включена' if self.db.paused() else ' · Опрос разрешён'
            for page in _status_pages(state, status):
                await self.tell(page)
        elif command in {'/export_relevant', '/purge_irrelevant'}:
            sources = source_selection(argument, self.db._db, configured_policies(self.config.path))
            if command == '/export_relevant':
                await self.export_relevant(sources)
            else:
                await self.propose_purge(sources)
        elif command == '/threads':
            rows = self.db.manual.list()
            names = {'active': 'Отслеживается', 'gone': 'Недоступен', 'removing': 'Очищается', 'removed': 'Снят'}
            controls = {'paused': 'На паузе', 'canceling': 'Очищается', 'purging': 'Очищается',
                        'expired_pending': 'Недоступен', 'expired': 'Недоступен', 'canceled': 'Отменён'}
            status = '\n'.join(f'{controls.get(row["thread_state"], names[row["state"]])} · '
                               f'{canonical_url(thread_key(row))}' for row in rows)
            buttons = [('Снять ' + '/'.join(map(str, thread_key(row))), 'unwatch', thread_key(row)) for row in rows
                       if row['state'] in {'active', 'gone'}]
            await self.tell(status or 'Ручная очередь пуста.', buttons)
        elif command == '/logs':
            level = argument.upper() or 'ERROR'
            if level not in {'DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'}:
                raise ValueError('Пример команды — /logs warning.')
            lines = await asyncio.to_thread(read_logs, self.directory, level, self.settings.token)
            await self.tell('\n'.join(lines) if lines else f'Записей уровня {level} пока нет.')
        elif command == '/sources':
            data, _ = self.config.read()
            await self.tell('Выберите источник или добавьте новый.',
                            [('Добавить источник', 'type_menu')]
                            + [(source['id'], 'settings', source['id']) for source in data['sources']]
                            + [('Ручная очередь', 'settings', MANUAL_SOURCE_ID)])
        elif command == '/manual':
            await self.show_settings(MANUAL_SOURCE_ID)
        elif command == '/source':
            await self.show_settings(argument)
        elif command == '/add':
            await self.add_source(argument)
        elif command == '/set':
            parts = argument.split(maxsplit=2)
            if len(parts) >= 2 and parts[1] == 'type':
                await self.show_source_types(previous_id=parts[0])
                return
            if len(parts) != 3:
                raise ValueError('Пример — /set @manual poll_interval 5m.')
            data, revision = self.config.read()
            target, field, value = parts
            operation = 'manual' if target == MANUAL_SOURCE_ID else 'edit'
            fields = POLICY_FIELDS
            if operation == 'edit':
                entry = next((item for item in data['sources'] if item['id'] == target), None)
                if entry is None:
                    raise ValueError('Источник не найден. Откройте /sources.')
                fields = source_fields(entry['type'])
            if field not in fields:
                raise ValueError('Этот параметр источника недоступен. Откройте /sources.')
            await self.propose(revision, operation, target, (field, self.parse_value(value, field)))
        elif command == '/remove':
            if argument == MANUAL_SOURCE_ID:
                raise ValueError('Ручная очередь — системный раздел. Можно менять её настройки и снимать отдельные треды.')
            _, revision = self.config.read()
            await self.propose(revision, 'remove', argument, None)
        else:
            await self.tell(HELP)

    async def watch(self, key, confirm=False):
        with self.db._transaction():
            state = self.db.manual.add(key, confirm=confirm)
        url = canonical_url(key)
        if state == 'confirm':
            await self.tell(f'Этот тред уже снимался с отслеживания или был недоступен.\n{url}',
                            [('Снова отслеживать', 'rewatch', key)])
        elif state == 'active':
            await self.tell(f'Тред уже отслеживается.\n{url}')
        elif state == 'busy':
            await self.tell(f'Очередь треда сейчас очищается. Пришлите его позже.\n{url}')
        else:
            log.info('telegram_watch namespace=%s board=%s thread=%s', *key)
            await self.tell(f'Тред добавлен в ручную очередь.\n{url}')

    @staticmethod
    def parse_value(text, field=None):
        if field == 'start_date':
            if text.casefold() in {'-', 'null'}:
                return None
            if text[:1] in {'"', "'"} and text.endswith(text[0]):
                text = text[1:-1]
            try:
                if re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', text):
                    return date.fromisoformat(text).isoformat()
            except ValueError:
                pass
            raise ValueError(FIELD_PROMPTS[field])
        if field in LIST_FIELDS and not text.startswith('['):
            return [item.strip() for item in text.split(',') if item.strip()]
        if field == 'api_key_env':
            if re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]{0,127}', text):
                return text
            raise ValueError(FIELD_PROMPTS[field])
        try:
            value = yaml.load(text, Loader=ConfigLoader)
        except (yaml.YAMLError, ValueError) as error:
            raise ValueError(FIELD_PROMPTS.get(field, 'Введите значение, например 5m или 1024.')) from error
        if not (type(value) in {int, str} or (isinstance(value, list) and all(isinstance(item, str) for item in value))):
            raise ValueError('Поддерживаются целые числа, строки и списки строк.')
        return value

    async def add_source(self, argument):
        parts = argument.split(maxsplit=2)
        if len(parts) == 3 and parts[1] in IMAGEBOARD_TYPES:
            target, source_type, boards = parts
            _, revision = self.config.read()
            await self.propose(revision, 'add', target,
                               {'id': target, 'type': source_type, 'boards': self.parse_value(boards, 'boards')})
        elif len(parts) == 2 and parts[1] in SOURCE_TYPES:
            await self.start_source(parts[1], parts[0])
        else:
            await self.show_source_types(source_id=parts[0] if parts else None)

    async def show_source_types(self, source_id=None, previous_id=None):
        self.prompt = self.draft = None
        revision = None
        label = 'Выберите тип источника.'
        if previous_id is not None:
            data, revision = self.config.read()
            previous = next((entry for entry in data['sources'] if entry['id'] == previous_id), None)
            if previous is None:
                raise ValueError('Источник не найден. Откройте /sources.')
            label = f'{previous_id} · текущий тип {previous["type"]}\nВыберите тип источника.'
        await self.tell(label, [(source_type, 'source_type', source_type, source_id, previous_id, revision)
                               for source_type in SOURCE_TYPES])

    async def start_source(self, source_type, source_id=None, previous_id=None, revision=None):
        data, current_revision = self.config.read()
        if revision is not None and revision != current_revision:
            raise ValueError('Конфиг изменился. Откройте настройки снова.')
        entry = {'type': source_type}
        if previous_id is not None:
            previous = next(item for item in data['sources'] if item['id'] == previous_id)
            if previous['type'] == source_type:
                await self.show_settings(previous_id)
                return
            entry.update({field: previous[field] for field in ('start_date', *POLICY_FIELDS) if field in previous})
        self.prompt = None
        self.draft = SourceDraft(current_revision, entry, previous_id)
        if source_id is not None:
            await self.set_draft_id(source_id)
        else:
            self.prompt = ('draft', self.draft, 'id')
            message = FIELD_PROMPTS['id']
            if previous_id is not None:
                message = f'Для смены типа с {previous["type"]} на {source_type} нужен новый ID.\n{message}'
            await self.tell(message, [('Отмена', 'cancel_draft', self.draft)])

    async def set_draft_id(self, value):
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', value):
            raise ValueError('ID должен содержать 1–64 латинские буквы, цифры, дефисы или подчёркивания.')
        data, revision = self.config.read()
        if self.draft.revision != revision:
            raise ValueError('Конфиг изменился. Откройте настройки снова.')
        if any(entry['id'] == value for entry in data['sources']):
            raise ValueError('Такой ID уже используется. Пришлите новый ID.')
        self.draft.entry['id'] = value
        self.prompt = None
        await self.show_draft()

    async def show_draft(self, error=None):
        draft = self.draft
        entry = draft.entry
        fields = source_fields(entry['type'])
        lines = [f'{entry["id"]} · {entry["type"]}']
        if draft.previous_id is not None:
            lines.append(f'Заменит {draft.previous_id} и очистит его очередь. Скачанные файлы сохранятся.')
        lines.extend(_field_line(entry, field) for field in fields)
        if error:
            lines[:0] = [str(error), '']
        actions = [('ID источника', 'draft_field', draft, 'id'),
                   *((field, 'draft_field', draft, field) for field in fields)]
        await self.tell('\n'.join(lines), [('Сохранить', 'save_draft', draft), *actions,
                                          ('Отмена', 'cancel_draft', draft)])

    async def accept_field(self, text):
        if self.prompt[0] == 'draft':
            _, draft, field = self.prompt
            if draft is not self.draft:
                self.prompt = None
                raise ValueError('Форма устарела. Откройте /sources.')
            if field == 'id':
                await self.set_draft_id(text)
                return
            draft.entry[field] = self.parse_value(text, field)
            self.prompt = None
            await self.show_draft()
        else:
            _, target, field, revision = self.prompt
            value = self.parse_value(text, field)
            self.prompt = None
            await self.propose(revision, 'manual' if target == MANUAL_SOURCE_ID else 'edit', target, (field, value))

    async def show_settings(self, target):
        self.prompt = self.draft = None
        data, revision = self.config.read()
        if target == MANUAL_SOURCE_ID:
            options = data.get('manual_threads', {})
            fields = POLICY_FIELDS
        else:
            entry = next((item for item in data['sources'] if item['id'] == target), None)
            if entry is None:
                raise ValueError('Источник уже отсутствует.')
            options = entry
            fields = source_fields(entry['type'])
        actions = [(name, 'field', target, name, revision) for name in fields]
        lines = [target, *(_field_line(options, field) for field in fields)]
        if target != MANUAL_SOURCE_ID:
            actions.insert(0, ('Тип источника', 'type_menu', target))
            actions.append(('Удалить источник', 'remove_menu', target, revision))
            lines[0] = f'{target} · {entry["type"]}'
        await self.tell('\n'.join(lines), actions)

    async def propose(self, revision, operation, target, value):
        info = f'{target} — удалить источник и очистить его очередь. Скачанное сохранится.' if operation == 'remove' else (
            f'Добавить {target} · {value["type"]} · {", ".join(value["boards"])}' if operation == 'add'
            else f'{target} · {value[0]} = {value[1] if value[1] is not None else "не задано"}'
        )
        await self.tell(info, [('Применить', 'save', revision, operation, target, value)])

    async def export_relevant(self, sources):
        if self.export_task and not self.export_task.done():
            await self.tell('Выгрузка уже идёт. Результат придёт в этот чат.')
            return
        ids = relevant_ids(self.db._db, sources)
        if not ids:
            await self.tell('Актуальных медиа в выбранных источниках нет.')
            return
        await self.tell(f'Готовлю выгрузку. Выбрано медиа: {len(ids)}.')
        self.export_task = asyncio.create_task(self._export_selected(ids))

    async def _export_selected(self, ids):
        try:
            await send_export(self, ids)
        except (OSError, RuntimeError, sqlite3.Error, TelegramError):
            log.warning('telegram_export_failed', exc_info=True)
            if self.current():
                try:
                    await self.tell('Выгрузка прервалась. Уже доставленные ZIP и их история сохранены.')
                except TelegramError:
                    pass

    async def send_export_document(self, path, filename, run_id, part):
        for attempt in range(3):
            try:
                with path.open('rb') as stream:
                    form = aiohttp.FormData()
                    form.add_field('chat_id', str(self.settings.owner_user_id))
                    form.add_field('document', stream, filename=filename, content_type='application/zip')
                    form.add_field('caption', f'Выгрузка {run_id} · ZIP {part}')
                    message = await self.api('sendDocument', form)
                if (type(message['message_id']) is not int or message['chat']['id'] != self.settings.owner_user_id
                        or not message['document']['file_id']):
                    return None
                return {'message_id': message['message_id'], 'chat_id': message['chat']['id'],
                        'file_id': message['document']['file_id']}
            except TelegramError as error:
                if error.code == 429 and attempt < 2:
                    await asyncio.sleep(max(1, error.retry_after))
                    continue
                log.warning('telegram_export_unconfirmed export=%s part=%s reason=%s', run_id, part, error.code)
                return None
            except (KeyError, TypeError):
                log.warning('telegram_export_bad_receipt export=%s part=%s', run_id, part)
                return None

    async def propose_purge(self, sources):
        items = candidates(self.db._db, sources)
        if not items:
            await self.tell('Неактуальных оригиналов для удаления нет.')
            return
        size = sum(row['size'] for row in items)
        selection = ', '.join(sources) if sources else 'все источники'
        await self.tell(
            f'Удалить без архивации {len(items)} оригиналов ({size / 1024**2:.2f} МиБ)?\n'
            f'Источники · {selection}\nСохранятся метаданные и история выгрузок.',
            [('Удалить оригиналы', 'confirm_media_purge', sources, items, now_ms() + 5 * 60_000)],
        )

    async def purge_result(self, batch):
        try:
            with run_lock(service_lock(self.directory, 'collector')):
                storage = LocalStorage(self.directory / 'media', current=self.current)
                while self.current():
                    before = counts(self.db._db, batch)[2]
                    process(self.db, storage, batch=batch)
                    remaining = counts(self.db._db, batch)[2]
                    if not remaining or remaining == before:
                        break
                    await asyncio.sleep(0)
        except RuntimeError:
            # The running collector owns storage changes and processes the same queue.
            pass
        removed, skipped, pending, size = counts(self.db._db, batch)
        await self.tell(f'Удалено оригиналов: {removed} ({size / 1024**2:.2f} МиБ). '
                        f'Пропущено: {skipped}. В очереди: {pending}.',
                        [('Проверить результат', 'media_purge_status', batch)] if pending else [])

    async def callback(self, action, *arguments):
        if action == 'rewatch':
            await self.watch(arguments[0], confirm=True)
        elif action == 'unwatch':
            key = arguments[0]
            await self.tell('Снять тред и очистить его ручную очередь?',
                            [('Снять с отслеживания', 'confirm_unwatch', key)])
        elif action == 'confirm_unwatch':
            with self.db._transaction():
                removed = self.db.manual.remove(arguments[0])
            if removed:
                await self.cleanup_offline()
            await self.tell('Тред снят с опроса. Задания удаляются из ручной очереди.' if removed else 'Тред уже снят.')
        elif action == 'settings':
            await self.show_settings(arguments[0])
        elif action == 'type_menu':
            await self.show_source_types(previous_id=arguments[0] if arguments else None)
        elif action == 'source_type':
            await self.start_source(*arguments)
        elif action == 'field':
            self.draft = None
            self.prompt = ('edit', *arguments)
            await self.tell(FIELD_PROMPTS.get(arguments[1], 'Пришлите новое значение для ' + arguments[1] + '.'))
        elif action in {'draft_field', 'save_draft', 'cancel_draft'}:
            await self.draft_action(action, *arguments)
        elif action == 'remove_menu':
            target, revision = arguments
            await self.propose(revision, 'remove', target, None)
        elif action == 'confirm_media_purge':
            sources, items, expires = arguments
            if now_ms() > expires:
                await self.tell('Подтверждение истекло. Выполните команду заново.')
                return
            batch, accepted = schedule(self.db, sources, items)
            if accepted:
                await self.purge_result(batch)
            else:
                await self.tell('Эти файлы уже удалены или обрабатываются.')
        elif action == 'media_purge_status':
            await self.purge_result(arguments[0])
        elif action == 'save':
            revision, operation, target, value = arguments
            digest = self.config.save(revision, operation, target, value)
            await self.config_saved(digest, operation, target)

    async def draft_action(self, action, draft, field=None):
        if draft is not self.draft:
            raise ValueError('Форма устарела. Откройте /sources.')
        if action == 'cancel_draft':
            self.prompt = self.draft = None
            await self.tell('Ввод отменён.')
        elif action == 'draft_field':
            self.prompt = ('draft', draft, field)
            await self.tell(FIELD_PROMPTS.get(field, 'Пришлите новое значение для ' + field + '.'),
                            [('Отмена', 'cancel_draft', draft)])
        else:
            operation = 'replace' if draft.previous_id is not None else 'add'
            target = draft.previous_id or draft.entry['id']
            try:
                digest = self.config.save(draft.revision, operation, target, draft.entry)
            except ValueError as error:
                await self.show_draft(error=error)
                return
            self.prompt = self.draft = None
            await self.config_saved(digest, operation, target)

    async def config_saved(self, digest, operation, target):
        if operation in {'remove', 'replace'}:
            self.db.schedule_source_removal(target)
            await self.cleanup_offline()
        log.info('telegram_config_saved operation=%s source=%s', operation, target)
        for _ in range(8):
            if self.db.control('applied_config') == digest:
                await self.tell('Настройки сохранены и применены.')
                return
            await asyncio.sleep(0.25)
        await self.tell('Настройки сохранены. Сборщик применит их при следующей проверке или запуске.')

    async def cleanup_offline(self):
        try:
            with run_lock(service_lock(self.directory, 'collector')):
                config = read_config(self.config.path, None)
                storage = LocalStorage(self.directory / 'media', current=self.current)
                await CollectorService(self.db, storage, config)._clean_removed(set())
        except RuntimeError:
            # A live collector owns disk changes and will apply the same durable request.
            pass
