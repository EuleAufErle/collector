import argparse
import asyncio
import json
import logging
import signal
import sqlite3
from contextlib import closing, nullcontext
from hashlib import sha256
from pathlib import Path
from time import monotonic

import aiohttp
import yaml

from .config import parse_config, read_config
from .db import CollectorDB
from .http import HttpClient
from .run_lock import run_lock
from .runtime import LOG_FORMAT, request_stop, service_lock, service_log, stop_channel
from .service import CollectorService
from .source import now_ms
from .storage import LocalStorage


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='collector', description='Collect media into a local archive.')
    commands = parser.add_subparsers(dest='command', required=True)
    for name, help_text in (
        ('init', 'Initialize a data directory'), ('run', 'Run the collector'),
        ('status', 'Show collection and download status'), ('retry', 'Requeue a failed or unavailable job'),
    ):
        command = commands.add_parser(name, help=help_text)
        command.add_argument('--data-dir', type=Path, required=name != 'run')
        if name == 'run':
            command.add_argument('--config', type=Path, required=True)
        elif name == 'retry':
            command.add_argument('job_id', type=int)
    commands.add_parser('stop', help='Stop the collector for a data directory').add_argument(
        '--data-dir', type=Path, required=True,
    )
    telegram = commands.add_parser('telegram', help='Run the private Telegram bot')
    telegram_commands = telegram.add_subparsers(dest='telegram_command', required=True)
    telegram_run = telegram_commands.add_parser('run')
    telegram_run.add_argument('--config', type=Path, required=True)
    telegram_run.add_argument('--data-dir', type=Path)
    telegram_commands.add_parser('stop').add_argument('--data-dir', type=Path, required=True)
    web = commands.add_parser('web', help='Configure or serve the private web archive')
    web_commands = web.add_subparsers(dest='web_command', required=True)
    for name in ('check', 'serve'):
        command = web_commands.add_parser(name)
        command.add_argument('--config', type=Path, required=True)
        command.add_argument('--data-dir', type=Path)
        if name == 'serve':
            command.add_argument('--port', type=int, default=8080)
    credentials = web_commands.add_parser('hash-key', help='Print only the hash for web.auth.key_hash')
    credentials.add_argument('--stdin', action='store_true', help='Read one key from protected standard input')
    web_commands.add_parser('stop', help='Stop the web server for a data directory').add_argument(
        '--data-dir', type=Path, required=True,
    )
    return parser


def _check_database(path: Path) -> None:
    if not path.is_file():
        raise RuntimeError(f'database does not exist at {path}. Run collector init first.')


async def _serve(service, stop_requested=lambda: False) -> None:
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    previous = signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(task.cancel))
    worker = asyncio.create_task(service.run())
    try:
        while not worker.done() and not stop_requested():
            await asyncio.wait({worker}, timeout=0.25)
        if not worker.done():
            worker.cancel()
        await worker
    except asyncio.CancelledError:
        return not task.cancelling()
    finally:
        if not worker.done():
            worker.cancel()
            try:
                await worker
            except asyncio.CancelledError:
                pass
        signal.signal(signal.SIGTERM, previous)
    return True


def _directory(config_path, config, override):
    directory = override or (config_path.resolve().parent / config.data_dir if config.data_dir else None)
    if directory is None:
        raise ValueError('specify --data-dir DIRECTORY or set data_dir in the config')
    return directory.resolve()


async def _run(config_path: Path, override: Path | None) -> None:
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=15)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        http = HttpClient(session)
        content = config_path.read_bytes()
        revision = observed = sha256(content).hexdigest()
        config = parse_config(content.decode('utf-8-sig'), http)
        directory = _directory(config_path, config, override)
        db_path = directory / 'collector.sqlite'
        _check_database(db_path)
        with (run_lock(service_lock(directory, 'collector')), service_log(directory, 'collector', config.log_level),
              stop_channel(directory, 'collector') as stop_requested, closing(CollectorDB(db_path)) as db):
            db.migrate()
            log = logging.getLogger(__name__)
            next_check = 0.0
            updated = None
            unreadable = False

            def reload_requested():
                nonlocal next_check, observed, updated, unreadable
                if stop_requested():
                    return True
                clock = monotonic()
                if clock < next_check:
                    return False
                next_check = clock + 1
                try:
                    changed = config_path.read_bytes()
                except OSError:
                    if not unreadable:
                        log.warning('config_reload_unavailable')
                    unreadable = True
                    return False
                unreadable = False
                digest = sha256(changed).hexdigest()
                if digest == observed:
                    return False
                observed = digest
                try:
                    candidate = parse_config(changed.decode('utf-8-sig'), http)
                    if _directory(config_path, candidate, override) != directory:
                        raise ValueError('data directory changed')
                    db.validate_scopes(candidate.scopes)
                except (UnicodeError, ValueError, yaml.YAMLError, sqlite3.Error):
                    log.warning('config_reload_rejected')
                    return False
                updated = (candidate, digest)
                return True

            try:
                while True:
                    logging.getLogger().setLevel(config.log_level)
                    storage = LocalStorage(directory / 'media', max_file_bytes=config.max_file_bytes,
                                           min_free_bytes=config.min_free_bytes)
                    await storage.init()
                    log.info('collector_started scopes=%s sources=%s', len(config.scopes), len(config.sources))
                    completed = await _serve(CollectorService(db, storage, config, revision=revision), reload_requested)
                    if not completed or updated is None or stop_requested():
                        break
                    config, revision = updated
                    updated = None
                    log.info('config_reload_starting')
            except Exception:
                log.exception('collector_failed')
                raise
            finally:
                log.info('collector_stopped')


async def _run_telegram(config_path, override):
    from .telegram import TelegramBot

    config = read_config(config_path, None)
    if config.telegram is None:
        raise ValueError('configure telegram.token and telegram.owner_user_id')
    directory = _directory(config_path, config, override)
    path = directory / 'collector.sqlite'
    _check_database(path)
    with (run_lock(service_lock(directory, 'telegram')), service_log(directory, 'telegram', config.log_level),
          stop_channel(directory, 'telegram') as stop_requested, closing(CollectorDB(path)) as db):
        db.migrate()
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=45, sock_connect=10)) as session:
            await _serve(TelegramBot(session, db, config_path.resolve(), directory, config.telegram), stop_requested)


async def _local_command(args: argparse.Namespace) -> None:
    directory = args.data_dir.resolve()
    db_path = directory / 'collector.sqlite'
    initializing = args.command == 'init'
    if initializing:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    else:
        _check_database(db_path)

    lock = run_lock(directory / '.run-lock.sqlite') if initializing else nullcontext()
    with lock, closing(CollectorDB(db_path, readonly=args.command == 'status')) as db:
        storage = LocalStorage(directory / 'media')
        if initializing:
            db.migrate()
            await storage.init()
            print(f'Initialized {directory}')
        elif args.command == 'status':
            status = db.status(now_ms())
            status['freeBytes'] = await storage.free_bytes()
            print(json.dumps(status, ensure_ascii=False, indent=2))
        else:
            if not 0 < args.job_id < 2**63:
                raise ValueError('retry requires a positive integer JOB_ID')
            if not db.retry(args.job_id, now_ms()):
                raise ValueError(f'job {args.job_id} is not failed or unavailable')
            print(f'Queued job {args.job_id}')


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    logging.basicConfig(format=LOG_FORMAT, level=logging.INFO)
    try:
        if args.command == 'run':
            asyncio.run(_run(args.config, args.data_dir))
        elif args.command == 'telegram':
            if args.telegram_command == 'run':
                asyncio.run(_run_telegram(args.config, args.data_dir))
            else:
                stopped = request_stop(args.data_dir.resolve(), 'telegram')
                print(f'telegram: {"stopped" if stopped else "already stopped"}')
        elif args.command == 'stop' or (args.command == 'web' and args.web_command == 'stop'):
            role = 'web' if args.command == 'web' else 'collector'
            stopped = request_stop(args.data_dir.resolve(), role)
            print(f'{role}: {"stopped" if stopped else "already stopped"}')
        elif args.command == 'web':
            try:
                from .web.command import run_web_command
            except ModuleNotFoundError as error:
                if error.name in {'argon2', 'PIL', 'starlette', 'uvicorn'}:
                    raise RuntimeError('install the web dependencies with pip install ".[web]"') from error
                raise
            run_web_command(args)
        else:
            asyncio.run(_local_command(args))
    except (OSError, RuntimeError, ValueError, sqlite3.Error, yaml.YAMLError) as error:
        logging.error('collector: %s', error)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0
