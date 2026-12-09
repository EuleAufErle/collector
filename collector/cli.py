import argparse
import asyncio
import json
import logging
import signal
import sqlite3
from contextlib import ExitStack, closing
from hashlib import sha256
from importlib.resources import files
from pathlib import Path
from time import monotonic

import aiohttp
import yaml

from .config import parse_config, read_config
from .db import CollectorDB
from .http import HttpClient
from .instance import DATABASE, Instance, config_path, data_path, ensure_generation
from .launcher import run_services, stop_services
from .run_lock import run_lock
from .runtime import LAUNCHER_ROLE, LOG_FORMAT, SERVICE_ROLES, request_stop, service_lock, service_log, stop_channel
from .service import CollectorService
from .source import now_ms
from .storage import LocalStorage


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='collector', description='Manage the Collector instance in the current directory.',
        epilog='Use collector init [DIRECTORY] to prepare an instance, then run commands from that directory.',
    )
    commands = parser.add_subparsers(dest='command', required=True)
    initialize = commands.add_parser('init', help='Initialize a project directory')
    initialize.add_argument('directory', type=Path, nargs='?', default=Path('.'), help='project directory (default: current)')
    run = commands.add_parser('run', help='Run the collector and configured optional services')
    _config_argument(run)
    run.add_argument('--no-telegram', action='store_true', help='do not start the Telegram bot')
    run.add_argument('--no-web', action='store_true', help='do not start the web interface')
    commands.add_parser('status', help='Show collection and download status')
    commands.add_parser('retry', help='Requeue a failed or unavailable job').add_argument('job_id', type=int)
    commands.add_parser('stop', help='Stop all running services in the current directory')
    telegram = commands.add_parser('telegram', help='Run the private Telegram bot')
    telegram_commands = telegram.add_subparsers(dest='telegram_command', required=True)
    _config_argument(telegram_commands.add_parser('run'))
    telegram_commands.add_parser('stop', help='Stop the Telegram bot in the current directory')
    web = commands.add_parser('web', help='Configure or serve the private web archive')
    web_commands = web.add_subparsers(dest='web_command', required=True)
    for name in ('check', 'serve'):
        command = web_commands.add_parser(name)
        _config_argument(command)
        if name == 'serve':
            command.add_argument('--port', type=int, help='override web.port (default: 8080)')
    credentials = web_commands.add_parser('hash-key', help='Print only the hash for web.auth.key_hash')
    credentials.add_argument('--stdin', action='store_true', help='Read one key from protected standard input')
    web_commands.add_parser('stop', help='Stop the web server in the current directory')
    return parser


def _config_argument(parser):
    parser.add_argument('--config', type=Path, help='settings file (default: collector.yaml in the current directory)')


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


async def _run(config_path: Path, instance: Instance) -> None:
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=15)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        http = HttpClient(session)
        content = config_path.read_bytes()
        revision = observed = sha256(content).hexdigest()
        config = parse_config(content.decode('utf-8-sig'), http)
        directory = instance.directory
        instance.check()
        with (run_lock(service_lock(directory, 'collector')),
              service_log(directory, 'collector', config.log_level, current=instance.current),
              closing(CollectorDB(instance.database, existing=True)) as db,
              ExitStack() as lifecycle):
            instance.check()
            db.migrate()
            stop_requested = lifecycle.enter_context(stop_channel(directory, 'collector', current=instance.current))
            log = logging.getLogger(__name__)
            log.info('collector_instance root=%s config=%s', directory.parent, config_path)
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
                                           min_free_bytes=config.min_free_bytes, current=instance.current)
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


async def _run_telegram(config_path, instance):
    from .telegram import TelegramBot

    config = read_config(config_path, None)
    if config.telegram is None:
        raise ValueError('configure telegram.token and telegram.owner_user_id')
    directory = instance.directory
    instance.check()
    with (run_lock(service_lock(directory, 'telegram')),
          service_log(directory, 'telegram', config.log_level, current=instance.current),
          stop_channel(directory, 'telegram', current=instance.current) as stop_requested,
          closing(CollectorDB(instance.database, existing=True)) as db):
        instance.check()
        db.migrate()
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=45, sock_connect=10)) as session:
            bot = TelegramBot(session, db, config_path, directory, config.telegram, current=instance.current)
            await _serve(bot, stop_requested)


async def _initialize(root: Path) -> None:
    root = root.resolve()
    directory = data_path(root)
    target = root / 'collector.yaml'
    if target.exists() and not target.is_file():
        raise ValueError(f'Expected a configuration file: {target}')
    if (root / DATABASE).is_file() and not (directory / DATABASE).is_file():
        raise ValueError(f'Legacy database at {root / DATABASE}. Move its archive files into {directory} first.')
    template = files('collector').joinpath('templates', 'instance.yaml').read_bytes()
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with ExitStack() as locks:
        for role in (LAUNCHER_ROLE, *SERVICE_ROLES):
            locks.enter_context(run_lock(service_lock(directory, role)))
        fresh = not (directory / DATABASE).is_file()
        with closing(CollectorDB(directory / DATABASE)) as db:
            db.migrate()
        await LocalStorage(directory / 'media').init()
        ensure_generation(directory, fresh=fresh)
        try:
            with target.open('xb') as output:
                output.write(template)
        except FileExistsError:
            if not target.is_file():
                raise
    print(f'Initialized {root}')


async def _local_command(args: argparse.Namespace, instance: Instance) -> None:
    with closing(CollectorDB(instance.database, readonly=args.command == 'status', existing=True)) as db:
        instance.check()
        if args.command == 'status':
            storage = LocalStorage(instance.directory / 'media', current=instance.current)
            status = db.status(now_ms())
            status['freeBytes'] = await storage.free_bytes()
            print(json.dumps(status, ensure_ascii=False, indent=2))
        else:
            if not 0 < args.job_id < 2**63:
                raise ValueError('retry requires a positive integer JOB_ID')
            if not db.retry(args.job_id, now_ms()):
                raise ValueError(f'job {args.job_id} cannot be retried. Check its state and whether its source is active.')
            print(f'Queued job {args.job_id}')


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    logging.basicConfig(format=LOG_FORMAT, level=logging.INFO)
    try:
        if args.command == 'init':
            asyncio.run(_initialize(args.directory))
            return 0
        root = Path.cwd()
        if args.command == 'web' and args.web_command == 'hash-key':
            _web(args)
            return 0
        settings = config_path(root, args.config) if hasattr(args, 'config') else None
        instance = Instance.open(root)
        if args.command == 'run':
            if args.no_telegram and args.no_web:
                asyncio.run(_run(settings, instance))
            else:
                return run_services(settings, instance, web=not args.no_web, telegram=not args.no_telegram)
        elif args.command == 'telegram':
            if args.telegram_command == 'run':
                asyncio.run(_run_telegram(settings, instance))
            else:
                stopped = request_stop(instance.directory, 'telegram', current=instance.current)
                print(f'telegram: {"stopped" if stopped else "already stopped"}')
        elif args.command == 'stop':
            stop_services(instance)
        elif args.command == 'web' and args.web_command == 'stop':
            stopped = request_stop(instance.directory, 'web', current=instance.current)
            print(f'web: {"stopped" if stopped else "already stopped"}')
        elif args.command == 'web':
            _web(args, settings, instance)
        else:
            asyncio.run(_local_command(args, instance))
    except (OSError, RuntimeError, ValueError, sqlite3.Error, yaml.YAMLError) as error:
        logging.error('collector: %s', error)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


def _web(args, settings=None, instance=None):
    try:
        from .web.command import run_web_command
    except ModuleNotFoundError as error:
        if error.name in {'argon2', 'PIL', 'starlette', 'uvicorn'}:
            raise RuntimeError('install the web dependencies with pip install ".[web]"') from error
        raise
    run_web_command(args, settings, instance)
