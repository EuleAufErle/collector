import argparse
import asyncio
import json
import logging
import signal
import sqlite3
from contextlib import closing, nullcontext
from pathlib import Path

import aiohttp
import yaml

from .config import read_config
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


async def _serve(service: CollectorService, stop_requested=lambda: False) -> None:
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
        pass
    finally:
        if not worker.done():
            worker.cancel()
            try:
                await worker
            except asyncio.CancelledError:
                pass
        signal.signal(signal.SIGTERM, previous)


async def _run(config_path: Path, override: Path | None) -> None:
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=15)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        config = read_config(config_path, HttpClient(session))
        directory = override
        if directory is None and config.data_dir is not None:
            directory = config_path.resolve().parent / config.data_dir
        if directory is None:
            raise ValueError('specify --data-dir DIRECTORY or set data_dir in the config')
        directory = directory.resolve()
        db_path = directory / 'collector.sqlite'
        _check_database(db_path)
        with (run_lock(service_lock(directory, 'collector')), service_log(directory, 'collector', config.log_level),
              stop_channel(directory, 'collector') as stop_requested, closing(CollectorDB(db_path)) as db):
            db.migrate()
            storage = LocalStorage(directory / 'media', max_file_bytes=config.max_file_bytes,
                                   min_free_bytes=config.min_free_bytes)
            await storage.init()
            print(f'Collecting {len(config.scopes)} scope(s) into {directory}', flush=True)
            log = logging.getLogger(__name__)
            log.info('collector_started scopes=%s sources=%s', len(config.scopes), len(config.sources))
            try:
                await _serve(CollectorService(db, storage, config), stop_requested)
            except Exception:
                log.exception('collector_failed')
                raise
            finally:
                log.info('collector_stopped')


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
