import getpass
import logging
import os
import socket
import sys
import warnings
from contextlib import closing

from .app import create_app, read_web_settings
from .auth import hash_key
from ..db import CollectorDB
from ..exporting import settle_interrupted
from ..run_lock import run_lock
from ..runtime import service_lock, service_log, stop_channel


def _read_key(from_stdin: bool) -> str:
    if from_stdin:
        data = sys.stdin.buffer.read(1025)
        if len(data) >= 1025:
            raise ValueError('key input is too long')
        try:
            key = data.decode('utf-8').removesuffix('\n').removesuffix('\r')
        except UnicodeDecodeError as error:
            raise ValueError('key input must be UTF-8') from error
        if '\n' in key or '\r' in key:
            raise ValueError('provide a single key on standard input')
        return key

    with warnings.catch_warnings():
        warnings.simplefilter('error', getpass.GetPassWarning)
        try:
            key = getpass.getpass('Secret key: ')
            confirmation = getpass.getpass('Confirm key: ')
        except getpass.GetPassWarning as error:
            raise ValueError('use an interactive terminal or --stdin with protected input') from error
        except EOFError as error:
            raise ValueError('no key was entered') from error
    if key != confirmation:
        raise ValueError('keys do not match')
    return key


def run_web_command(args, config_path=None, instance=None):
    if args.web_command == 'hash-key':
        print(hash_key(_read_key(args.stdin)))
        return

    instance.check()
    settings = read_web_settings(config_path, instance.directory)
    if settings.ffmpeg_path is None:
        logging.getLogger(__name__).warning('video_previews_disabled install the web extras or configure web.ffmpeg_path')
    if args.web_command == 'check':
        create_app(settings, initialize_sessions=False, instance=instance)
        print(f'Web configuration OK: {settings.data_dir}')
        return

    port = args.port if args.port is not None else settings.port
    if not 1 <= port <= 65535:
        raise ValueError('--port must be in 1..65535')
    import uvicorn

    directory = settings.data_dir
    with (run_lock(service_lock(directory, 'web')), socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener,
          service_log(directory, 'web', settings.log_level, current=instance.current),
          stop_channel(directory, 'web', current=instance.current) as stop_requested):
        if os.name == 'nt':
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind(('127.0.0.1', port))
        except OSError as error:
            raise RuntimeError(
                f'Cannot listen on 127.0.0.1:{port} for {directory.parent}. '
                'Choose a free port using --port or web.port.'
            ) from error
        instance.check()
        app = create_app(settings, instance=instance)
        with closing(CollectorDB(instance.database, existing=True)) as db, db._transaction():
            settle_interrupted(db._db, 'web')

        class LocalServer(uvicorn.Server):
            async def on_tick(self, counter):
                return stop_requested() or await super().on_tick(counter)

        server = LocalServer(uvicorn.Config(
            app, host='127.0.0.1', port=port, workers=1, proxy_headers=True,
            forwarded_allow_ips='127.0.0.1', access_log=False, server_header=False, log_config=None,
        ))
        log = logging.getLogger(__name__)
        log.info('web_starting instance=%s host=127.0.0.1 port=%s', directory.parent, port)
        try:
            server.run(sockets=[listener])
            if not server.started:
                raise RuntimeError('web server failed to start')
        finally:
            log.info('web_stopped')
