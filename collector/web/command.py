import getpass
import logging
import sys
import warnings

from .app import create_app, read_web_settings
from .auth import hash_key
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


def run_web_command(args):
    if args.web_command == 'hash-key':
        print(hash_key(_read_key(args.stdin)))
        return

    settings = read_web_settings(args.config, args.data_dir)
    if args.web_command == 'check':
        create_app(settings, initialize_sessions=False)
        print(f'Web configuration OK: {settings.data_dir}')
        return

    if not 1 <= args.port <= 65535:
        raise ValueError('--port must be in 1..65535')
    import uvicorn

    directory = settings.data_dir
    with (run_lock(service_lock(directory, 'web')), service_log(directory, 'web', settings.log_level),
          stop_channel(directory, 'web') as stop_requested):
        app = create_app(settings)

        class LocalServer(uvicorn.Server):
            async def on_tick(self, counter):
                return stop_requested() or await super().on_tick(counter)

        server = LocalServer(uvicorn.Config(
            app, host='127.0.0.1', port=args.port, workers=1, proxy_headers=True,
            forwarded_allow_ips='127.0.0.1', access_log=False, server_header=False, log_config=None,
        ))
        log = logging.getLogger(__name__)
        log.info('web_starting host=127.0.0.1 port=%s', args.port)
        try:
            server.run()
            if not server.started:
                raise RuntimeError('web server failed to start')
        finally:
            log.info('web_stopped')
