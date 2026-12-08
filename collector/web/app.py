import html
import logging
import sqlite3
from time import monotonic
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

import yaml
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import FileResponse, HTMLResponse, PlainTextResponse, RedirectResponse
from starlette.routing import Route

from ..config import ConfigLoader, log_level, protect_relevant
from ..schema import SCHEMA_VERSION
from .auth import Auth
from .catalog import Catalog
from .media import find_ffmpeg


_WEB = Path(__file__).parent
_ASSETS = {
    'app.css': 'text/css', 'app.js': 'text/javascript',
    'mobile.css': 'text/css', 'mobile.js': 'text/javascript',
    'mobile.webmanifest': 'application/manifest+json',
    'mobile-192.png': 'image/png', 'mobile-512.png': 'image/png',
}
log = logging.getLogger(__name__)


@dataclass(frozen=True)
class WebSettings:
    data_dir: Path
    login: str
    key_hash: str
    protect_relevant: bool = False
    log_level: str = 'INFO'
    ffmpeg_path: Path | None = None
    port: int = 8080
    config_path: Path | None = None


def read_web_settings(config_path: Path, directory: Path) -> WebSettings:
    config = yaml.load(config_path.read_text(encoding='utf-8-sig'), Loader=ConfigLoader)
    if not isinstance(config, dict):
        raise ValueError('config must be a mapping')
    web = config.get('web')
    if not isinstance(web, dict) or not isinstance(web.get('auth'), dict):
        raise ValueError('configure web.auth.login and web.auth.key_hash')
    auth = web['auth']
    login = auth.get('login')
    key_hash = auth.get('key_hash')
    if (not isinstance(login, str) or not login or len(login) > 128 or login != login.strip()
            or any(not char.isprintable() for char in login)):
        raise ValueError('web.auth.login must be a non-empty login of at most 128 characters')
    if not isinstance(key_hash, str) or not key_hash.startswith('$argon2id$'):
        raise ValueError('web.auth.key_hash must be an Argon2id hash from collector web hash-key')

    port = web.get('port', 8080)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError('web.port must be an integer from 1 to 65535')
    ffmpeg = web.get('ffmpeg_path')
    if ffmpeg is not None:
        if not isinstance(ffmpeg, str) or not ffmpeg.strip():
            raise ValueError('web.ffmpeg_path must be a non-empty path to the FFmpeg executable')
        ffmpeg = (config_path.resolve().parent / ffmpeg).resolve()
        if not ffmpeg.is_file():
            raise ValueError(f'FFmpeg executable not found: {ffmpeg}')
    else:
        ffmpeg = find_ffmpeg()
    return WebSettings(directory, login, key_hash, protect_relevant(config), log_level(config), ffmpeg, port, config_path)


def create_app(settings: WebSettings, *, initialize_sessions: bool = True, instance=None):
    database = settings.data_dir / 'collector.sqlite'
    if not database.is_file() or not (settings.data_dir / 'media').is_dir():
        raise ValueError(f'initialize the Collector data directory first: {settings.data_dir}')
    with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True)) as connection:
        if connection.execute('PRAGMA user_version').fetchone()[0] != SCHEMA_VERSION:
            raise ValueError('unsupported Collector database schema, run collector init first')

    shell = (_WEB / 'templates' / 'shell.html').read_text(encoding='utf-8')
    mobile_shell = (_WEB / 'templates' / 'mobile.html').read_text(encoding='utf-8')
    current = instance.current if instance else lambda: True
    auth = Auth(settings.login, settings.key_hash, settings.data_dir / 'web-sessions.sqlite',
                cookie_scope=instance.cookie_scope if instance else None, current=current)
    if initialize_sessions:
        auth.initialize()
    catalog = Catalog(settings.data_dir, settings.protect_relevant, settings.ffmpeg_path, current=current,
                      config_path=settings.config_path)

    async def home(request: Request):
        return HTMLResponse(shell.replace('{{csrf}}', html.escape(request.state.csrf_token, quote=True)))

    async def mobile(request: Request):
        return HTMLResponse(mobile_shell.replace('{{csrf}}', html.escape(request.state.csrf_token, quote=True)))

    async def mobile_redirect(_request: Request):
        return RedirectResponse('/mobile/', status_code=307)

    async def asset(request: Request):
        name = request.path_params['name']
        if name not in _ASSETS:
            return HTMLResponse('', status_code=404)
        return FileResponse(_WEB / 'static' / name, media_type=_ASSETS[name])

    routes = [
        Route('/', home), Route('/mobile', mobile_redirect), Route('/mobile/', mobile),
        Route('/assets/{name}', asset), *auth.routes(), *catalog.routes(),
    ]
    app = auth.middleware(Starlette(routes=routes))

    async def logged(scope, receive, send):
        if scope['type'] != 'http':
            return await app(scope, receive, send)
        if not current():
            return await PlainTextResponse('Collector instance was replaced', status_code=503)(scope, receive, send)
        started = monotonic()
        status = 500

        async def record(message):
            nonlocal status
            if message['type'] == 'http.response.start':
                status = message['status']
            await send(message)

        try:
            await app(scope, receive, record)
        finally:
            path = scope.get('path', '')
            if path.startswith('/assets/'):
                path = '/assets/*'
            elif not path.startswith(('/api/', '/media/')) and path not in ('/', '/login', '/logout', '/mobile', '/mobile/', '/mobile/login'):
                path = '<unknown>'
            level = logging.WARNING if status >= 400 and status != 404 else logging.INFO
            if status < 400 and (path == '/assets/*' or path.endswith('/preview')):
                level = logging.DEBUG
            log.log(level, 'http_request method=%s path=%r status=%s duration_ms=%d',
                    scope['method'], path[:200], status, (monotonic() - started) * 1000)

    return logged
