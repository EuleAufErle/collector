import html
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

import yaml
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import FileResponse, HTMLResponse
from starlette.routing import Route

from ..config import ConfigLoader
from ..schema import SCHEMA_VERSION
from .auth import Auth
from .catalog import Catalog


_WEB = Path(__file__).parent
_ASSETS = {'app.css': 'text/css', 'app.js': 'text/javascript'}


@dataclass(frozen=True)
class WebSettings:
    data_dir: Path
    login: str
    key_hash: str


def read_web_settings(config_path: Path, data_override: Path | None = None) -> WebSettings:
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

    if data_override is None:
        data_dir = config.get('data_dir')
        if not isinstance(data_dir, str) or not data_dir.strip():
            raise ValueError('set data_dir in the config or specify --data-dir DIRECTORY')
        data_override = config_path.resolve().parent / data_dir
    return WebSettings(data_override.resolve(), login, key_hash)


def create_app(settings: WebSettings, *, initialize_sessions: bool = True):
    database = settings.data_dir / 'collector.sqlite'
    if not database.is_file() or not (settings.data_dir / 'media').is_dir():
        raise ValueError(f'initialize the Collector data directory first: {settings.data_dir}')
    with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True)) as connection:
        if connection.execute('PRAGMA user_version').fetchone()[0] != SCHEMA_VERSION:
            raise ValueError('unsupported Collector database schema, run collector init first')

    shell = (_WEB / 'templates' / 'shell.html').read_text(encoding='utf-8')
    auth = Auth(settings.login, settings.key_hash, settings.data_dir / 'web-sessions.sqlite')
    if initialize_sessions:
        auth.initialize()
    catalog = Catalog(settings.data_dir)

    async def home(request: Request):
        return HTMLResponse(shell.replace('{{csrf}}', html.escape(request.state.csrf_token, quote=True)))

    async def asset(request: Request):
        name = request.path_params['name']
        if name not in _ASSETS:
            return HTMLResponse('', status_code=404)
        return FileResponse(_WEB / 'static' / name, media_type=_ASSETS[name])

    routes = [Route('/', home), Route('/assets/{name}', asset), *auth.routes(), *catalog.routes()]
    return auth.middleware(Starlette(routes=routes))
