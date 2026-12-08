import asyncio
import hmac
import os
import re
import secrets
import sqlite3
from collections import deque
from contextlib import closing, contextmanager
from functools import cached_property
from hashlib import sha256
from html import escape
from importlib.resources import files
from math import ceil
from pathlib import Path
from time import monotonic, time
from urllib.parse import parse_qs, urlsplit

from argon2 import PasswordHasher, Type, extract_parameters
from argon2.exceptions import InvalidHashError, VerificationError
from starlette.datastructures import MutableHeaders
from starlette.requests import ClientDisconnect, Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from starlette.routing import Route
from starlette.types import ASGIApp, Receive, Scope, Send


SESSION_COOKIE = '__Host-collector_session'
LOGIN_COOKIE = '__Host-collector_login'
SESSION_AGE = 24 * 60 * 60
LOGIN_AGE = 10 * 60
LOGIN_BODY_LIMIT = 8 * 1024
TOKEN = re.compile(r'[A-Za-z0-9_-]{43}')
ARGON2ID = re.compile(r'\$argon2id\$v=19\$m=[0-9]+,t=[0-9]+,p=[0-9]+\$[A-Za-z0-9+/]+\$[A-Za-z0-9+/]+')
COOKIE_OPTIONS = {'path': '/', 'secure': True, 'httponly': True, 'samesite': 'strict'}
PASSWORD_HASHER = PasswordHasher(
    memory_cost=19 * 1024, time_cost=2, parallelism=1, hash_len=32, salt_len=16, type=Type.ID,
)
SECURITY_HEADERS = {
    'Cache-Control': 'no-store',
    'Content-Security-Policy': (
        "default-src 'self'; object-src 'none'; base-uri 'none'; "
        "frame-ancestors 'none'; form-action 'self'"
    ),
    # A native login form needs its same-origin Origin header in Chromium.
    'Referrer-Policy': 'same-origin',
    'X-Content-Type-Options': 'nosniff',
    'X-Frame-Options': 'DENY',
}
SESSION_SCHEMA = '''
    CREATE TABLE IF NOT EXISTS auth_epoch (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        digest BLOB NOT NULL
    );
    CREATE TABLE IF NOT EXISTS sessions (
        token_digest BLOB NOT NULL PRIMARY KEY,
        csrf_token TEXT NOT NULL,
        expires_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS sessions_expiry ON sessions (expires_at);
'''


def _key_bytes(key: str) -> bytes:
    try:
        encoded = key.encode('utf-8')
    except (AttributeError, UnicodeEncodeError):
        raise ValueError('The login key must be text encoded as UTF-8') from None
    if not 16 <= len(encoded) <= 256:
        raise ValueError('The login key must be 16 to 256 bytes in UTF-8')
    return encoded


def hash_key(key: str) -> str:
    return PASSWORD_HASHER.hash(_key_bytes(key))


def _validate_hash(key_hash: str) -> None:
    format_error = 'web.auth.key_hash must be an Argon2id hash from collector web hash-key'
    if not isinstance(key_hash, str) or len(key_hash) > 256 or not ARGON2ID.fullmatch(key_hash):
        raise ValueError(format_error)
    try:
        params = extract_parameters(key_hash)
    except InvalidHashError:
        raise ValueError(format_error) from None
    if not (
        params.type == Type.ID and params.version == 19
        and 19 * 1024 <= params.memory_cost <= 64 * 1024
        and 2 <= params.time_cost <= 4 and 1 <= params.parallelism <= 2
        and 16 <= params.salt_len <= 64 and 32 <= params.hash_len <= 64
    ):
        raise ValueError('web.auth.key_hash uses unsupported Argon2id parameters; run collector web hash-key')


def _is_token(token: str | None) -> bool:
    return token is not None and TOKEN.fullmatch(token) is not None


def _token_digest(token: str) -> bytes:
    return sha256(token.encode('ascii')).digest()


def _origin_matches(request: Request) -> bool:
    origins = request.headers.getlist('origin')
    if not origins:
        return True
    if len(origins) != 1:
        return False
    try:
        actual = urlsplit(origins[0])
        expected = urlsplit(str(request.url))
        default_port = {'http': 80, 'https': 443}.get(expected.scheme)
        return (
            default_port is not None and actual.scheme == expected.scheme
            and actual.hostname is not None and actual.hostname == expected.hostname
            and (actual.port if actual.port is not None else default_port)
            == (expected.port if expected.port is not None else default_port)
            and actual.username is None and actual.password is None
            and not (actual.path or actual.query or actual.fragment)
        )
    except ValueError:
        return False


class _LoginAttempts:
    def __init__(self):
        self._starts: deque[tuple[float, str]] = deque()
        self._working = 0

    def start(self, address: str) -> int:
        now = monotonic()
        cutoff = now - 60
        while self._starts and self._starts[0][0] <= cutoff:
            self._starts.popleft()
        local = [started for started, ip in self._starts if ip == address]
        if len(local) >= 5:
            return max(1, ceil(local[0] - cutoff))
        if len(self._starts) >= 24:
            return max(1, ceil(self._starts[0][0] - cutoff))
        if self._working >= 2:
            return 1
        self._starts.append((now, address))
        self._working += 1
        return 0

    def finish(self) -> None:
        self._working -= 1


async def _read_form(request: Request) -> dict[str, str]:
    media_type = request.headers.get('content-type', '').split(';', 1)[0].strip().lower()
    if media_type != 'application/x-www-form-urlencoded':
        raise ValueError('Ожидалась форма входа.')
    data = bytearray()
    async for chunk in request.stream():
        if len(data) + len(chunk) > LOGIN_BODY_LIMIT:
            raise OverflowError('Форма входа слишком велика.')
        data.extend(chunk)
    fields = parse_qs(
        data.decode('utf-8'), encoding='utf-8', errors='strict', keep_blank_values=True,
        max_num_fields=3, strict_parsing=True,
    )
    if fields.keys() != {'login', 'key', 'csrf'} or any(len(values) != 1 for values in fields.values()):
        raise ValueError('Форма входа заполнена не полностью.')
    return {name: values[0] for name, values in fields.items()}


class Auth:
    def __init__(self, login: str, key_hash: str, session_path: Path, *, cookie_scope=None, current=lambda: True):
        try:
            self._login = login.encode('utf-8')
        except (AttributeError, UnicodeEncodeError):
            raise ValueError('web.auth.login must be a nonempty UTF-8 login') from None
        if not 1 <= len(self._login) <= 128 or not login.isprintable() or not login.strip():
            raise ValueError('web.auth.login must be printable and occupy 1 to 128 bytes in UTF-8')
        _validate_hash(key_hash)
        self._key_hash = key_hash
        self._epoch = sha256(self._login + b'\0' + key_hash.encode('ascii')).digest()
        self._session_path = Path(session_path)
        self.current = current
        suffix = f'_{cookie_scope}' if cookie_scope else ''
        self.session_cookie = SESSION_COOKIE + suffix
        self.login_cookie = LOGIN_COOKIE + suffix
        self._attempts = _LoginAttempts()
        self._verifiers: set[asyncio.Task[bool]] = set()

    @contextmanager
    def _connection(self):
        if not self.current():
            raise OSError('Collector instance was replaced')
        with closing(sqlite3.connect(self._session_path, timeout=5)) as database, database:
            yield database

    def initialize(self) -> None:
        self._session_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            fd = os.open(self._session_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            if os.name != 'nt':
                self._session_path.chmod(0o600)
        else:
            os.close(fd)
        with self._connection() as database:
            database.executescript(SESSION_SCHEMA)
            database.execute('BEGIN IMMEDIATE')
            database.execute('INSERT OR IGNORE INTO auth_epoch VALUES (1, ?)', (self._epoch,))
            changed = database.execute(
                'UPDATE auth_epoch SET digest = ? WHERE singleton = 1 AND digest != ?',
                (self._epoch, self._epoch),
            ).rowcount
            if changed:
                database.execute('DELETE FROM sessions')
            else:
                database.execute('DELETE FROM sessions WHERE expires_at <= ?', (int(time()),))

    def _find_session(self, token: str) -> str | None:
        with self._connection() as database:
            row = database.execute(
                '''SELECT csrf_token FROM sessions JOIN auth_epoch ON auth_epoch.singleton = 1
                   WHERE auth_epoch.digest = ? AND sessions.token_digest = ? AND sessions.expires_at > ?''',
                (self._epoch, _token_digest(token), int(time())),
            ).fetchone()
        return row[0] if row else None

    def _create_session(self, token: str, csrf: str, previous: str | None) -> bool:
        now = int(time())
        with self._connection() as database:
            database.execute('BEGIN IMMEDIATE')
            inserted = database.execute(
                '''INSERT INTO sessions (token_digest, csrf_token, expires_at)
                   SELECT ?, ?, ? FROM auth_epoch WHERE singleton = 1 AND digest = ?''',
                (_token_digest(token), csrf, now + SESSION_AGE, self._epoch),
            ).rowcount
            if not inserted:
                return False
            database.execute('DELETE FROM sessions WHERE expires_at <= ?', (now,))
            if _is_token(previous):
                database.execute('DELETE FROM sessions WHERE token_digest = ?', (_token_digest(previous),))
        return True

    def _delete_session(self, token: str) -> None:
        with self._connection() as database:
            database.execute('DELETE FROM sessions WHERE token_digest = ?', (_token_digest(token),))

    def _credentials_match(self, login: str, key: bytes) -> bool:
        try:
            valid = PASSWORD_HASHER.verify(self._key_hash, key)
        except (VerificationError, InvalidHashError):
            valid = False
        login_matches = hmac.compare_digest(login.encode('utf-8'), self._login)
        return valid and login_matches

    async def _verify(self, login: str, key: bytes) -> bool:
        try:
            return await asyncio.to_thread(self._credentials_match, login, key)
        finally:
            self._attempts.finish()

    @cached_property
    def _template(self) -> str:
        return files('collector.web').joinpath('templates', 'login.html').read_text(encoding='utf-8')

    @cached_property
    def _mobile_template(self) -> str:
        return files('collector.web').joinpath('templates', 'mobile-login.html').read_text(encoding='utf-8')

    def _page(self, request: Request, status: int = 200, message: str = '') -> Response:
        csrf = request.cookies.get(self.login_cookie)
        refresh = not _is_token(csrf)
        if refresh:
            csrf = secrets.token_urlsafe(32)
        template = self._mobile_template if request.url.path == '/mobile/login' else self._template
        html = (template.replace('{{csrf}}', escape(csrf, quote=True)).replace('{{error}}', escape(message))
                .replace('{{owner}}', escape(self._login.decode('utf-8'), quote=True)))
        response = HTMLResponse(html, status_code=status)
        if refresh:
            response.set_cookie(self.login_cookie, csrf, max_age=LOGIN_AGE, **COOKIE_OPTIONS)
        return response

    async def _login_route(self, request: Request) -> Response:
        if request.method in {'GET', 'HEAD'}:
            return self._page(request)
        if not _origin_matches(request):
            return self._page(request, 403, 'Не удалось проверить источник запроса.')
        try:
            form = await _read_form(request)
        except OverflowError:
            return self._page(request, 413, 'Форма входа слишком велика.')
        except (ClientDisconnect, ValueError):
            return self._page(request, 400, 'Не удалось прочитать форму входа.')

        csrf = request.cookies.get(self.login_cookie)
        if not _is_token(csrf) or not _is_token(form['csrf']) or not hmac.compare_digest(csrf, form['csrf']):
            return self._page(request, 403, 'Срок действия формы истёк. Повторите вход.')

        try:
            key = _key_bytes(form['key'])
        except ValueError:
            return self._page(request, 401, 'Неверный логин или ключ.')

        retry = self._attempts.start(request.client.host if request.client else '')
        if retry:
            response = self._page(request, 429, 'Слишком много попыток. Повторите вход позже.')
            response.headers['Retry-After'] = str(retry)
            return response

        # Disconnected clients do not release an Argon2 slot before its work finishes.
        verifier = asyncio.create_task(self._verify(form['login'], key))
        self._verifiers.add(verifier)
        verifier.add_done_callback(self._verifiers.discard)
        if not await asyncio.shield(verifier):
            return self._page(request, 401, 'Неверный логин или ключ.')
        token = secrets.token_urlsafe(32)
        created = await asyncio.to_thread(
            self._create_session, token, secrets.token_urlsafe(32), request.cookies.get(self.session_cookie),
        )
        if not created:
            return self._page(request, 503, 'Настройки входа изменились. Попробуйте позже.')

        destination = '/mobile/' if request.url.path == '/mobile/login' else '/'
        response = RedirectResponse(destination, status_code=303)
        response.set_cookie(self.session_cookie, token, max_age=SESSION_AGE, **COOKIE_OPTIONS)
        response.delete_cookie(self.login_cookie, **COOKIE_OPTIONS)
        return response

    async def _logout_route(self, request: Request) -> Response:
        await asyncio.to_thread(self._delete_session, request.cookies[self.session_cookie])
        response = Response(status_code=204)
        response.delete_cookie(self.session_cookie, **COOKIE_OPTIONS)
        return response

    def routes(self) -> list[Route]:
        return [
            Route('/login', self._login_route, methods=['GET', 'POST']),
            Route('/mobile/login', self._login_route, methods=['GET', 'POST']),
            Route('/logout', self._logout_route, methods=['POST']),
        ]

    def middleware(self, app: ASGIApp) -> ASGIApp:
        async def authenticate(scope: Scope, receive: Receive, send: Send) -> None:
            if scope['type'] == 'websocket':
                await send({'type': 'websocket.close', 'code': 1008})
                return
            if scope['type'] != 'http':
                await app(scope, receive, send)
                return

            async def secure_send(message):
                if message['type'] == 'http.response.start':
                    headers = MutableHeaders(scope=message)
                    headers.update(SECURITY_HEADERS)
                await send(message)

            path = scope['path']
            if path in {'/login', '/mobile/login'} or path.startswith('/assets/'):
                await app(scope, receive, secure_send)
                return

            request = Request(scope, receive)
            token = request.cookies.get(self.session_cookie)
            csrf = await asyncio.to_thread(self._find_session, token) if _is_token(token) else None
            if csrf is None:
                resource = path in {'/api', '/media'} or path.startswith(('/api/', '/media/'))
                if resource or request.method not in {'GET', 'HEAD'}:
                    response = JSONResponse({'error': 'authentication_required'}, status_code=401)
                else:
                    destination = '/mobile/login' if path in {'/mobile', '/mobile/'} else '/login'
                    response = RedirectResponse(destination, status_code=303)
                await response(scope, receive, secure_send)
                return

            request.state.csrf_token = csrf
            if request.method not in {'GET', 'HEAD', 'OPTIONS'}:
                supplied = request.headers.getlist('x-csrf-token')
                if not (
                    len(supplied) == 1 and _is_token(supplied[0])
                    and hmac.compare_digest(csrf, supplied[0]) and _origin_matches(request)
                ):
                    response = JSONResponse({'error': 'csrf_validation_failed'}, status_code=403)
                    await response(scope, receive, secure_send)
                    return
            await app(scope, receive, secure_send)

        return authenticate
