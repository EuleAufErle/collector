import re
import sqlite3
import tempfile
import unittest
from contextlib import closing
from hashlib import sha256
from pathlib import Path

try:
    import httpx
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse, PlainTextResponse
    from starlette.routing import Route
    from collector.web.auth import LOGIN_COOKIE, SESSION_COOKIE, Auth, hash_key
except ImportError as error:
    raise unittest.SkipTest('Install the web and test extras') from error


KEY = 'test-only secret key 74'
ORIGIN = 'https://192.0.2.4'


async def protected(request):
    return JSONResponse({'csrf': request.state.csrf_token})


async def static_asset(request):
    return PlainTextResponse('body {}')


class WebAuthTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix='collector-auth-test-')
        self.addCleanup(temp.cleanup)
        self.session_path = Path(temp.name) / 'sessions.sqlite3'
        self.auth = self.new_auth(KEY)

    def new_auth(self, key):
        auth = Auth('owner', hash_key(key), self.session_path)
        auth.initialize()
        return auth

    def client(self, auth=None):
        auth = auth or self.auth
        app = Starlette(routes=[
            *auth.routes(),
            Route('/', protected),
            Route('/api/review', protected, methods=['POST']),
            Route('/media/example', protected),
            Route('/assets/example.css', static_asset),
        ])
        return httpx.AsyncClient(transport=httpx.ASGITransport(app=auth.middleware(app)), base_url=ORIGIN)

    async def form(self, client):
        response = await client.get('/login')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers['referrer-policy'], 'same-origin')
        preauth_cookie = response.headers['set-cookie']
        self.assertIn(LOGIN_COOKIE, preauth_cookie)
        for flag in ('Secure', 'HttpOnly', 'Path=/', 'SameSite=strict'):
            self.assertIn(flag, preauth_cookie)
        self.assertNotIn('Domain=', preauth_cookie)
        csrf = re.search(r'name="csrf"[^>]+value="([^"]+)"', response.text).group(1)
        return {'login': 'owner', 'key': KEY, 'csrf': csrf}

    async def test_authentication_is_required_for_all_private_methods(self):
        async with self.client() as client:
            shell = await client.get('/')
            self.assertEqual((shell.status_code, shell.headers['location']), (303, '/login'))
            self.assertEqual(shell.headers['cache-control'], 'no-store')
            self.assertIn("frame-ancestors 'none'", shell.headers['content-security-policy'])
            self.assertEqual((await client.get('/assets/example.css')).status_code, 200)
            self.assertEqual((await client.head('/media/example')).status_code, 401)
            self.assertEqual((await client.get('/media/example', headers={'Range': 'bytes=0-1'})).status_code, 401)
            self.assertEqual((await client.post('/api/review')).status_code, 401)

    async def test_mobile_login_has_fixed_owner_and_returns_to_mobile(self):
        async with self.client() as client:
            initial = await client.get('/mobile/')
            self.assertEqual((initial.status_code, initial.headers['location']), (303, '/mobile/login'))
            login = await client.get('/mobile/login')
            self.assertIn('name="login" value="owner"', login.text)
            csrf = re.search(r'name="csrf"[^>]+value="([^"]+)"', login.text).group(1)
            answer = await client.post('/mobile/login', data={'login': 'owner', 'key': KEY, 'csrf': csrf},
                                       headers={'Origin': ORIGIN})
            self.assertEqual((answer.status_code, answer.headers['location']), (303, '/mobile/'))
            self.assertIn(SESSION_COOKIE, client.cookies)

    async def test_login_csrf_protection_session_storage_and_logout(self):
        async with self.client() as client:
            form = await self.form(client)
            mismatch = await client.post('/login', data=form, headers={'Origin': 'https://elsewhere.test'})
            self.assertEqual(mismatch.status_code, 403)
            wrong_csrf = await client.post('/login', data={**form, 'csrf': 'x' * 43})
            self.assertEqual(wrong_csrf.status_code, 403)

            signed_in = await client.post('/login', data=form, headers={'Origin': ORIGIN})
            self.assertEqual((signed_in.status_code, signed_in.headers['location']), (303, '/'))
            session_cookie, = [value for value in signed_in.headers.get_list('set-cookie') if SESSION_COOKIE in value]
            for flag in ('Secure', 'HttpOnly', 'Path=/', 'SameSite=strict'):
                self.assertIn(flag, session_cookie)
            self.assertNotIn('Domain=', session_cookie)
            token = client.cookies.get(SESSION_COOKIE)
            with closing(sqlite3.connect(self.session_path)) as db:
                stored_token, = db.execute('SELECT token_digest FROM sessions').fetchone()
                self.assertEqual(stored_token, sha256(token.encode('ascii')).digest())

            csrf = (await client.get('/')).json()['csrf']
            self.assertEqual((await client.post('/logout')).status_code, 403)
            headers = {'X-CSRF-Token': csrf, 'Origin': 'https://elsewhere.test'}
            self.assertEqual((await client.post('/api/review', headers=headers)).status_code, 403)
            headers['Origin'] = f'{ORIGIN}:443'
            self.assertEqual((await client.post('/api/review', headers=headers)).status_code, 200)
            self.assertEqual((await client.post('/logout', headers=headers)).status_code, 204)
            cookie = f'{SESSION_COOKIE}={token}'
            self.assertEqual((await client.get('/media/example', headers={'Cookie': cookie})).status_code, 401)

    async def test_login_rate_limit_and_bounded_body(self):
        async with self.client() as client:
            form = await self.form(client)
            oversize = await client.post('/login', content=b'x' * 8193, headers={
                'Content-Type': 'application/x-www-form-urlencoded',
            })
            self.assertEqual(oversize.status_code, 413)
            for _ in range(5):
                result = await client.post('/login', data={**form, 'login': 'wrong user'})
                self.assertEqual(result.status_code, 401)
            delayed = await client.post('/login', data=form)
            self.assertEqual(delayed.status_code, 429)
            self.assertGreater(int(delayed.headers['retry-after']), 0)

    async def test_key_rotation_and_expiry_invalidate_tokens(self):
        async with self.client() as client:
            self.assertEqual((await client.post('/login', data=await self.form(client))).status_code, 303)
            with closing(sqlite3.connect(self.session_path)) as db, db:
                db.execute('UPDATE sessions SET expires_at = 0')
            self.assertEqual((await client.get('/media/example')).status_code, 401)

            self.assertEqual((await client.post('/login', data=await self.form(client))).status_code, 303)
            token = client.cookies.get(SESSION_COOKIE)
            rotated = self.new_auth('different test-only key')
            self.assertEqual((await client.get('/media/example')).status_code, 401)
            async with self.client(rotated) as new_client:
                cookie = f'{SESSION_COOKIE}={token}'
                self.assertEqual((await new_client.get('/media/example', headers={'Cookie': cookie})).status_code, 401)

    def test_key_validation_counts_utf8_bytes(self):
        with self.assertRaises(ValueError):
            hash_key('short')
        with self.assertRaises(ValueError):
            hash_key('я' * 129)
        self.assertTrue(hash_key('я' * 8).startswith('$argon2id$v=19$m=19456,t=2,p=1$'))
