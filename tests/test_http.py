import asyncio
import unittest
from contextlib import asynccontextmanager

from collector.adapters.fourchan import FourChan
from collector.http import HttpClient
from collector.source import SourceError


class RateLimitedSession:
    def __init__(self):
        self.urls = []

    @asynccontextmanager
    async def get(self, url, **options):
        self.urls.append(url)
        yield self

    status = 429
    headers = {'Retry-After': '60'}


class FastHttpClient(HttpClient):
    def request(self, url, **options):
        return super().request(url, **dict(options, min_interval_ms=10))


class HttpTests(unittest.IsolatedAsyncioTestCase):
    async def test_rate_limit_stops_already_waiting_cdn_requests_and_scans(self):
        session = RateLimitedSession()
        adapter = FourChan({'boards': ['po']}, FastHttpClient(session))

        async def open_media(attachment_id):
            async with adapter.open_media({'board': 'po', 'attachmentId': attachment_id, 'extension': '.png'}):
                self.fail('received an unexpected media body')

        errors = await asyncio.gather(open_media(1), open_media(2), return_exceptions=True)
        self.assertTrue(all(isinstance(error, SourceError) for error in errors))
        self.assertEqual([error.kind for error in errors], ['retry', 'paused'])
        with self.assertRaises(SourceError) as error:
            await adapter.scan('po', None)
        self.assertEqual(error.exception.kind, 'paused')
        self.assertEqual(session.urls, ['https://i.4cdn.org/po/1.png'])
