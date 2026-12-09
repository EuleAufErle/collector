import asyncio
import json
import unittest
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from collector.adapters.fourchan import FourChan
from collector.source import SourceError


THREAD_LIST = "https://a.4cdn.org/po/threads.json"
CATALOG = "https://a.4cdn.org/po/catalog.json"
THREAD = "https://a.4cdn.org/po/thread/42.json"
LAST_MODIFIED = "Wed, 26 Aug 2026 00:00:00 GMT"


class Content:
    def __init__(self, body):
        self.body = body

    async def iter_chunked(self, chunk_size):
        for index in range(0, len(self.body), chunk_size):
            yield self.body[index:index + chunk_size]


@dataclass
class Response:
    status: int
    headers: dict = field(default_factory=dict)
    content: Content | None = None


class HTTP:
    def __init__(self):
        self.responses = deque()
        self.requests = []
        self.pauses = []
        self.closed = []

    @asynccontextmanager
    async def request(self, url, **kwargs):
        self.requests.append((url, kwargs))
        if not self.responses:
            raise AssertionError(f"Unexpected request for {url}")
        response = self.responses.popleft()
        try:
            if isinstance(response, asyncio.Event):
                await response.wait()
            yield response
        finally:
            self.closed.append(url)

    def pause(self, key, delay_ms):
        self.pauses.append((key, delay_ms))


def response_json(value, **headers):
    return Response(200, headers, Content(json.dumps(value).encode()))


def listing(last_modified=1, replies=0):
    return response_json(
        [{"threads": [{"no": 42, "last_modified": last_modified, "replies": replies}]}],
        **{"Last-Modified": LAST_MODIFIED, "ETag": '"catalog"'},
    )


def catalog(*threads):
    return response_json(
        [{"threads": [{"last_modified": 1, "replies": 0, **entry} for entry in threads]}],
        **{"Last-Modified": LAST_MODIFIED, "ETag": '"filtered-catalog"'},
    )


def attachment(no, tim, **details):
    return {"no": no, "tim": tim, "time": 1_700_000_000, "ext": ".png", "fsize": 80, "filename": "art", **details}


def snapshot(*posts):
    return response_json({"posts": list(posts)}, **{"Last-Modified": LAST_MODIFIED, "ETag": '"thread"'})


def two_threads():
    return response_json([{"threads": [
        {"no": 42, "last_modified": 1, "replies": 0},
        {"no": 44, "last_modified": 1, "replies": 0},
    ]}])


class FourChanTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.now = 0
        self.http = HTTP()
        self.adapter = FourChan({"boards": ["po"], "poll_interval_ms": 20_000}, self.http, now=lambda: self.now)

    def with_filter(self, include):
        return FourChan(
            {"boards": ["po"], "poll_interval_ms": 20_000, "thread_include": include},
            self.http,
            now=lambda: self.now,
        )

    async def test_start_date_uses_thread_opener_and_manual_thread_stays_explicit(self):
        cutoff = 1_700_000_000
        adapter = FourChan({"boards": ["po"], "start_at_ms": cutoff * 1000}, self.http, now=lambda: 0)
        old = {**attachment(44, 4_400), "time": cutoff - 1}
        new = attachment(42, 4_200)
        recent_reply = {**attachment(45, 4_500), "time": cutoff + 5}
        self.http.responses.extend([
            catalog({"no": 44, "time": cutoff - 1}, {"no": 42, "time": cutoff}),
            snapshot(new, recent_reply),
            snapshot(old, recent_reply),
        ])
        first = await adapter.scan("po", None)
        self.assertEqual(list(first.cursor["threads"]), ["42"])
        result = await adapter.scan("po", first.cursor)
        self.assertEqual(len(result.occurrences), 2)
        self.assertTrue(all(item.metadata["threadCreatedAt"] == cutoff * 1000 for item in result.occurrences))
        manual = await adapter.scan_thread("po", 44, None, timeout_s=2)
        self.assertEqual(len(manual.occurrences), 2)
        self.assertEqual(manual.occurrences[-1].metadata["threadCreatedAt"], (cutoff - 1) * 1000)
        self.assertEqual(self.http.requests[0][0], CATALOG)

    async def test_discovers_board_and_attachment_with_post_metadata(self):
        self.http.responses.extend([
            listing(),
            snapshot(
                attachment(42, 4_200, com="<b>hello</b><br />&gt;&#49;", w=80, h=90, md5="example"),
                {"no": 43, "filedeleted": 1},
            ),
        ])
        first = await self.adapter.scan("po", None)
        self.assertEqual(first.occurrences, [])
        self.assertEqual(first.delay_ms, 0)
        result = await self.adapter.scan("po", first.cursor)
        self.assertEqual(result.delay_ms, 20_000)
        self.assertEqual(len(result.occurrences), 1)
        file = result.occurrences[0]
        self.assertEqual(file.external_key, "po/42/4200")
        self.assertEqual(file.locator, {"board": "po", "attachmentId": 4200, "extension": ".png"})
        self.assertEqual(file.source_created_at, 1_700_000_000_000)
        self.assertEqual(file.original_name, "art.png")
        self.assertEqual(file.source_url, "https://boards.4chan.org/po/thread/42#p42")
        self.assertEqual(file.text, "hello\n>1")
        self.assertEqual(file.metadata["commentHtml"], "<b>hello</b><br />&gt;&#49;")
        self.assertEqual(file.metadata["width"], 80)
        self.assertEqual(file.metadata["md5"], "example")
        self.assertEqual(file.media_type, "image/png")
        self.assertEqual(result.cursor["threads"]["42"]["lastPost"], 43)
        self.assertEqual([url for url, _ in self.http.requests], [THREAD_LIST, THREAD])
        self.assertEqual(self.http.requests[0][1]["rate_key"], self.http.requests[1][1]["rate_key"])
        self.assertEqual(self.http.requests[0][1]["min_interval_ms"], 1000)

        self.now = 20_000
        self.http.responses.append(Response(304))
        resumed = await self.adapter.scan("po", json.loads(json.dumps(result.cursor)))
        self.assertEqual(resumed.delay_ms, 20_000)
        self.assertEqual(resumed.occurrences, [])
        last_headers = self.http.requests[-1][1]["headers"]
        self.assertEqual(last_headers["If-Modified-Since"], LAST_MODIFIED)
        self.assertEqual(last_headers["If-None-Match"], '"catalog"')

    async def test_retries_stale_cdn_and_reconciles_old_posts(self):
        self.http.responses.extend([listing(), snapshot(attachment(42, 4_200))])
        first = await self.adapter.scan("po", None)
        old = await self.adapter.scan("po", first.cursor)

        self.now = 20_000
        self.http.responses.extend([listing(2, 1), Response(304)])
        changed = await self.adapter.scan("po", old.cursor)
        stale = await self.adapter.scan("po", changed.cursor)
        self.assertEqual(stale.delay_ms, 10_000)
        self.assertEqual(stale.cursor["threads"]["42"]["completedRevision"], "1:0")
        self.assertEqual(self.http.requests[-1][1]["headers"]["If-Modified-Since"], LAST_MODIFIED)

        self.now = 29_999
        waiting = await self.adapter.scan("po", stale.cursor)
        self.assertEqual(waiting.delay_ms, 1)
        self.assertEqual(len(self.http.requests), 4)

        self.now = 30_000
        self.http.responses.append(snapshot(attachment(42, 4_201, replies=1), attachment(44, 4_400)))
        updated = await self.adapter.scan("po", waiting.cursor)
        self.assertEqual([file.external_key for file in updated.occurrences], ["po/44/4400", "po/42/4201"])
        self.assertEqual(updated.cursor["threads"]["42"]["lastPost"], 44)
        self.assertEqual(updated.cursor["threads"]["42"]["completedRevision"], "2:1")
        self.assertEqual(
            self.http.requests[-1][1]["headers"]["If-Modified-Since"],
            "Thu, 01 Jan 1970 00:00:00 GMT",
        )

    async def test_normalizes_invalid_unicode_before_sqlite_text_storage(self):
        self.http.responses.extend([
            listing(), snapshot(attachment(42, 4_200, filename="one\ud800", com="<b>two\udfff</b>🎨")),
        ])
        first = await self.adapter.scan("po", None)
        result = await self.adapter.scan("po", first.cursor)
        file, = result.occurrences
        self.assertEqual(file.original_name, "one\ufffd.png")
        self.assertEqual(file.text, "two\ufffd🎨")

    async def test_isolates_an_invalid_thread_and_keeps_other_work(self):
        self.http.responses.extend([two_threads(), response_json({"unrelated": []}), snapshot(attachment(44, 4_400))])
        listed = await self.adapter.scan("po", None)
        failed = await self.adapter.scan("po", listed.cursor)
        self.assertEqual(failed.delay_ms, 0)
        self.assertNotIn("completedRevision", failed.cursor["threads"]["42"])
        self.assertIn("invalid post list", failed.cursor["threads"]["42"]["error"])
        self.assertIn("invalid post list", failed.warning)
        good = await self.adapter.scan("po", failed.cursor)
        self.assertEqual(self.http.requests[-1][0], "https://a.4cdn.org/po/thread/44.json")
        self.assertEqual(good.occurrences[0].external_key, "po/44/4400")

    async def test_isolates_an_expired_thread_request_and_propagates_shutdown(self):
        self.http.responses.extend([two_threads(), asyncio.Event(), asyncio.Event()])
        listed = await self.adapter.scan("po", None)
        expired = await self.adapter.scan("po", listed.cursor, timeout_s=0)
        self.assertIn("TimeoutError", expired.cursor["threads"]["42"]["error"])
        self.assertEqual(expired.delay_ms, 0)

        job = asyncio.create_task(self.adapter.scan("po", expired.cursor))
        await asyncio.sleep(0)
        job.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await job
        self.assertIn("https://a.4cdn.org/po/thread/44.json", self.http.closed)

    async def test_alternates_overdue_listing_and_thread_work(self):
        self.http.responses.extend([
            two_threads(), snapshot(attachment(42, 4_200)), two_threads(), snapshot(attachment(44, 4_400)),
        ])
        state = None
        for self.now in (0, 20_000, 21_000, 45_000):
            state = (await self.adapter.scan("po", state)).cursor
        self.assertEqual(
            [url for url, _ in self.http.requests],
            [THREAD_LIST, THREAD, THREAD_LIST, "https://a.4cdn.org/po/thread/44.json"],
        )

    async def test_prefilters_by_op_subject_or_visible_text(self):
        filtered = self.with_filter([" strasse ", "CAFÉ"])
        self.http.responses.extend([
            catalog(
                {"no": 42, "sub": "Straße", "replies": 1},
                {"no": 44, "com": "<span>Caf&eacute;</span>"},
                {"no": 46, "com": '<a title="a > Straße">Somewhere</a><style>CAFÉ</style>',
                 "last_replies": [{"no": 47, "com": "Café"}]},
                {"no": 48, "name": "Café"},
            ),
            snapshot(attachment(42, 4_200, sub="STRASSE", replies=1), attachment(43, 4_300)),
            snapshot(attachment(44, 4_400, com="Prefix: Caf&#233;")),
        ])

        listed = await filtered.scan("po", None)
        self.assertEqual(set(listed.cursor["threads"]), {"42", "44"})
        first = await filtered.scan("po", listed.cursor)
        second = await filtered.scan("po", first.cursor)
        self.assertEqual(
            [file.external_key for file in first.occurrences + second.occurrences],
            ["po/42/4200", "po/43/4300", "po/44/4400"],
        )
        self.assertEqual(
            [url for url, _ in self.http.requests],
            [CATALOG, THREAD, "https://a.4cdn.org/po/thread/44.json"],
        )

    async def test_retries_when_catalog_and_current_thread_op_disagree(self):
        filtered = self.with_filter(["origami"])
        self.http.responses.extend([
            catalog({"no": 42, "sub": "Origami", "replies": 1}),
            snapshot(attachment(42, 4_200, sub="Another subject", replies=1),
                     attachment(43, 4_300, com="Origami is mentioned only in this reply")),
        ])
        listed = await filtered.scan("po", None)
        stale = await filtered.scan("po", listed.cursor)
        self.assertEqual(stale.occurrences, [])
        self.assertNotIn("completedRevision", stale.cursor["threads"]["42"])
        self.assertIn("differs from the catalog", stale.warning)

        self.now = 20_000
        self.http.responses.extend([
            Response(304),
            snapshot(attachment(42, 4_200, sub="Origami", replies=1), attachment(43, 4_300)),
        ])
        unchanged = await filtered.scan("po", stale.cursor)
        current = await filtered.scan("po", unchanged.cursor)
        self.assertEqual(len(current.occurrences), 2)
        self.assertEqual(current.cursor["threads"]["42"]["completedRevision"], "1:1")
        self.assertIsNone(current.warning)

    async def test_filter_changes_reset_cursor_and_equivalent_filters_keep_validators(self):
        self.http.responses.append(listing())
        original = await self.adapter.scan("po", None)

        self.now = 1
        self.http.responses.append(catalog({"no": 42, "sub": "Origami"}))
        filtered = await self.with_filter(["paper", "scissors"]).scan("po", original.cursor)
        self.assertEqual(self.http.requests[-1][0], CATALOG)
        self.assertNotIn("If-None-Match", self.http.requests[-1][1]["headers"])
        self.assertEqual(filtered.cursor["threads"], {})

        self.now = 20_001
        self.http.responses.append(Response(304))
        unchanged = await self.with_filter([" SCISSORS ", "Paper", "paper"]).scan("po", filtered.cursor)
        self.assertEqual(self.http.requests[-1][1]["headers"]["If-None-Match"], '"filtered-catalog"')

        self.now = 20_002
        self.http.responses.append(catalog({"no": 42, "sub": "Origami"}))
        changed = await self.with_filter(["origami"]).scan("po", unchanged.cursor)
        self.assertEqual(self.http.requests[-1][0], CATALOG)
        self.assertNotIn("If-None-Match", self.http.requests[-1][1]["headers"])
        self.assertIn("42", changed.cursor["threads"])

        self.now = 20_003
        self.http.responses.append(listing())
        disabled = await self.with_filter([]).scan("po", changed.cursor)
        self.assertEqual(self.http.requests[-1][0], THREAD_LIST)
        self.assertNotIn("If-None-Match", self.http.requests[-1][1]["headers"])
        self.assertNotIn("threadInclude", disabled.cursor)

    async def test_rejects_malformed_catalog_before_scheduling_threads(self):
        self.http.responses.append(response_json([{"threads": [{"no": 42, "sub": "origami"}]}]))
        with self.assertRaisesRegex(SourceError, "invalid thread list entry"):
            await self.with_filter(["origami"]).scan("po", None)
        self.assertEqual([url for url, _ in self.http.requests], [CATALOG])

    def test_rejects_invalid_filter_config(self):
        for include in (None, "origami", {"term": "origami"}, [42], [""], ["  "], ["\ud800"]):
            with self.subTest(include=include), self.assertRaisesRegex(ValueError, "thread_include"):
                self.with_filter(include)

    async def test_only_opens_recognized_urls_and_classifies_response_status(self):
        locator = {"board": "po", "attachmentId": 4200, "extension": ".png"}
        self.http.responses.append(Response(
            200, {"Content-Type": "application/octet-stream", "Content-Length": "3"}, Content(b"abc"),
        ))
        async with self.adapter.open_media(locator) as file:
            self.assertEqual(b"".join([chunk async for chunk in file.stream]), b"abc")
            self.assertEqual(file.media_type, "image/png")
            self.assertEqual(file.size, 3)
        self.assertEqual(self.http.requests[0][0], "https://i.4cdn.org/po/4200.png")
        self.assertEqual(self.http.requests[0][1]["rate_key"], "4chan:media")
        self.assertEqual(self.http.requests[0][1]["headers"]["Accept-Encoding"], "identity")

        with self.assertRaises(SourceError) as invalid:
            async with self.adapter.open_media({**locator, "board": "../po"}):
                self.fail("invalid locators must not open a stream")
        self.assertEqual(invalid.exception.kind, "unavailable")
        self.assertEqual(len(self.http.requests), 1)

        self.http.responses.extend([Response(404), Response(403), Response(429, {"Retry-After": "30"})])
        with self.assertRaises(SourceError) as unavailable:
            async with self.adapter.open_media(locator):
                self.fail("HTTP errors must not open a stream")
        self.assertEqual(unavailable.exception.kind, "unavailable")
        with self.assertRaises(SourceError) as blocked:
            await self.adapter.scan("po", None)
        self.assertEqual(blocked.exception.kind, "blocked")
        with self.assertRaises(SourceError) as throttled:
            await self.adapter.scan("po", None)
        self.assertEqual(throttled.exception.kind, "retry")
        self.assertEqual(throttled.exception.retry_after_ms, 30_000)
        self.assertEqual(self.http.pauses, [("4chan", 3_600_000), ("4chan", 30_000)])
