from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from collector.adapters.twoch import TwoCh
from collector.config import read_config
from collector.source import SourceError
from test_fourchan import Content, HTTP, Response, response_json


class TwoChTests(unittest.IsolatedAsyncioTestCase):
    async def test_checks_opener_date_when_catalog_omits_it(self):
        http = HTTP()
        cutoff = 1_700_000_000
        adapter = TwoCh({"boards": ["pr"], "start_at_ms": cutoff * 1000}, http, now=lambda: 0)
        http.responses.extend([
            response_json({"threads": [{"num": 42, "posts_count": 1}]}),
            response_json({"threads": [{"posts": [
                {"num": 42, "timestamp": cutoff - 1},
                {"num": 43, "timestamp": cutoff + 5, "files": [{"path": "/pr/src/42/reply.png"}]},
            ]}], "posts_count": 1}),
        ])
        first = await adapter.scan("pr", None)
        self.assertIn("42", first.cursor["threads"])
        result = await adapter.scan("pr", first.cursor)
        self.assertEqual(result.occurrences, [])
        self.assertEqual(result.cursor["threads"]["42"]["completedRevision"], "0:1:0")

    async def test_catalog_filters_multiple_attachments_and_open(self):
        http = HTTP()
        adapter = TwoCh({"boards": ["pr"], "thread_include": ["Python"]}, http, now=lambda: 0)
        video = {"path": "/pr/src/42/two.webm", "md5": "b" * 32, "size": 130}
        image = {"path": "/pr/src/42/one.png", "displayname": "Рисунок.png", "md5": "a" * 32, "size": 3}
        http.responses.extend([
            response_json({"threads": [
                {"num": 42, "subject": "<strong>PYTHON</strong>", "lasthit": 2, "posts_count": 1, "files_count": 2},
                {"num": 44, "comment": "other", "lasthit": 2, "posts_count": 0},
            ]}),
            response_json({"threads": [{"posts": [
                {"num": 42, "timestamp": 1700000000, "subject": "Python", "comment": "hello<br>world", "files": [image]},
                {"num": 43, "timestamp": 1700000001, "comment": "answer", "files": [video, {"path": "//elsewhere/file.png"}]},
            ]}], "posts_count": 1}),
            Response(200, {"Content-Length": "4", "Content-Type": "image/png"}, Content(b"data")),
        ])
        catalog = await adapter.scan("pr", None)
        self.assertEqual(list(catalog.cursor["threads"]), ["42"])
        result = await adapter.scan("pr", catalog.cursor)
        self.assertFalse(result.warning)
        self.assertEqual(len(result.occurrences), 2)
        first, second = result.occurrences
        self.assertEqual(first.original_name, "Рисунок.png")
        self.assertEqual(first.text, "hello\nworld")
        self.assertEqual(first.source_url, "https://2ch.org/pr/res/42.html#42")
        self.assertIsNone(first.size)
        self.assertEqual(second.media_type, "video/webm")
        self.assertNotEqual(first.external_key, second.external_key)
        async with adapter.open_media(first.locator) as media:
            self.assertEqual(media.size, 4)
            self.assertEqual(b"".join([chunk async for chunk in media.stream]), b"data")
        self.assertEqual([url for url, _ in http.requests], [
            "https://2ch.org/pr/catalog.json", "https://2ch.org/pr/res/42.json", "https://2ch.org/pr/src/42/one.png",
        ])
        self.assertTrue(all(options["rate_key"] == "2ch:origin" for _, options in http.requests))

    async def test_rejects_cross_origin_and_traversal_in_media_paths(self):
        http = HTTP()
        adapter = TwoCh({"boards": ["pr"]}, http)
        for path in ("/pr/src/%2e%2E/escape.png", "/pr/src/%252fescape.png", "//outside/pr/src/image.png",
                     "/b/src/other.png", "/pr/src/test.png?path=x", "/pr/src/c%5cimage.png"):
            with self.subTest(path=path), self.assertRaises(SourceError):
                async with adapter.open_media({"board": "pr", "path": path}):
                    self.fail("invalid location opened")
        self.assertFalse(http.requests)

    def test_config_separates_filters_and_same_board_across_platforms(self):
        with TemporaryDirectory() as temporary:
            config = Path(temporary) / "collector.yaml"
            config.write_text("""
sources:
  - id: general
    type: 4chan
    boards: [b]
    thread_include: [music]
  - id: finance
    type: 4chan
    boards: [biz]
    thread_include: [crypto]
  - id: dvach
    type: 2ch
    boards: [b]
    thread_include: [games]
""", encoding="utf-8")
            result = read_config(config, HTTP())
        self.assertEqual([(scope.source_id, scope.scope_key, scope.namespace) for scope in result.scopes], [
            ("general", "b", "4chan"), ("finance", "biz", "4chan"), ("dvach", "b", "2ch"),
        ])
        for source, opener in (("general", {"sub": "music"}), ("finance", {"sub": "crypto"}),
                               ("dvach", {"subject": "games"})):
            self.assertTrue(result.sources[source].adapter._includes_op(opener))
