import os
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from collector.adapters.booru import E621, Rule34
from collector.config import parse_config
from collector.db import CollectorDB
from collector.source import SourceError
from test_fourchan import Content, HTTP, Response, response_json


START = 1_735_689_600_000


def e621_post(post_id, *, tags=("tag_a", "tag_b"), artists=("artist_a", "artist_b"),
              date="2025-01-01T00:00:00Z", host="static1.e621.net"):
    return {"id": post_id, "created_at": date, "tags": {"general": list(tags), "artist": list(artists)},
            "files": {"meta": {"size": 3}, "original": {"url": f"https://{host}/data/{post_id}.webm"}}}


def rule_post(post_id, *, tags=("tag_a",), artists=("artist_a", "artist_b"), date=None):
    post = {"id": post_id, "tags": " ".join((*tags, *(artists or ()))), "change": 1_999_000_000,
            "file_url": f"https://video.rule34.xxx/images/1/{post_id}.mp4"}
    if artists is not None:
        post["tag_info"] = [{"tag": artist, "type": "artist"} for artist in artists]
    if date:
        post["created_at"] = date
    return post


def params(http, index):
    return parse_qs(urlsplit(http.requests[index][0]).query)


class BooruTests(unittest.IsolatedAsyncioTestCase):
    async def test_e621_accepts_any_tag_and_any_artist(self):
        http = HTTP()
        adapter = E621({"id": "feed", "tags": ["tag_a", "tag_b"], "artists": ["artist_a", "artist_b"],
                        "start_at_ms": START}, http)
        http.responses.extend([
            response_json([
                e621_post(1, date="2024-12-31T23:59:59Z"), e621_post(2, tags=("tag_a",)),
                e621_post(3, tags=("tag_a", "tag_b", "artist_b"), artists=("artist_a",)),
                e621_post(4), e621_post(5, host="static1.e621.net.invalid"),
                e621_post(6, tags=("tag_a", "artist_a"), artists=("other",)),
                e621_post(7, tags=("other",)),
                e621_post(8, tags=("tag_b",), artists=("artist_b",)),
            ]),
            Response(200, {"Content-Type": "video/webm", "Content-Length": "3"}, Content(b"abc")),
        ])
        scope, = adapter.scopes
        result = await adapter.scan(scope, None, timeout_s=3)
        self.assertEqual([item.metadata["post"] for item in result.occurrences], [2, 3, 4, 8])
        item = result.occurrences[2]
        self.assertEqual((item.external_key, item.source_created_at, item.media_type), ("feed/4", START, "video/webm"))
        self.assertEqual(item.metadata["artists"], ["artist_a", "artist_b"])
        self.assertEqual(result.cursor["lastId"], 8)
        self.assertEqual(params(http, 0)["tags"],
                         ["( ~tag_a ~tag_b ) ( ~artist_a ~artist_b ) date:>=2024-12-31 order:id id:>0"])
        self.assertEqual(params(http, 0)["mode"], ["extended"])
        async with adapter.open_media(item.locator) as media:
            self.assertEqual(b"".join([chunk async for chunk in media.stream]), b"abc")
        self.assertEqual({kwargs["rate_key"] for _, kwargs in http.requests}, {"e621"})
        with self.assertRaises(SourceError):
            async with adapter.open_media({"url": "https://e621.net:444/example.png"}):
                self.fail("untrusted media location")

    async def test_rule34_uses_xml_creation_dates_and_never_passes_credentials_to_media(self):
        http = HTTP()
        adapter = Rule34({"id": "feed", "tags": ["tag_a", "tag_b"], "artists": ["artist_a", "artist_b"],
                          "user_id": 51, "start_at_ms": START}, http)
        http.responses.extend([
            response_json([rule_post(1), rule_post(2, artists=None), rule_post(3),
                           rule_post(4, tags=("tag_b",), artists=("artist_b",), date="Wed Jan 01 00:00:00 +0000 2025"),
                           rule_post(5), rule_post(6, tags=("tag_b", "artist_a"), artists=()),
                           rule_post(7, tags=("other",))]),
            Response(200, content=Content(
                b'<posts count="5"><post id="1" created_at="2024-12-31T23:59:59Z"/>'
                b'<post id="3" created_at="Wed Jan 01 00:00:00 +0000 2025"/>'
                b'<post id="5" change="1999000000"/></posts>'
            )),
            Response(200, {"Content-Type": "video/mp4"}, Content(b"video fixture")),
            Response(200, content=Content(b"")),
        ])
        scope, = adapter.scopes
        with patch.dict(os.environ, {"RULE34_API_KEY": "fixture-only"}):
            result = await adapter.scan(scope, None, timeout_s=3)
            self.assertEqual([item.metadata["post"] for item in result.occurrences], [3, 4])
            self.assertTrue(all(item.source_created_at == START for item in result.occurrences))
            self.assertIn("artist categories (1)", result.warning)
            self.assertIn("creation dates (1)", result.warning)
            self.assertEqual(params(http, 0)["fields"], ["tag_info"])
            self.assertEqual(params(http, 1)["api_key"], ["fixture-only"])
            self.assertEqual(params(http, 0)["tags"], params(http, 1)["tags"])
            self.assertNotIn("json", params(http, 1))
            async with adapter.open_media(result.occurrences[0].locator) as media:
                self.assertEqual(media.media_type, "video/mp4")
            next_scan = await adapter.scan(scope, result.cursor, timeout_s=3)
        self.assertEqual(params(http, 3)["tags"], ["( tag_a ~ tag_b ) ( artist_a ~ artist_b ) sort:id:asc id:>7"])
        self.assertNotIn("fixture-only", http.requests[2][0])
        self.assertEqual(next_scan.cursor, result.cursor)

    async def test_first_scan_without_start_date_and_invalid_page_order(self):
        http = HTTP()
        adapter = E621({"id": "feed", "tags": ["tag_a"]}, http)
        http.responses.extend([response_json({"posts": [e621_post(19)]}), response_json({"posts": [e621_post(18)]})])
        scope, = adapter.scopes
        first = await adapter.scan(scope, None, timeout_s=3)
        self.assertEqual(first.occurrences, [])
        self.assertEqual(first.cursor["lastId"], 19)
        self.assertIn("order:id_desc", params(http, 0)["tags"][0])
        with self.assertRaisesRegex(SourceError, "pagination"):
            await adapter.scan(scope, first.cursor, timeout_s=3)

    async def test_single_filter_group_and_existing_cursors(self):
        posts = [e621_post(10, tags=("tag_b",), artists=("other",)),
                 e621_post(11, tags=("other",), artists=("artist_b",))]
        for field, terms, accepted_id in (("tags", ["tag_a", "tag_b"], 10),
                                          ("artists", ["artist_a", "artist_b"], 11)):
            with self.subTest(field=field):
                options = {"id": "feed", field: terms}
                http = HTTP()
                adapter = E621({**options, "start_at_ms": START}, http)
                http.responses.extend([response_json(posts), response_json([])])
                scope, = adapter.scopes
                backfill = await adapter.scan(scope, {"lastId": 100}, timeout_s=3)
                self.assertEqual([post.metadata["post"] for post in backfill.occurrences], [accepted_id])
                self.assertIn("id:>0", params(http, 0)["tags"][0])
                await adapter.scan(scope, backfill.cursor, timeout_s=3)
                self.assertIn("id:>11", params(http, 1)["tags"][0])

                adapter = E621(options, http)
                http.responses.append(response_json([]))
                current = await adapter.scan(adapter.scopes[0], {"lastId": 100}, timeout_s=3)
                self.assertEqual(current.cursor["lastId"], 100)
                self.assertIn("id:>100", params(http, 2)["tags"][0])

    async def test_transport_errors_redact_api_key(self):
        class FailingHTTP:
            def request(self, url, **kwargs):
                raise SourceError(f"Request failed for {url}")

        adapter = Rule34({"id": "feed", "tags": ["tag_a"], "user_id": 5}, FailingHTTP())
        with patch.dict(os.environ, {"RULE34_API_KEY": "mock-secret"}), self.assertRaises(SourceError) as error:
            await adapter.scan(adapter.scopes[0], None, timeout_s=3)
        self.assertNotIn("mock-secret", str(error.exception))

    async def test_config_scopes_isolate_matching_searches_and_park_stale_queue(self):
        http = HTTP()
        text = """
sources:
  - {id: one, type: e621, tags: [tag_a], start_date: 2025-01-01}
  - {id: two, type: e621, tags: [tag_a], start_date: '2025-01-01'}
  - {id: board, type: 4chan, boards: [po], start_date: 2025-01-01}
"""
        config = parse_config(text, http)
        self.assertEqual(set(config.manual_adapters), {"4chan", "2ch"})
        self.assertTrue(all(scope.start_at_ms == START for scope in config.scopes))
        self.assertEqual(len({scope.scope_key for scope in config.scopes}), 3)
        for invalid in ('2025-01-01T00:00:00Z', '"2025-02-30"', '"2025-1-1"'):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "start_date"):
                parse_config(f'sources: [{{id: bad, type: 4chan, boards: [po], start_date: {invalid}}}]', http)
        with TemporaryDirectory() as directory, closing(CollectorDB(Path(directory) / "collector.sqlite")) as db:
            db.migrate()
            db.sync_scopes(config.scopes, 1)
            for scope in db.due_scopes(1):
                if scope["source_type"] != "e621":
                    continue
                http.responses.append(response_json({"posts": [e621_post(40)]}))
                result = await config.sources[scope["source_id"]].adapter.scan(scope["scope_key"], None, timeout_s=3)
                db.commit_scan(scope, result.occurrences, result.cursor, 100, 100, 1)
            self.assertEqual(db.pending_count(), 2)
            updated = parse_config(text.replace("id: one, type: e621, tags: [tag_a]",
                                                "id: one, type: e621, tags: [other]"), http)
            db.sync_scopes(updated.scopes, 2)
            self.assertEqual(db.status(2)["parked"], 1)
            job, = db.get_pending(2, ["one", "two"], 10)
            self.assertEqual(job["source_id"], "two")
