import io
import json
import sqlite3
import subprocess
import unittest
import zipfile
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

try:
    import httpx
    from PIL import Image
    from starlette.applications import Starlette
except ImportError as error:
    raise unittest.SkipTest("Install the web and test extras") from error

from blake3 import blake3

from collector.db import CollectorDB
from collector.source import ScopeConfig
from collector.web.catalog import Catalog
from collector.web.media import find_ffmpeg


class CatalogTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.database = self.root / "collector.sqlite"
        with closing(CollectorDB(self.database)) as db:
            db.migrate()
        app = Starlette(routes=Catalog(self.root).routes())
        self.client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://collector.test",
        ))

    def _media(self, body, media_type="image/png", filename="Фото.png", board="po", source_url=None):
        digest = blake3(body).hexdigest()
        key = f"blake3/{digest[:2]}/{digest}"
        path = self.root / "media" / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        with closing(sqlite3.connect(self.database)) as db, db:
            media_id = db.execute("""
                INSERT INTO media (blake3, storage_key, size, media_type, first_saved_at)
                VALUES (?, ?, ?, ?, 123)
            """, (digest, key, len(body), media_type)).lastrowid
            db.execute("""
                INSERT INTO media_occurrences (namespace, external_key, source_type, source_id, locator_json,
                    source_url, original_name, source_text, metadata_json, metadata_version, discovered_at, media_id)
                VALUES ('4chan', ?, '4chan', 'demo', '{}', ?, ?, 'Снимок', ?, 1, 123, ?)
            """, (digest, source_url, filename, json.dumps({"board": board, "thread": 42, "post": 43}), media_id))
        return media_id, path

    async def test_keyset_and_filters(self):
        first, _ = self._media(b"first")
        second, _ = self._media(b"second", "video/webm", "test.webm", "wg")
        page = (await self.client.get("/api/media", params={"limit": 1})).json()
        self.assertEqual([item["id"] for item in page["items"]], [second])
        page = (await self.client.get("/api/media", params={"limit": 1, "cursor": page["next_cursor"]})).json()
        self.assertEqual([item["id"] for item in page["items"]], [first])
        self.assertIsNone(page["next_cursor"])
        filters = {"board": "po", "kind": "image", "review": "new", "q": "сНимОК"}
        page = (await self.client.get("/api/media", params=filters)).json()
        self.assertEqual([item["id"] for item in page["items"]], [first])
        self.assertEqual((await self.client.get("/api/media", params={"cursor": "broken!"})).status_code, 400)

    async def test_mobile_order_filter_and_versioned_undo_to_unrated(self):
        first, _ = self._media(b"first image")
        second, _ = self._media(b"second file", media_type="application/octet-stream")
        third, _ = self._media(b"third video", media_type="video/webm")
        query = {"kind": "visual", "review": "new", "order": "oldest", "limit": 1}
        page = (await self.client.get("/api/media", params=query)).json()
        self.assertEqual([item["id"] for item in page["items"]], [first])
        page = (await self.client.get("/api/media", params={**query, "cursor": page["next_cursor"]})).json()
        self.assertEqual([item["id"] for item in page["items"]], [third])
        url = f"/api/media/{first}/review"
        vote = (await self.client.put(url, json={"is_relevant": False, "version": 0})).json()
        undone = (await self.client.put(url, json={"is_relevant": None, "version": vote["review_version"]})).json()
        self.assertIsNone(undone["is_relevant"])
        self.assertEqual(undone["review_version"], 2)
        self.assertIsNone(undone["history"][0]["is_relevant"])
        stale = await self.client.put(url, json={"is_relevant": True, "version": 1})
        self.assertEqual(stale.status_code, 409)
        page = (await self.client.get("/api/media", params=query)).json()
        self.assertEqual(page["items"][0]["id"], first)

    async def test_mobile_returns_titles_from_the_selected_thread(self):
        reply, _ = self._media(b"reply", board="po")
        opener, _ = self._media(b"opener", board="po")
        other, _ = self._media(b"other board", board="wg")
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("""UPDATE media_occurrences SET metadata_json = json_set(
                metadata_json, '$.post', 42, '$.subject', 'Бумажные модели') WHERE media_id = ?""", (opener,))
            db.execute("""UPDATE media_occurrences SET metadata_json = json_set(
                metadata_json, '$.threadTitle', 'Другая доска') WHERE media_id = ?""", (other,))
        page = (await self.client.get("/api/media", params={"kind": "visual"})).json()
        items = {item["id"]: item for item in page["items"]}
        self.assertEqual(items[reply]["thread"], 42)
        self.assertEqual(items[reply]["thread_title"], "Бумажные модели")
        self.assertEqual(items[other]["thread_title"], "Другая доска")
        detail = (await self.client.get(f"/api/media/{reply}")).json()
        self.assertEqual(detail["thread_title"], items[reply]["thread_title"])

    async def test_booru_gallery_filters_by_configured_source_and_exposes_artist_tags(self):
        first, _ = self._media(b"fixture one")
        second, _ = self._media(b"fixture two")
        with closing(sqlite3.connect(self.database)) as db, db:
            metadata = json.dumps({"post": 101, "tags": ["tag_a", "author_a"], "artists": ["author_a"]})
            db.executemany(
                "UPDATE media_occurrences SET source_type = 'e621', source_id = ?, metadata_json = ? WHERE media_id = ?",
                [("one", metadata, first), ("two", metadata, second)],
            )
        sources = (await self.client.get("/api/media/sources")).json()
        self.assertEqual({row["source_id"] for row in sources}, {"one", "two"})
        data = (await self.client.get("/api/media", params={"source_type": "e621", "source_id": "one", "q": "tag_a"})).json()
        item, = data["items"]
        self.assertEqual(item["id"], first)
        self.assertEqual(item["artist_tags"], ["author_a"])
        detail = (await self.client.get(f"/api/media/{first}")).json()
        self.assertEqual(detail["occurrences"][0]["tags"], ["tag_a", "author_a"])

    async def test_status_counts_unique_saved_media_and_separate_quota_percentages(self):
        relevant, _ = self._media(b"12345")
        irrelevant, _ = self._media(b"123456")
        unreviewed, _ = self._media(b"1234567")
        deleted, _ = self._media(b"12345678")
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("INSERT INTO retention_sources VALUES ('demo', 20, 8, 4, NULL)")
            db.execute("INSERT INTO retention_sources VALUES ('@manual', 28, 0, 4, NULL)")
            db.execute("UPDATE media SET owner_source_id = 'demo'")
            db.execute("UPDATE media SET owner_source_id = '@manual' WHERE id = ?", (unreviewed,))
            db.execute("UPDATE media SET retention_state = 'deleted' WHERE id = ?", (deleted,))
            db.execute("INSERT INTO retention_archives VALUES (1, 'demo', 'ready', 4, 1, 1)")
            db.execute("UPDATE media SET retention_state = 'archived', archive_id = 1 WHERE id = ?", (irrelevant,))
            db.executemany("INSERT INTO media_review VALUES (?, ?, 1, 1)",
                           [(relevant, 1), (irrelevant, 0), (deleted, 1)])
            db.execute("""INSERT INTO media_occurrences (
                namespace, external_key, source_type, source_id, locator_json, metadata_json,
                metadata_version, discovered_at, media_id
            ) VALUES ('2ch', 'duplicate', '2ch', '@manual', '{}', '{}', 1, 123, ?)""", (relevant,))

        status = (await self.client.get("/api/status")).json()
        rows = {row["source_id"]: row for row in status["retention"]}
        self.assertEqual(rows["demo"]["original_percent"], 25)
        self.assertEqual(rows["demo"]["archive_percent"], 50)
        self.assertEqual(rows["demo"]["review"]["relevant"], {"count": 1, "percent": 50})
        self.assertEqual(rows["@manual"]["review"]["unreviewed"], {"count": 1, "percent": 100})
        self.assertEqual(status["review"]["total"], 3)
        self.assertEqual(status["review"]["irrelevant"], {"count": 1, "percent": 33.3})

    async def test_bulk_actions_and_export_of_original_archived_and_deleted(self):
        first, _ = self._media(b"first")
        second, path = self._media(b"archived")
        third, deleted = self._media(b"deleted")
        payload = {"ids": [first, second, third], "action": "relevant"}
        response = await self.client.post("/api/media/batch", json=payload)
        self.assertEqual(response.json(), {"updated": 3, "skipped": 0})
        payload["action"] = "mark"
        self.assertEqual((await self.client.post("/api/media/batch", json=payload)).json()["updated"], 3)
        payload["action"] = "unmark"
        self.assertEqual((await self.client.post("/api/media/batch", json=payload)).json()["updated"], 3)
        preview = self.root / "archives" / "1.zip"
        preview.parent.mkdir()
        with zipfile.ZipFile(preview, "w") as archive:
            archive.write(path, path.name)
        path.unlink()
        deleted.unlink()
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("INSERT INTO retention_archives VALUES (1, 'demo', 'ready', 0, 1, 1)")
            db.execute("UPDATE media SET retention_state = 'archived', archive_id = 1 WHERE id = ?", (second,))
            db.execute("UPDATE media SET retention_state = 'deleted' WHERE id = ?", (third,))
        self.assertEqual((await self.client.get(f"/media/{second}/download")).content, b"archived")
        response = await self.client.post("/api/media/export", json={"ids": [first, second, third]})
        self.assertEqual(response.status_code, 200)
        export_id = response.headers["x-collector-export-id"]
        with zipfile.ZipFile(io.BytesIO(response.content)) as export:
            a, b, c = map(json.loads, export.read("manifest.jsonl").splitlines())
            self.assertEqual(json.loads(export.read("export.json"))["id"], export_id)
            self.assertTrue(a["is_relevant"])
            self.assertEqual(a["occurrences"][0]["metadata"]["board"], "po")
            self.assertEqual(export.read(a["file"]), b"first")
            self.assertEqual(export.read(b["file"]), b"archived")
            self.assertIsNone(c["file"])
        detail = (await self.client.get(f"/api/media/{second}")).json()
        self.assertEqual(len(detail["export_history"]), 2)
        self.assertIn(export_id, {item["export_id"] for item in detail["export_history"]})
        self.assertTrue(all(item["state"] == "delivered" and item["includes_file"] for item in detail["export_history"]))
        self.assertTrue(all(item["source_archive_id"] == 1 for item in detail["export_history"]))
        self.assertEqual((await self.client.head(f"/media/{second}/download")).status_code, 200)
        metadata_only, = (await self.client.get(f"/api/media/{third}")).json()["export_history"]
        self.assertFalse(metadata_only["includes_file"])
        with closing(CollectorDB(self.database)) as db, db._transaction():
            db._db.execute("DELETE FROM media_occurrences WHERE media_id = ?", (first,))
            db.threads.forget_media(first)
            self.assertIsNone(db._db.execute("SELECT media_id FROM export_media WHERE blake3 = ?",
                                             (a["blake3"],)).fetchone()[0])
        receipt, = (await self.client.get(f'/api/exports/{a["blake3"]}')).json()
        self.assertEqual(receipt["export_id"], export_id)

    async def test_partial_and_mismatched_downloads_are_not_confirmed(self):
        media_id, path = self._media(b"original bytes")
        url = f"/media/{media_id}/download"
        ranged = await self.client.get(url, headers={"Range": "bytes=0-3"})
        self.assertEqual(ranged.status_code, 206)
        self.assertEqual(ranged.content, b"orig")
        path.write_bytes(b"modified bytes")
        changed = await self.client.get(url)
        self.assertEqual(changed.status_code, 200)
        history = (await self.client.get(f"/api/media/{media_id}")).json()["export_history"]
        self.assertEqual(len(history), 2)
        self.assertTrue(all(entry["state"] == "unconfirmed" for entry in history))

    async def test_storage_filter_excludes_marked_and_restore_is_idempotent(self):
        marked, _ = self._media(b"marked")
        archived, _ = self._media(b"archived")
        active, _ = self._media(b"active")
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("UPDATE media SET deletion_requested_at = 1 WHERE id = ?", (marked,))
            db.execute("INSERT INTO retention_archives VALUES (1, 'demo', 'ready', 0, 1, 1)")
            db.execute("UPDATE media SET retention_state = 'archived', archive_id = 1 WHERE id = ?", (archived,))
            db.execute("UPDATE media_occurrences SET source_type = '2ch' WHERE media_id = ?", (active,))
        for query, expected in (("", [active]), ("?storage=marked", [marked]), ("?storage=archived", [archived]),
                                ("?board=po&source_type=4chan", []), ("?board=po&source_type=2ch", [active])):
            result = (await self.client.get("/api/media" + query)).json()
            self.assertEqual([item["id"] for item in result["items"]], expected)
        for _ in range(2):
            response = await self.client.post(f"/api/media/{archived}/restore")
            self.assertEqual(response.status_code, 202)
        item = (await self.client.get(f"/api/media/{archived}")).json()
        self.assertEqual(item["restore_state"], "pending")
        self.assertEqual((await self.client.post(f"/api/media/{active}/restore")).status_code, 409)

    async def test_thread_status_and_actions_are_scoped_to_board(self):
        po = ScopeConfig("demo", "po", "4chan", "4chan")
        wg = ScopeConfig("demo", "wg", "4chan", "4chan")
        with closing(CollectorDB(self.database)) as db:
            db.sync_scopes([po, wg], 1)
        first, _ = self._media(b"queued one", board="po")
        second, _ = self._media(b"queued two", board="wg")
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("""
                INSERT INTO download_jobs (occurrence_id, state, next_at, queued_at)
                SELECT id, 'waiting', 1, 1 FROM media_occurrences WHERE media_id IN (?, ?)
            """, (first, second))
        response = await self.client.post("/api/threads/4chan/po/42", json={"action": "pause"})
        self.assertEqual(response.status_code, 202)
        threads = (await self.client.get("/api/status")).json()["threads"]
        self.assertEqual({item["board"]: item["state"] for item in threads}, {"po": "paused", "wg": "active"})
        self.assertEqual((await self.client.post("/api/threads/2ch/po/42", json={"action": "purge"})).status_code, 409)
        self.assertEqual((await self.client.post("/api/threads/4chan/po/42", json={"action": "resume"})).json(),
                         {"state": "active"})
        with closing(CollectorDB(self.database)) as db:
            db.sync_scopes([wg], 2)
            job, = db.get_pending(2, ["demo"], 10)
            self.assertEqual(job["board"], "wg")
        status = (await self.client.get("/api/status")).json()
        self.assertEqual([scope["scopeKey"] for scope in status["scopes"]], ["wg"])
        self.assertEqual([item["board"] for item in status["threads"]], ["wg"])
        self.assertEqual(status["parked"], 1)

    async def test_video_preview_follows_video_decoder_and_reuses_cache(self):
        media_id, _ = self._media(b"\x1a\x45\xdf\xa3\x42\x82\x84webm", media_type="video/webm")
        catalog = Catalog(self.root, ffmpeg_path=Path("configured-ffmpeg"))

        def decode(_, path, format_name):
            self.assertEqual(format_name, "matroska")
            path.parent.mkdir(parents=True, exist_ok=True)
            Image.new("RGB", (4, 3), "blue").save(path, "WEBP")
            return path.stat()

        app = Starlette(routes=catalog.routes())
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://collector.test") as client:
            with patch.object(catalog.files, "_generate_video", side_effect=decode) as generator:
                url = f"/media/{media_id}/preview"
                first = await client.get(url)
                second = await client.get(url)
            self.assertEqual(first.headers["content-type"], "image/webp")
            self.assertEqual(first.content, second.content)
            self.assertEqual(generator.call_count, 1)

    async def test_ffmpeg_extracts_real_mp4_and_webm_previews(self):
        ffmpeg = find_ffmpeg()
        if ffmpeg is None:
            self.skipTest("FFmpeg is unavailable")
        catalog = Catalog(self.root, ffmpeg_path=ffmpeg)
        app = Starlette(routes=catalog.routes())
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://collector.test") as client:
            for extension, codec in (("mp4", "libx264"), ("webm", "libvpx")):
                with self.subTest(extension=extension):
                    clip = self.root / f"fixture.{extension}"
                    subprocess.run([
                        str(ffmpeg), "-v", "error", "-f", "lavfi", "-i", "color=c=blue:s=32x24:r=5:d=0.4",
                        "-c:v", codec, str(clip),
                    ], capture_output=True, check=True, timeout=15)
                    media_id, _ = self._media(clip.read_bytes(), f"video/{extension}", clip.name)
                    response = await client.get(f"/media/{media_id}/preview")
                    self.assertEqual(response.status_code, 200, response.text if response.status_code != 200 else "")
                    self.assertEqual(response.headers["content-type"], "image/webp")
                    with Image.open(io.BytesIO(response.content)) as rendered:
                        self.assertGreater(rendered.width, 0)

    async def test_reviews_and_tag_sessions_are_versioned(self):
        media, _ = self._media(b"file", source_url="javascript:alert(1)")
        detail_url = f"/api/media/{media}"
        detail = (await self.client.get(detail_url)).json()
        self.assertIsNone(detail["is_relevant"])
        self.assertIsNone(detail["occurrences"][0]["source_url"])
        changed = await self.client.put(f"{detail_url}/review", json={"is_relevant": False, "version": 0})
        self.assertEqual(changed.status_code, 200)
        self.assertIs(changed.json()["is_relevant"], False)
        self.assertEqual(changed.json()["review_version"], 1)
        stale = await self.client.put(f"{detail_url}/review", json={"is_relevant": True, "version": 0})
        self.assertEqual(stale.status_code, 409)

        first = (await self.client.put(f"{detail_url}/tags", json={"tags": ["синяя", "синяя"], "version": 0})).json()
        self.assertEqual(first["tags"], ["синяя"])
        self.assertEqual((await self.client.get("/api/media", params={"q": "СИНЯЯ"})).json()["items"][0]["id"], media)
        stale = await self.client.put(f"{detail_url}/tags", json={"tags": ["другая"], "version": 0})
        self.assertEqual(stale.status_code, 409)
        cleared = (await self.client.put(f"{detail_url}/tags", json={"tags": [], "version": first["tag_session_id"]})).json()
        self.assertEqual(cleared["tags"], [])
        self.assertIn(["синяя"], [event.get("tags") for event in cleared["history"]])
        self.assertEqual(len(cleared["history"]), 3)
        self.assertEqual((await self.client.get("/api/media", params={"q": "синяя"})).json()["items"], [])

    async def test_preview_range_and_unsafe_original(self):
        with Image.new("RGB", (420, 200), "blue") as original, io.BytesIO() as file:
            original.save(file, "PNG")
            body = file.getvalue()
        image, path = self._media(body)
        endpoint = f"/media/{image}"
        preview = await self.client.get(f"{endpoint}/preview")
        self.assertEqual(preview.status_code, 200)
        self.assertEqual(preview.headers["content-type"], "image/webp")
        with Image.open(io.BytesIO(preview.content)) as thumbnail:
            self.assertEqual(thumbnail.size, (384, 183))
        self.assertEqual((await self.client.head(f"{endpoint}/preview")).content, b"")
        self.assertTrue(any((self.root / "web-previews").glob("v1/*/*.webp")))
        self.assertEqual(path.read_bytes(), body)

        content = await self.client.get(f"{endpoint}/content", headers={"Range": "bytes=0-7"})
        self.assertEqual((content.status_code, content.content), (206, body[:8]))
        self.assertEqual(content.headers["x-content-type-options"], "nosniff")
        invalid = await self.client.get(f"{endpoint}/content", headers={"Range": "bytes=0-1,3-4"})
        self.assertEqual(invalid.status_code, 416)

        fake, _ = self._media(b"<script>alert(1)</script>", filename="../../test.html")
        self.assertEqual((await self.client.get(f"/media/{fake}/content")).status_code, 415)
        self.assertEqual((await self.client.get(f"/media/{fake}/preview")).status_code, 404)
        download = await self.client.get(f"/media/{fake}/download")
        self.assertEqual(download.headers["content-type"], "application/octet-stream")
        self.assertIn('attachment; filename="test.html.bin"', download.headers["content-disposition"])

    async def test_tampered_storage_key_is_rejected(self):
        media, _ = self._media(b"test")
        (self.root / "secret.txt").write_text("test", encoding="utf-8")
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("UPDATE media SET storage_key = '../secret.txt' WHERE id = ?", (media,))
        self.assertEqual((await self.client.get(f"/media/{media}/download")).status_code, 404)

    async def test_status_hides_raw_errors(self):
        self._media(b"status")
        raw_error = "private storage URL with a credential"
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("""
                INSERT INTO scan_scopes (source_id, scope_key, source_type, namespace, enabled, next_at, last_error)
                VALUES ('demo', 'po', '4chan', '4chan', 1, 1, ?)
            """, (raw_error,))
            db.execute("INSERT INTO namespace_pauses VALUES ('4chan', 9999999999999, ?)", (raw_error,))
            db.execute("INSERT INTO download_jobs (occurrence_id, state, next_at, queued_at, last_error) "
                       "VALUES (1, 'failed', 1, 1, ?)", (raw_error,))
        status = await self.client.get("/api/status")
        self.assertEqual(status.status_code, 200)
        self.assertEqual(status.json()["queue"]["failed"], 1)
        self.assertIsInstance(status.json()["freeBytes"], int)
        self.assertNotIn(raw_error, status.text)
        self.assertNotIn(str(self.root), status.text)


if __name__ == "__main__":
    unittest.main()
