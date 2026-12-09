import asyncio
import json
import os
import re
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import PurePosixPath
from urllib.parse import unquote, urlencode, urlsplit
from xml.etree import ElementTree

from ..source import MediaStream, Occurrence, ScanResult, SourceError, retry_after_ms
from .fourchan import _CHUNK_BYTES, _MEDIA_TYPES, _content_length, _header, _positive_integer, _read_body, _read_json


_FILE_TYPES = {ext: mime for ext, mime in _MEDIA_TYPES.items() if mime.startswith(("image/", "video/"))}
_USER_AGENT = "MediaCollector/0.1 (personal media collector)"
_UTC_EPOCH = date(1970, 1, 1)


def _tags(options, field):
    values = options.get(field, [])
    if not isinstance(values, list) or not all(
        isinstance(value, str) and value.isprintable() and value
        and not any(char.isspace() or char in ":*\"" for char in value)
        and not value.startswith(("-", "~")) and value not in {"(", ")"}
        for value in values
    ):
        raise ValueError(f"{options['id']}.{field} must list exact tags (use underscores for spaces)")
    return frozenset(value.casefold() for value in values)


def _search_group(values, *, prefix_or):
    terms = sorted(values)
    if len(terms) < 2:
        return terms
    alternatives = " ".join(f"~{term}" for term in terms) if prefix_or else " ~ ".join(terms)
    return ["(", alternatives, ")"]


def _strings(values):
    if isinstance(values, list):
        return {value.casefold() for value in values if isinstance(value, str) and value.isprintable() and value}
    return set()


def _creation_ms(value):
    if _positive_integer(value):
        return value * 1000 if value <= (2**53 - 1) // 1000 else None
    if not isinstance(value, str):
        return None
    try:
        try:
            stamp = datetime.fromisoformat(value)
        except ValueError:
            stamp = datetime.strptime(value, "%a %b %d %H:%M:%S %z %Y")
        stamp = stamp if stamp.tzinfo else stamp.replace(tzinfo=UTC)
        return int(stamp.timestamp() * 1000)
    except (ValueError, OverflowError, OSError):
        return None


class Booru:
    page_size = 100
    request_interval_ms = 600
    empty_list = False
    prefix_or = True
    filter_version = 2

    def __init__(self, options, http):
        self._source_id = options["id"]
        self._tags = _tags(options, "tags")
        self._artists = _tags(options, "artists")
        if not (self._tags or self._artists):
            raise ValueError(f"{self._source_id} requires at least one tag or artist")
        self._start_at = options.get("start_at_ms")
        self._terms = [*_search_group(self._tags, prefix_or=self.prefix_or),
                       *_search_group(self._artists, prefix_or=self.prefix_or)]
        scope = json.dumps([sorted(self._tags), sorted(self._artists), self._start_at], ensure_ascii=False)
        self.scopes = [f"{self._source_id}:{sha256(scope.encode()).hexdigest()[:20]}"]
        self._http = http

    @asynccontextmanager
    async def _response(self, url, *, headers=None):
        try:
            async with self._http.request(
                url, headers={"User-Agent": _USER_AGENT, **(headers or {})},
                rate_key=self.namespace, pause_key=self.namespace, min_interval_ms=self.request_interval_ms,
            ) as response:
                if response.status == 200:
                    yield response
                    return
                if response.status in (429, 503):
                    delay = retry_after_ms(_header(response, "Retry-After"))
                    delay = max(1_000, delay) if delay is not None else 60_000
                    self._http.pause(self.namespace, delay)
                    raise SourceError(f"HTTP {response.status}", retry_after_ms=delay)
                kind = {401: "blocked", 403: "blocked", 404: "unavailable", 410: "unavailable"}.get(response.status, "retry")
                if kind == "blocked":
                    self._http.pause(self.namespace, 3_600_000)
                raise SourceError(f"HTTP {response.status}", kind=kind)
        except SourceError as error:
            # Transport exceptions can contain the Rule34 query with its API key.
            message = str(error)
            if not re.fullmatch(r"HTTP [1-5][0-9]{2}", message):
                message = "request unavailable" if error.kind != "paused" else "rate limit cooldown"
            raise SourceError(f"{self.namespace}: {message}", kind=error.kind,
                              retry_after_ms=error.retry_after_ms) from None

    def _media_location(self, url):
        if not isinstance(url, str) or not url.isprintable() or "\\" in url or any(char.isspace() for char in url):
            return None
        try:
            parsed = urlsplit(url)
            if (parsed.scheme != "https" or parsed.port not in (None, 443) or parsed.username is not None
                    or parsed.password is not None or parsed.fragment or not self._media_host(parsed.hostname or "")):
                return None
        except ValueError:
            return None
        path = PurePosixPath(unquote(parsed.path))
        extension = path.suffix.lower()
        return (path.name, _FILE_TYPES[extension]) if path.name.isprintable() and extension in _FILE_TYPES else None

    @asynccontextmanager
    async def open_media(self, locator):
        url = locator.get("url") if isinstance(locator, dict) else None
        location = self._media_location(url)
        if location is None:
            raise SourceError(f"{self.namespace}: invalid saved media URL", kind="unavailable")
        async with self._response(url, headers={"Accept-Encoding": "identity"}) as response:
            declared = (_header(response, "Content-Type") or "").partition(";")[0].strip().lower()
            if response.content is None or (declared and declared != "application/octet-stream"
                                            and not declared.startswith(("image/", "video/"))):
                raise SourceError(f"{self.namespace}: expected a media response")
            encoding = _header(response, "Content-Encoding")
            size = _content_length(response) if not encoding or encoding.lower() == "identity" else None
            yield MediaStream(response.content.iter_chunked(_CHUNK_BYTES), size=size, media_type=location[1])

    async def scan(self, scope_key, cursor, *, timeout_s):
        if scope_key not in self.scopes:
            raise ValueError(f"{self.namespace}: unknown search scope")
        baseline = cursor is None and self._start_at is None
        last_id = cursor["lastId"] if cursor is not None else 0
        # Keep existing queue entries. A dated search must revisit pages scanned with the narrower filter.
        if (self._start_at is not None and max(len(self._tags), len(self._artists)) > 1
                and cursor is not None and cursor.get("filterVersion") != self.filter_version):
            last_id = 0
        limit = 1 if baseline else self.page_size
        url = self._search_url(last_id, limit, baseline)
        async with asyncio.timeout(timeout_s):
            async with self._response(url, headers={"Accept": "application/json"}) as response:
                posts = self._post_list(await _read_json(response, self.namespace, empty_list=self.empty_list))
            if not isinstance(posts, list) or len(posts) > limit or not all(
                isinstance(post, dict) and _positive_integer(post.get("id")) for post in posts
            ):
                raise SourceError(f"{self.namespace}: unexpected post list")
            if baseline:
                return ScanResult([], {"lastId": posts[0]["id"] if posts else 0,
                                       "filterVersion": self.filter_version})
            ids = [post["id"] for post in posts]
            if ids != sorted(set(ids)) or (ids and ids[0] <= last_id):
                raise SourceError(f"{self.namespace}: post ID pagination did not advance in order")

            results = []
            missing_date = 0
            missing_artists = 0
            page_dates = None
            for post in posts:
                tags, artists, file_url, size = self._post_fields(post)
                if self._tags and self._tags.isdisjoint(tags):
                    continue
                if self._artists and (artists is None or self._artists.isdisjoint(artists)):
                    missing_artists += int(artists is None)
                    continue
                if (media := self._media_location(file_url)) is None:
                    continue
                created_at = _creation_ms(post.get("created_at"))
                if self._start_at is not None:
                    if created_at is None:
                        if page_dates is None:
                            page_dates = await self._page_dates(last_id, limit)
                        created_at = page_dates.get(post["id"])
                    if created_at is None:
                        missing_date += 1
                        continue
                    if created_at < self._start_at:
                        continue
                post_id = post["id"]
                results.append(Occurrence(
                    external_key=f"{self._source_id}/{post_id}", locator={"url": file_url},
                    source_created_at=created_at, source_url=self._post_url(post_id),
                    original_name=media[0], size=size if _positive_integer(size) else None, media_type=media[1],
                    metadata={"post": post_id, "tags": sorted(tags), "artists": sorted(artists or ()),
                              "searchScope": scope_key},
                ))
        warning = None
        if missing_artists or missing_date:
            warning = (f"{self.namespace}: skipped posts without creation dates ({missing_date}) "
                       f"or artist categories ({missing_artists})")
        return ScanResult(results, {"lastId": ids[-1] if ids else last_id, "filterVersion": self.filter_version},
                          delay_ms=0 if len(posts) == limit else None, warning=warning)

    async def _page_dates(self, last_id, limit):
        return {}


class E621(Booru):
    namespace = "e621"

    def __init__(self, options, http):
        super().__init__(options, http)
        extra = 2 + int(self._start_at is not None)
        if len(self._tags) + len(self._artists) + extra > 40:
            raise ValueError(f"{self._source_id}: e621 supports at most {40 - extra} configured tags and artists")
        self._date_term = None
        if self._start_at is not None:
            day = _UTC_EPOCH + timedelta(milliseconds=self._start_at)
            # Leave room for the server's calendar boundary, then check the exact UTC timestamp locally.
            earlier = date.fromordinal(max(1, day.toordinal() - 1))
            self._date_term = f"date:>={earlier.isoformat()}"

    def _search_url(self, last_id, limit, baseline):
        terms = self._terms.copy()
        if self._date_term:
            terms.append(self._date_term)
        terms.append("order:id_desc" if baseline else "order:id")
        if not baseline:
            terms.append(f"id:>{last_id}")
        return "https://e621.net/posts.json?" + urlencode({"limit": limit, "mode": "extended", "tags": " ".join(terms)})

    @staticmethod
    def _post_list(document):
        return document.get("posts") if isinstance(document, dict) else document

    @staticmethod
    def _post_fields(post):
        labels = post.get("tags")
        if isinstance(labels, dict):
            tags = set().union(*(_strings(values) for values in labels.values()))
            artists = _strings(labels["artist"]) if isinstance(labels.get("artist"), list) else None
        else:
            tags, artists = _strings(labels), None
        files = post.get("files")
        if isinstance(files, dict):
            original, meta = files.get("original"), files.get("meta")
            return (tags, artists, original.get("url") if isinstance(original, dict) else None,
                    meta.get("size") if isinstance(meta, dict) else None)
        legacy = post.get("file")
        return (tags, artists, legacy.get("url") if isinstance(legacy, dict) else None,
                legacy.get("size") if isinstance(legacy, dict) else None)

    @staticmethod
    def _media_host(host):
        return host in {"e621.net", "static.e621.net", "static1.e621.net", "static2.e621.net"}

    @staticmethod
    def _post_url(post_id):
        return f"https://e621.net/posts/{post_id}"


class Rule34(Booru):
    namespace = "rule34"
    request_interval_ms = 1_100
    empty_list = True
    prefix_or = False

    def __init__(self, options, http):
        super().__init__(options, http)
        self._user_id = options.get("user_id")
        self._key_env = options.get("api_key_env", "RULE34_API_KEY")
        if not _positive_integer(self._user_id):
            raise ValueError(f"{self._source_id}.user_id must be a positive Rule34 account ID")
        if not isinstance(self._key_env, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]{0,127}", self._key_env):
            raise ValueError(f"{self._source_id}.api_key_env must name an environment variable")

    def _search_url(self, last_id, limit, baseline, *, as_xml=False):
        key = os.environ.get(self._key_env)
        if not key or not key.isascii() or len(key) > 256 or any(not char.isprintable() or char.isspace() for char in key):
            raise SourceError(f"rule34: set {self._key_env} to a valid API key")
        terms = [*self._terms, "sort:id:desc" if baseline else "sort:id:asc"]
        if not baseline:
            terms.append(f"id:>{last_id}")
        query = {
            "page": "dapi", "s": "post", "q": "index",
            "limit": limit, "pid": 0, "tags": " ".join(terms), "user_id": self._user_id, "api_key": key,
        }
        if not as_xml:
            query.update(json=1, fields="tag_info")
        return "https://api.rule34.xxx/index.php?" + urlencode(query)

    @staticmethod
    def _post_list(document):
        return document

    @staticmethod
    def _post_fields(post):
        tags = _strings(post["tags"].split()) if isinstance(post.get("tags"), str) else set()
        info = post.get("tag_info")
        artists = None
        if isinstance(info, list):
            artists = _strings([entry.get("tag") for entry in info if isinstance(entry, dict)
                                and entry.get("type") in ("artist", 1)])
        return tags, artists, post.get("file_url"), post.get("file_size")

    @staticmethod
    def _media_host(host):
        return host == "rule34.xxx" or host.endswith(".rule34.xxx")

    @staticmethod
    def _post_url(post_id):
        return f"https://rule34.xxx/index.php?page=post&s=view&id={post_id}"

    async def _page_dates(self, last_id, limit):
        url = self._search_url(last_id, limit, False, as_xml=True)
        async with self._response(url, headers={"Accept": "application/xml"}) as response:
            body = await _read_body(response, self.namespace)
        try:
            document = body.decode("utf-8-sig")
            if "<!DOCTYPE" in document:
                raise ElementTree.ParseError
            posts = ElementTree.fromstring(document)
        except (UnicodeError, ElementTree.ParseError):
            raise SourceError("rule34: invalid post XML") from None
        if posts.tag != "posts" or posts.get("success") == "false":
            raise SourceError("rule34: post XML search failed")
        return {int(post_id): _creation_ms(post.get("created_at")) for post in posts.findall("post")
                if (post_id := post.get("id", "")).isascii() and post_id.isdecimal() and len(post_id) <= 16}
