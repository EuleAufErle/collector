import asyncio
import copy
import json
import re
from dataclasses import replace
from contextlib import asynccontextmanager
from html.parser import HTMLParser

from ..source import MediaStream, Occurrence, ScanResult, SourceError, now_ms, retry_after_ms


_API = "https://a.4cdn.org"
_MEDIA = "https://i.4cdn.org"
_BOARD = re.compile(r"[a-z0-9]{1,8}")
_EXTENSION = re.compile(r"\.[a-z0-9]{1,12}", re.IGNORECASE | re.ASCII)
_SURROGATE = re.compile(r"[\uD800-\uDFFF]")
_MAX_JSON_BYTES = 8 * 1024 * 1024
_CHUNK_BYTES = 64 * 1024
_THREAD_INTERVAL_MS = 10_000
_EPOCH = "Thu, 01 Jan 1970 00:00:00 GMT"
_SAFE_INTEGER = 2**53 - 1
_MEDIA_TYPES = {
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".png": "image/png",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".avif": "image/avif",
    ".webm": "video/webm",
    ".mp4": "video/mp4",
    ".pdf": "application/pdf",
    ".swf": "application/x-shockwave-flash",
}
_ENTITIES = {"amp": "&", "lt": "<", "gt": ">", "quot": '"', "apos": "'", "nbsp": " "}


def _positive_integer(value):
    return type(value) is int and 0 < value <= _SAFE_INTEGER


def _nonnegative_integer(value):
    return type(value) is int and 0 <= value <= _SAFE_INTEGER


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _source_text(value):
    # Escaped lone surrogates can survive JSON decoding but cannot be stored as UTF-8 text.
    return _SURROGATE.sub("\uFFFD", value) if isinstance(value, str) else None


def _post_text(raw):
    text = re.sub(r"<br\s*/?>", "\n", raw, flags=re.IGNORECASE)
    text = re.sub(r"<[^>]*>", "", text)

    def entity(match):
        name = match[1].lower()
        if not name.startswith("#"):
            return _ENTITIES.get(name, match[0])
        digits = name[2:] if name.startswith("#x") else name[1:]
        digits = digits.lstrip("0")
        if not digits or len(digits) > 7:
            return match[0]
        code_point = int(digits, 16 if name.startswith("#x") else 10)
        if code_point > 0x10FFFF or 0xD800 <= code_point <= 0xDFFF:
            return match[0]
        return chr(code_point)

    return re.sub(r"&(#x[0-9a-f]+|#[0-9]+|[a-z]+);", entity, text, flags=re.IGNORECASE)


class _VisiblePostText(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.hidden = None

    def handle_starttag(self, tag, attrs):
        if tag in {"script", "style"}:
            self.hidden = tag
        elif tag == "br" and self.hidden is None:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag == self.hidden:
            self.hidden = None

    def handle_data(self, data):
        if self.hidden is None:
            self.parts.append(data)


def _visible_post_text(raw):
    if "<" not in raw and "&" not in raw:
        return raw
    parser = _VisiblePostText()
    try:
        parser.feed(raw)
        parser.close()
    except AssertionError as error:
        raise SourceError("Invalid post HTML") from error
    return "".join(parser.parts)


def _header(response, name):
    return response.headers.get(name) or response.headers.get(name.lower())


def _content_length(response):
    value = _header(response, "Content-Length")
    return int(value) if value and re.fullmatch(r"[0-9]{1,16}", value) else None


async def _read_body(response, source):
    if response.content is None or (_content_length(response) or 0) > _MAX_JSON_BYTES:
        raise SourceError(f"{source}: missing or oversized response")
    raw = bytearray()
    async for chunk in response.content.iter_chunked(_CHUNK_BYTES):
        if len(raw) + len(chunk) > _MAX_JSON_BYTES:
            raise SourceError(f"{source}: oversized response")
        raw.extend(chunk)
    return raw


async def _read_json(response, source, *, empty_list=False):
    raw = await _read_body(response, source)
    if not raw and empty_list:
        return []
    try:
        return json.loads(raw)
    except (ValueError, RecursionError) as error:
        raise SourceError(f"{source}: invalid JSON response") from error


def _read_listing(document):
    if not isinstance(document, list):
        raise SourceError("4chan: invalid thread list")
    for page in document:
        if not isinstance(page, dict) or not isinstance(page.get("threads"), list):
            raise SourceError("4chan: invalid thread list")
        for entry in page["threads"]:
            if (
                not isinstance(entry, dict)
                or not _positive_integer(entry.get("no"))
                or not _positive_integer(entry.get("last_modified"))
                or not _nonnegative_integer(entry.get("replies"))
            ):
                raise SourceError("4chan: invalid thread list entry")
            yield entry


def _occurrence(board, thread_id, post):
    post_id = post["no"]
    attachment_id = post.get("tim")
    extension = post.get("ext")
    created_at = post.get("time")
    if (
        not _positive_integer(attachment_id)
        or not _matches(_EXTENSION, extension)
        or not _positive_integer(created_at)
        or created_at * 1000 > _SAFE_INTEGER
    ):
        raise SourceError(f"4chan: invalid attachment on post {post_id}")

    comment = _source_text(post.get("com"))
    filename = _source_text(post.get("filename"))
    width = post.get("w")
    height = post.get("h")
    metadata = {
        "board": board,
        "thread": thread_id,
        "post": post_id,
        "attachmentId": attachment_id,
        "extension": extension,
        "spoiler": type(post.get("spoiler")) is int and post["spoiler"] == 1,
    }
    for key, value in (("md5", _source_text(post.get("md5"))),
                       ("subject", _source_text(post.get("sub"))), ("commentHtml", comment)):
        if value is not None:
            metadata[key] = value
    for key, value in (("width", width), ("height", height)):
        if _positive_integer(value):
            metadata[key] = value

    size = post.get("fsize")
    return Occurrence(
        external_key=f"{board}/{post_id}/{attachment_id}",
        locator={"board": board, "attachmentId": attachment_id, "extension": extension},
        source_created_at=created_at * 1000,
        source_url=f"https://boards.4chan.org/{board}/thread/{thread_id}#p{post_id}",
        original_name=filename + extension if filename is not None else None,
        text=_post_text(comment) if comment is not None else None,
        metadata=metadata,
        size=size if _positive_integer(size) else None,
        media_type=_MEDIA_TYPES.get(extension.lower()),
    )


def _read_posts(document, board, thread_id):
    posts = document.get("posts") if isinstance(document, dict) else None
    if not isinstance(posts, list) or not posts or not isinstance(posts[0], dict) or posts[0].get("no") != thread_id:
        raise SourceError(f"4chan: invalid post list for /{board}/{thread_id}")
    return posts


def _read_occurrences(posts, board, thread_id, last_post):
    new, old = [], []
    max_post = last_post
    for post in posts:
        if not isinstance(post, dict) or not _positive_integer(post.get("no")):
            raise SourceError("4chan: invalid post number")
        max_post = max(max_post, post["no"])
        if post.get("filedeleted") or (post.get("tim") is None and post.get("ext") is None):
            continue
        # Changed snapshots can add or update media on already-seen posts.
        target = new if post["no"] > last_post else old
        target.append(_occurrence(board, thread_id, post))
    return new + old, max_post, posts[0].get("replies")


def _conditional_headers(validators, full=False):
    validators = validators or {}
    modified = validators.get("lastModified") if not full else None
    headers = {"If-Modified-Since": modified or _EPOCH}
    if not full and validators.get("etag"):
        headers["If-None-Match"] = validators["etag"]
    return headers


def _validators(response):
    return {"lastModified": _header(response, "Last-Modified"), "etag": _header(response, "ETag")}


def _thread_due(thread):
    checked_at = thread.get("checkedAt")
    interval_due = 0 if checked_at is None else checked_at + _THREAD_INTERVAL_MS
    return max(interval_due, thread.get("retryAt", 0))


def _next_thread(threads, excluded):
    candidates = (thread for thread in threads.values() if thread["id"] not in excluded
                  and thread["revision"] != thread.get("completedRevision"))
    return min(candidates, key=lambda thread: (_thread_due(thread), thread["id"]), default=None)


class Imageboard:
    """Schedule one catalog or thread request per scan, with durable cursors."""

    board_pattern = _BOARD
    op_fields = ("sub", "com")
    op_timestamp = "time"

    def __init__(self, options, http, now=now_ms):
        boards = options.get("boards")
        if not isinstance(boards, list) or not boards or not all(_matches(self.board_pattern, board) for board in boards):
            raise ValueError(f"{self.namespace}: boards must contain one or more lowercase board names")
        include = options.get("thread_include", [])
        if not isinstance(include, list) or not all(
            isinstance(term, str) and term.strip() and not _SURROGATE.search(term) for term in include
        ):
            raise ValueError(f"{self.namespace}: thread_include must be a list of non-empty strings")
        self.scopes = list(dict.fromkeys(boards))
        self._thread_include = sorted({term.strip().casefold() for term in include})
        self._start_at = options.get("start_at_ms")
        self._poll_interval_ms = options.get("poll_interval_ms", 120_000)
        self._http = http
        self._now = now

    def _includes_op(self, post):
        if not self._thread_include:
            return True
        for key in self.op_fields:
            value = _source_text(post.get(key))
            if value:
                text = _visible_post_text(value).casefold()
                if any(term in text for term in self._thread_include):
                    return True
        return False

    def _with_title(self, opener, occurrences):
        created_at = self._thread_created_at(opener)
        metadata = {"threadCreatedAt": created_at} if created_at else {}
        for key in self.op_fields:
            text = _source_text(opener.get(key))
            title = " ".join(_visible_post_text(text).split())[:120] if text else ""
            if title:
                metadata["threadTitle"] = title
                break
        return [replace(item, metadata={**item.metadata, **metadata}) for item in occurrences] if metadata else occurrences

    def _thread_created_at(self, opener):
        timestamp = opener.get(self.op_timestamp)
        return timestamp * 1000 if _positive_integer(timestamp) and timestamp <= _SAFE_INTEGER // 1000 else None

    @asynccontextmanager
    async def _response(self, url, *, headers, media=False):
        rate_key, min_interval = self._rate_limit(media)
        async with self._http.request(
            url,
            headers=headers,
            rate_key=rate_key,
            pause_key=self.namespace,
            min_interval_ms=min_interval,
        ) as response:
            if response.status == 200 or (not media and response.status == 304):
                yield response
                return
            message = f"{self.namespace}: HTTP {response.status} for {url}"
            if response.status == 403:
                self._http.pause(self.namespace, 3_600_000)
                raise SourceError(message, kind="blocked")
            if response.status == 429:
                delay = retry_after_ms(_header(response, "Retry-After"), self._now())
                cooldown = 60_000 if delay is None else max(1_000, delay)
                self._http.pause(self.namespace, cooldown)
                raise SourceError(message, retry_after_ms=cooldown)
            if response.status in (404, 410):
                raise SourceError(message, kind="unavailable")
            raise SourceError(message)

    async def _read_board(self, board, state, timeout_s):
        url = self._listing_url(board)
        headers = _conditional_headers(state.get("listValidators"))
        async with asyncio.timeout(timeout_s), self._response(url, headers=headers) as response:
            if response.status == 200:
                entries = self._listing_entries(await _read_json(response, self.namespace))
                current_threads = {}
                for number, revision, replies, entry in entries:
                    if not self._includes_op(entry):
                        continue
                    created_at = self._thread_created_at(entry)
                    if self._start_at is not None and created_at is not None and created_at < self._start_at:
                        continue
                    thread_id = str(number)
                    prior = state["threads"].get(thread_id, {})
                    current = {**prior, "id": number, "revision": revision, "replies": replies}
                    if prior.get("revision") != revision:
                        for key in ("retryAt", "failures", "error"):
                            current.pop(key, None)
                    current_threads[thread_id] = current
                state["threads"] = current_threads
                state["listValidators"] = _validators(response)
            elif state.get("listValidators") is None:
                raise SourceError(f"{self.namespace}: received 304 without a saved thread list")
        state["nextListAt"] = self._now() + self._poll_interval_ms

    async def _read_thread(self, board, thread, timeout_s):
        url = self._thread_url(board, thread['id'])
        headers = _conditional_headers(thread.get("validators"), thread.get("requestFull", False))
        try:
            async with asyncio.timeout(timeout_s), self._response(url, headers=headers) as response:
                thread["checkedAt"] = self._now()
                if response.status == 304:
                    if thread.get("requestFull"):
                        raise SourceError(f"{self.namespace}: unchanged response to full thread request")
                    # The list may advance before the CDN serves the updated snapshot.
                    thread["requestFull"] = True
                    return []
                document = await _read_json(response, self.namespace)
                posts = self._thread_posts(document, board, thread["id"])
                if self._start_at is not None:
                    created_at = self._thread_created_at(posts[0])
                    if created_at is None:
                        raise SourceError(f"{self.namespace}: missing thread creation date")
                    if created_at < self._start_at:
                        thread["completedRevision"] = thread["revision"]
                        thread.pop("error", None)
                        return []
                if not self._includes_op(posts[0]):
                    # Catalog and thread snapshots can update at different times.
                    thread["requestFull"] = True
                    raise SourceError(f"{self.namespace}: opener for /{board}/{thread['id']} differs from the catalog")
                occurrences, last_post, replies = self._thread_occurrences(
                    document, posts, board, thread["id"], thread.get("lastPost", 0)
                )
                occurrences = self._with_title(posts[0], occurrences)
                snapshot_lags = _nonnegative_integer(replies) and replies < thread["replies"]
                thread["validators"] = _validators(response)
                thread["lastPost"] = last_post
                thread["requestFull"] = snapshot_lags
                if not snapshot_lags:
                    thread["completedRevision"] = thread["revision"]
                for key in ("retryAt", "failures", "error"):
                    thread.pop(key, None)
                return occurrences
        except (SourceError, OSError) as error:
            if isinstance(error, SourceError):
                if error.kind == "blocked":
                    raise
                if error.retry_after_ms is not None:
                    raise SourceError(
                        str(error),
                        kind=error.kind,
                        retry_after_ms=max(_THREAD_INTERVAL_MS, error.retry_after_ms),
                    ) from error
            thread["checkedAt"] = self._now()
            thread["failures"] = thread.get("failures", 0) + 1
            thread["retryAt"] = thread["checkedAt"] + min(300_000, 10_000 * 2 ** min(thread["failures"], 5))
            thread["error"] = str(error) or type(error).__name__
            return []

    async def thread_exists(self, board, thread_id, *, timeout_s):
        if not _matches(self.board_pattern, board) or not _positive_integer(thread_id):
            raise ValueError(f"{self.namespace}: invalid thread probe")
        try:
            async with asyncio.timeout(timeout_s), self._response(self._thread_url(board, thread_id), headers={}):
                return True
        except SourceError as error:
            if error.kind == "unavailable":
                return False
            raise

    async def scan_thread(self, board, thread_id, cursor, *, timeout_s):
        if not _matches(self.board_pattern, board) or not _positive_integer(thread_id):
            raise ValueError(f"{self.namespace}: invalid thread")
        cursor = cursor or {}
        headers = _conditional_headers(cursor.get("validators"))
        async with asyncio.timeout(timeout_s), self._response(self._thread_url(board, thread_id), headers=headers) as response:
            if response.status == 304:
                return ScanResult([], cursor)
            document = await _read_json(response, self.namespace)
            posts = self._thread_posts(document, board, thread_id)
            occurrences, last_post, _ = self._thread_occurrences(
                document, posts, board, thread_id, cursor.get("lastPost", 0),
            )
            return ScanResult(self._with_title(posts[0], occurrences),
                              {"lastPost": last_post, "validators": _validators(response)})

    async def scan(self, scope_key, cursor, *, timeout_s=None, excluded_threads=()):
        if scope_key not in self.scopes:
            raise ValueError(f"{self.namespace}: unknown scope {scope_key}")
        if (cursor is not None and cursor.get("threadInclude", []) == self._thread_include
                and cursor.get("startAt") == self._start_at):
            state = copy.deepcopy(cursor)
        else:
            state = {"nextListAt": 0, "threads": {}}
            if self._thread_include:
                state["threadInclude"] = self._thread_include.copy()
            if self._start_at is not None:
                state["startAt"] = self._start_at
        thread = _next_thread(state["threads"], excluded_threads)
        now = self._now()
        thread_is_due = thread is not None and _thread_due(thread) <= now
        occurrences = []
        if state["nextListAt"] <= now and (not thread_is_due or state.get("lastAction") != "list"):
            await self._read_board(scope_key, state, timeout_s)
            state["lastAction"] = "list"
        elif thread_is_due:
            occurrences = await self._read_thread(scope_key, thread, timeout_s)
            state["lastAction"] = "thread"

        next_at = state["nextListAt"]
        thread = _next_thread(state["threads"], excluded_threads)
        if thread is not None:
            next_at = min(next_at, _thread_due(thread))
        warning = next((item["error"] for item in state["threads"].values() if item.get("error")), None)
        return ScanResult(occurrences, state, delay_ms=max(0, next_at - self._now()), warning=warning)

    @asynccontextmanager
    async def _open_attachment(self, url, extension):
        async with self._response(url, headers={"Accept-Encoding": "identity"}, media=True) as response:
            media_type = (_header(response, "Content-Type") or "").split(";", 1)[0].strip().lower()
            if response.content is None or media_type in ("text/html", "application/json"):
                raise SourceError(f"{self.namespace}: response did not contain a media stream")
            encoding = _header(response, "Content-Encoding")
            size = _content_length(response) if not encoding or encoding.lower() == "identity" else None
            if not media_type or media_type == "application/octet-stream":
                media_type = _MEDIA_TYPES.get(extension.lower(), media_type)
            yield MediaStream(response.content.iter_chunked(_CHUNK_BYTES), size=size or None, media_type=media_type or None)


class FourChan(Imageboard):
    """Discover current 4chan threads and open original attachment streams."""

    namespace = "4chan"
    _thread_posts = staticmethod(_read_posts)

    def _rate_limit(self, media):
        return ("4chan:media", 2_000) if media else ("4chan:api", 1_000)

    def _listing_url(self, board):
        listing = "catalog.json" if self._thread_include or self._start_at is not None else "threads.json"
        return f"{_API}/{board}/{listing}"

    def _listing_entries(self, document):
        for entry in _read_listing(document):
            yield entry["no"], f"{entry['last_modified']}:{entry['replies']}", entry["replies"], entry

    def _thread_url(self, board, thread_id):
        return f"{_API}/{board}/thread/{thread_id}.json"

    def _thread_occurrences(self, document, posts, board, thread_id, last_post):
        return _read_occurrences(posts, board, thread_id, last_post)

    def open_media(self, locator):
        locator = locator if isinstance(locator, dict) else {}
        board = locator.get("board")
        attachment_id = locator.get("attachmentId")
        extension = locator.get("extension")
        if not _matches(_BOARD, board) or not _positive_integer(attachment_id) or not _matches(_EXTENSION, extension):
            raise SourceError("4chan: invalid saved attachment locator", kind="unavailable")
        return self._open_attachment(f"{_MEDIA}/{board}/{attachment_id}{extension}", extension)
