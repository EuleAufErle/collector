import re
from pathlib import PurePosixPath
from urllib.parse import quote, unquote

from ..source import Occurrence, SourceError
from .fourchan import (
    Imageboard,
    _EXTENSION,
    _MEDIA_TYPES,
    _SAFE_INTEGER,
    _matches,
    _nonnegative_integer,
    _positive_integer,
    _post_text,
    _source_text,
)


_ORIGIN = "https://2ch.org"
_BOARD = re.compile(r"[a-z0-9]{1,16}")
_MD5 = re.compile(r"[0-9a-fA-F]{32}")


def _file_path(board, value):
    if not _matches(_BOARD, board) or not isinstance(value, str) or len(value) > 1024:
        return None
    prefix = f"/{board}/src/"
    if not value.startswith(prefix) or any(char in value for char in "?#"):
        return None
    parts = []
    for segment in value[len(prefix):].split("/"):
        try:
            segment = unquote(segment, errors="strict")
        except UnicodeDecodeError:
            return None
        if not segment or segment in {".", ".."} or not segment.isprintable() or any(c in segment for c in "/\\%"):
            return None
        parts.append(segment)
    extension = PurePosixPath(parts[-1]).suffix
    if not _matches(_EXTENSION, extension):
        return None
    try:
        return prefix + "/".join(quote(part, safe="") for part in parts), extension.lower()
    except UnicodeEncodeError:
        return None


def _attachment(board, thread_id, post, attachment):
    saved = _file_path(board, attachment.get("path")) if isinstance(attachment, dict) else None
    if saved is None:
        return None
    path, extension = saved
    post_id = post["num"]
    timestamp = post.get("timestamp")
    md5 = attachment.get("md5")
    md5 = md5.lower() if _matches(_MD5, md5) else None
    comment = _source_text(post.get("comment"))
    metadata = {"board": board, "thread": thread_id, "post": post_id, "path": path, "extension": extension}
    for key, value in (("md5", md5), ("subject", _source_text(post.get("subject"))), ("commentHtml", comment)):
        if value is not None:
            metadata[key] = value
    for key in ("width", "height", "size"):
        if _positive_integer(attachment.get(key)):
            metadata[key if key != "size" else "reportedSize"] = attachment[key]
    names = (_source_text(attachment.get(key)) for key in ("displayname", "fullname", "name"))
    name = next(filter(None, names), None)
    return Occurrence(
        external_key=f"{board}/{post_id}/{path}" + (f"#{md5}" if md5 else ""),
        locator={"board": board, "path": path},
        source_created_at=timestamp * 1000 if _positive_integer(timestamp) and timestamp * 1000 <= _SAFE_INTEGER else None,
        source_url=f"{_ORIGIN}/{board}/res/{thread_id}.html#{post_id}",
        original_name=name or unquote(path.rsplit("/", 1)[1]),
        text=_post_text(comment) if comment else None,
        metadata=metadata,
        # The Makaba size field is advisory. Use Content-Length when downloading.
        media_type=_MEDIA_TYPES.get(extension),
    )


class TwoCh(Imageboard):
    """Discover active Makaba threads and their multiple attachments per post."""

    namespace = "2ch"
    board_pattern = _BOARD
    op_fields = ("subject", "comment")
    op_timestamp = "timestamp"

    def _rate_limit(self, media):
        return "2ch:origin", 2_000

    def _listing_url(self, board):
        return f"{_ORIGIN}/{board}/catalog.json"

    def _listing_entries(self, document):
        entries = document.get("threads") if isinstance(document, dict) else None
        if not isinstance(entries, list):
            raise SourceError("2ch: invalid thread catalog")
        for entry in entries:
            if not isinstance(entry, dict) or not _positive_integer(entry.get("num")):
                raise SourceError("2ch: invalid catalog entry")
            count = entry.get("posts_count")
            if not _nonnegative_integer(count):
                raise SourceError("2ch: invalid catalog post count")
            revision = f"{entry.get('lasthit', 0)}:{count}:{entry.get('files_count', 0)}"
            yield entry["num"], revision, count, entry

    def _thread_url(self, board, thread_id):
        return f"{_ORIGIN}/{board}/res/{thread_id}.json"

    def _thread_posts(self, document, board, thread_id):
        threads = document.get("threads") if isinstance(document, dict) else None
        first = threads[0] if isinstance(threads, list) and threads else None
        posts = first.get("posts") if isinstance(first, dict) else None
        if not isinstance(posts, list) or not posts or not isinstance(posts[0], dict) or posts[0].get("num") != thread_id:
            raise SourceError(f"2ch: invalid post list for /{board}/{thread_id}")
        return posts

    def _thread_occurrences(self, document, posts, board, thread_id, last_post):
        new, old = [], []
        highest = last_post
        for post in posts:
            if not isinstance(post, dict) or not _positive_integer(post.get("num")):
                raise SourceError("2ch: invalid post number")
            number = post["num"]
            highest = max(highest, number)
            files = post.get("files") or []
            if not isinstance(files, list):
                raise SourceError("2ch: invalid attachment list")
            target = new if number > last_post else old
            for attachment in files:
                occurrence = _attachment(board, thread_id, post, attachment)
                if occurrence is not None:
                    target.append(occurrence)
        count = document.get("posts_count")
        return new + old, highest, count if _nonnegative_integer(count) else None

    def open_media(self, locator):
        saved = _file_path(locator.get("board"), locator.get("path")) if isinstance(locator, dict) else None
        if saved is None:
            raise SourceError("2ch: invalid saved attachment locator", kind="unavailable")
        path, extension = saved
        return self._open_attachment(_ORIGIN + path, extension)
