from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from time import time_ns
from typing import Any, Protocol


def now_ms() -> int:
    return time_ns() // 1_000_000


class SourceError(Exception):
    def __init__(self, message: str, *, kind: str = 'retry', retry_after_ms: int | None = None):
        super().__init__(message)
        self.kind = kind
        self.retry_after_ms = retry_after_ms


def retry_after_ms(value: str | None, now_ms: int | None = None) -> int | None:
    if not value:
        return None
    try:
        if value.isascii() and value.isdecimal():
            return min(int(value) * 1000, 2**53 - 1)
        date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            return None
        current = time_ns() // 1_000_000 if now_ms is None else now_ms
        return max(0, int(date.timestamp() * 1000) - current)
    except (ValueError, OverflowError, OSError):
        return None


@dataclass(frozen=True)
class ScopeConfig:
    source_id: str
    scope_key: str
    source_type: str
    namespace: str
    start_at_ms: int | None = None


@dataclass(frozen=True)
class Occurrence:
    external_key: str
    locator: dict[str, Any]
    source_created_at: int | None = None
    source_url: str | None = None
    original_name: str | None = None
    text: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    size: int | None = None
    media_type: str | None = None
    metadata_version: int = 1


@dataclass
class ScanResult:
    occurrences: list[Occurrence]
    cursor: Any
    delay_ms: int | None = None
    warning: str | None = None


@dataclass
class MediaStream:
    stream: AsyncIterator[bytes]
    size: int | None = None
    media_type: str | None = None


class SourceAdapter(Protocol):
    namespace: str
    scopes: list[str]

    async def scan(self, scope_key: str, cursor: Any, *, timeout_s: float) -> ScanResult: ...

    def open_media(self, locator: dict[str, Any]) -> AbstractAsyncContextManager[MediaStream]: ...
