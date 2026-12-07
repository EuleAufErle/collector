import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from math import ceil
from time import monotonic
from urllib.parse import urlsplit

import aiohttp

from .source import SourceError


@dataclass
class _Rate:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    next_at: float = 0
    interval: float = 0


class HttpClient:
    def __init__(self, session: aiohttp.ClientSession):
        self._session = session
        self._rates: dict[str, _Rate] = {}
        self._pauses: dict[str, float] = {}

    def pause(self, key: str, delay_ms: int) -> None:
        if delay_ms > 0:
            self._pauses[key] = max(self._pauses.get(key, 0), monotonic() + delay_ms / 1000)

    def _check_pause(self, key: str) -> None:
        remaining_ms = ceil((self._pauses.get(key, 0) - monotonic()) * 1000)
        if remaining_ms > 0:
            raise SourceError('Source is waiting for its request cooldown', kind='paused', retry_after_ms=remaining_ms)

    @asynccontextmanager
    async def request(
        self, url: str, *, headers: dict[str, str] | None = None,
        rate_key: str | None = None, pause_key: str | None = None, min_interval_ms: int = 0,
    ) -> AsyncIterator[aiohttp.ClientResponse]:
        rate_key = rate_key or urlsplit(url).netloc
        pause_key = pause_key or rate_key
        if rate_key not in self._rates:
            self._rates[rate_key] = _Rate()
        rate = self._rates[rate_key]
        rate.interval = max(rate.interval, min_interval_ms / 1000)
        async with rate.lock:
            self._check_pause(pause_key)
            wait = rate.next_at - monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            self._check_pause(pause_key)
            rate.next_at = monotonic() + rate.interval

        try:
            async with self._session.get(url, headers=headers, allow_redirects=False) as response:
                yield response
        except aiohttp.ClientError as error:
            raise SourceError(str(error)) from error
