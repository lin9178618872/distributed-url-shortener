"""Fixed-window rate limiter with Lua-atomic Redis INCR/EXPIRE operations."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True, frozen=True)
class RateLimitResult:
    """Rate-limit decision result."""

    allowed: bool
    remaining: int
    retry_after: int


class MemoryRateLimiter:
    """Single-process fixed-window fallback used when Redis is unavailable."""

    def __init__(self, limit: int, window_seconds: int) -> None:
        self.limit = limit
        self.window_seconds = window_seconds
        self._windows: dict[str, tuple[float, int]] = {}
        self._lock = asyncio.Lock()

    async def allow(self, key: str) -> RateLimitResult:
        now = time.monotonic()
        async with self._lock:
            start, count = self._windows.get(key, (now, 0))
            if now - start >= self.window_seconds:
                start, count = now, 0
            count += 1
            self._windows[key] = (start, count)
            remaining = max(0, self.limit - count)
            retry_after = max(1, int(self.window_seconds - (now - start)))
            return RateLimitResult(count <= self.limit, remaining, retry_after)


class RateLimiter:
    """Distributed Redis rate limiting with a local fallback."""

    _LUA = """
    local current = redis.call('INCR', KEYS[1])
    if current == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
    local ttl = redis.call('TTL', KEYS[1])
    return {current, ttl}
    """

    def __init__(self, limit: int, window_seconds: int, redis_url: str | None = None) -> None:
        self.limit = limit
        self.window_seconds = window_seconds
        self._redis_url = redis_url
        self._redis: Any | None = None
        self._script: Any | None = None
        self._memory = MemoryRateLimiter(limit, window_seconds)

    async def start(self) -> None:
        if not self._redis_url:
            return
        try:
            import redis.asyncio as redis

            self._redis = redis.from_url(self._redis_url)
            await self._redis.ping()
            self._script = self._redis.register_script(self._LUA)
        except Exception:
            self._redis = None
            self._script = None

    async def allow(self, key: str) -> RateLimitResult:
        if self._script is not None:
            try:
                count, ttl = await self._script(
                    keys=[f"url-shortener:rate:{key}"],
                    args=[self.window_seconds],
                )
                count, ttl = int(count), max(1, int(ttl))
                return RateLimitResult(count <= self.limit, max(0, self.limit - count), ttl)
            except Exception:
                # Keep limiting during network jitter instead of failing open.
                pass
        return await self._memory.allow(key)

    async def close(self) -> None:
        if self._redis is not None:
            await self._redis.aclose()
            self._redis = None
            self._script = None
