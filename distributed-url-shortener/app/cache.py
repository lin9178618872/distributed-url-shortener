"""Two-level cache: process-local LRU plus optional Redis."""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from typing import Any


class MemoryCache:
    """Simple TTL-aware LRU used as the Redis fallback."""

    def __init__(self, max_items: int = 10_000) -> None:
        self.max_items = max_items
        self._items: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
        self._lock = asyncio.Lock()

    async def get(self, key: str) -> dict[str, Any] | None:
        async with self._lock:
            item = self._items.get(key)
            if item is None:
                return None
            expires_at, value = item
            if expires_at <= time.monotonic():
                self._items.pop(key, None)
                return None
            self._items.move_to_end(key)
            return dict(value)

    async def set(self, key: str, value: dict[str, Any], ttl_seconds: int) -> None:
        async with self._lock:
            self._items[key] = (time.monotonic() + ttl_seconds, dict(value))
            self._items.move_to_end(key)
            while len(self._items) > self.max_items:
                self._items.popitem(last=False)

    async def delete(self, key: str) -> None:
        async with self._lock:
            self._items.pop(key, None)


class CacheBackend:
    """Redis-first cache facade with an in-memory fallback."""

    def __init__(self, redis_url: str | None, ttl_seconds: int) -> None:
        self.ttl_seconds = ttl_seconds
        self.memory = MemoryCache()
        self._redis: Any | None = None
        self._redis_url = redis_url

    async def start(self) -> None:
        """Create the Redis client on demand while keeping local startup dependency-free."""

        if not self._redis_url:
            return
        try:
            import redis.asyncio as redis

            self._redis = redis.from_url(self._redis_url, decode_responses=True)
            await self._redis.ping()
        except Exception:
            # Redis is an acceleration layer; fall back to memory instead of blocking storage.
            self._redis = None

    async def get(self, key: str) -> dict[str, Any] | None:
        value = await self.memory.get(key)
        if value is not None:
            return value
        if self._redis is None:
            return None
        try:
            import json

            raw = await self._redis.get(key)
            if raw is None:
                return None
            value = json.loads(raw)
            await self.memory.set(key, value, self.ttl_seconds)
            return value
        except Exception:
            return None

    async def set(self, key: str, value: dict[str, Any]) -> None:
        await self.memory.set(key, value, self.ttl_seconds)
        if self._redis is None:
            return
        try:
            import json

            await self._redis.set(key, json.dumps(value, ensure_ascii=False), ex=self.ttl_seconds)
        except Exception:
            pass

    async def delete(self, key: str) -> None:
        await self.memory.delete(key)
        if self._redis is not None:
            try:
                await self._redis.delete(key)
            except Exception:
                pass

    async def close(self) -> None:
        if self._redis is not None:
            await self._redis.aclose()
            self._redis = None
