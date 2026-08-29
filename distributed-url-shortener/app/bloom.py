"""Bloom Filter for rejecting obviously missing short codes before database access."""

from __future__ import annotations

import hashlib
import math
from typing import Any


class BloomFilter:
    """Dependency-free Bloom Filter; false positives add a lookup but never hide existing values."""

    def __init__(self, capacity: int, error_rate: float) -> None:
        self.capacity = capacity
        self.error_rate = error_rate
        bit_count = max(8, int(-capacity * math.log(error_rate) / math.log(2) ** 2))
        self.bit_count = bit_count
        self.hash_count = max(1, int(bit_count / capacity * math.log(2)))
        self._bits = bytearray((bit_count + 7) // 8)

    def _positions(self, key: str):
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        first = int.from_bytes(digest[:8], "big")
        second = int.from_bytes(digest[8:16], "big") | 1
        for index in range(self.hash_count):
            yield (first + index * second) % self.bit_count

    def add(self, key: str) -> None:
        for position in self._positions(key):
            self._bits[position // 8] |= 1 << (position % 8)

    def might_contain(self, key: str) -> bool:
        return all(self._bits[position // 8] & (1 << (position % 8)) for position in self._positions(key))


class BloomFilterBackend:
    """Local Bloom Filter with optional Redis SETBIT sharing across replicas."""

    def __init__(self, capacity: int, error_rate: float, redis_url: str | None = None) -> None:
        self.local = BloomFilter(capacity, error_rate)
        self._redis_url = redis_url
        self._redis: Any | None = None
        self._key = "url-shortener:bloom"

    async def start(self) -> None:
        if not self._redis_url:
            return
        try:
            import redis.asyncio as redis

            self._redis = redis.from_url(self._redis_url)
            await self._redis.ping()
        except Exception:
            self._redis = None

    def add_local(self, key: str) -> None:
        self.local.add(key)

    async def add(self, key: str) -> None:
        self.local.add(key)
        if self._redis is None:
            return
        try:
            # Use the same double hashing as the local filter without requiring RedisBloom.
            for position in self.local._positions(key):
                await self._redis.setbit(self._key, position, 1)
        except Exception:
            pass

    async def might_contain(self, key: str) -> bool:
        if not self.local.might_contain(key):
            return False
        if self._redis is None:
            return True
        try:
            positions = self.local._positions(key)
            checks = [self._redis.getbit(self._key, position) for position in positions]
            return all(await _gather(checks))
        except Exception:
            return True

    async def close(self) -> None:
        if self._redis is not None:
            await self._redis.aclose()
            self._redis = None


async def _gather(awaitables: list[Any]) -> list[Any]:
    """Small compatibility helper that avoids another framework in the optional Redis path."""

    import asyncio

    return await asyncio.gather(*awaitables)
