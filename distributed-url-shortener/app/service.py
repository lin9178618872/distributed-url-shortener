"""URL shortener service coordinating storage, cache, Bloom Filter, rate limiting, and events."""

from __future__ import annotations

import hashlib
import secrets
from datetime import datetime, timezone
from typing import Any

from fastapi import Request

from .bloom import BloomFilterBackend
from .cache import CacheBackend
from .config import Settings
from .events import ClickEvent, EventBus
from .models import CreateShortURLRequest
from .storage import ShardedURLStore, StorageConflictError, URLRecord


class AliasAlreadyExistsError(RuntimeError):
    """Custom alias conflict."""


class ExpirationInPastError(ValueError):
    """Expiration time is earlier than the current time."""


class URLService:
    """Encapsulate business rules so the API layer only translates protocols."""

    _ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

    def __init__(
        self,
        settings: Settings,
        store: ShardedURLStore,
        cache: CacheBackend,
        bloom: BloomFilterBackend,
        event_bus: EventBus,
    ) -> None:
        self.settings = settings
        self.store = store
        self.cache = cache
        self.bloom = bloom
        self.event_bus = event_bus
        self.created_count = 0
        self.redirect_count = 0
        self.cache_hits = 0
        self.cache_misses = 0
        self.bloom_rejects = 0

    @classmethod
    def _generate_code(cls, length: int) -> str:
        return "".join(secrets.choice(cls._ALPHABET) for _ in range(length))

    @staticmethod
    def _utc(value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    async def create(self, request: CreateShortURLRequest) -> URLRecord:
        """Create a record and retry the rare random short-code collision."""

        now = datetime.now(timezone.utc)
        expires_at = self._utc(request.expires_at)
        if expires_at is not None and expires_at <= now:
            raise ExpirationInPastError("expires_at must be in the future")

        if request.custom_alias:
            record = URLRecord(
                short_code=request.custom_alias,
                original_url=request.url,
                created_at=now,
                expires_at=expires_at,
                metadata=request.metadata,
            )
            try:
                await self.store.create(record)
            except StorageConflictError as exc:
                raise AliasAlreadyExistsError(request.custom_alias) from exc
        else:
            record = None
            for _ in range(8):
                candidate = URLRecord(
                    short_code=self._generate_code(self.settings.short_code_length),
                    original_url=request.url,
                    created_at=now,
                    expires_at=expires_at,
                    metadata=request.metadata,
                )
                try:
                    await self.store.create(candidate)
                    record = candidate
                    break
                except StorageConflictError:
                    continue
            if record is None:
                raise RuntimeError("could not allocate a unique short code")

        self.created_count += 1
        await self.bloom.add(record.short_code)
        await self.cache.set(self._cache_key(record.short_code), record.to_dict())
        return record

    async def resolve(self, short_code: str, *, count_redirect: bool = True) -> URLRecord | None:
        """Check the Bloom Filter and cache before reading the routed shard."""

        if not await self.bloom.might_contain(short_code):
            self.bloom_rejects += 1
            return None

        cached = await self.cache.get(self._cache_key(short_code))
        if cached is not None:
            self.cache_hits += 1
            record = URLRecord.from_dict(cached)
        else:
            self.cache_misses += 1
            record = await self.store.get(short_code)
            if record is not None:
                await self.cache.set(self._cache_key(short_code), record.to_dict())

        if record is None:
            return None
        if record.expires_at is not None and record.expires_at <= datetime.now(timezone.utc):
            await self.cache.delete(self._cache_key(short_code))
            return None
        if count_redirect:
            self.redirect_count += 1
        return record

    async def publish_click(self, short_code: str, request: Request) -> None:
        """Create an anonymous click event without storing the raw IP address."""

        client_ip = request.headers.get("x-forwarded-for", "")
        if "," in client_ip:
            client_ip = client_ip.split(",", 1)[0].strip()
        client_ip = client_ip or (request.client.host if request.client else "unknown")
        user_agent = request.headers.get("user-agent", "unknown")
        visitor_hash = hashlib.sha256(
            f"{self.settings.visitor_hash_salt}:{client_ip}:{user_agent}".encode("utf-8")
        ).hexdigest()
        event = ClickEvent.create(
            short_code=short_code,
            visitor_hash=visitor_hash,
            country=request.headers.get("x-country", "unknown"),
            referrer=request.headers.get("referer", "direct"),
            user_agent=user_agent,
        )
        await self.event_bus.publish(event)

    @staticmethod
    def _cache_key(short_code: str) -> str:
        return f"url:{short_code}"

    def stats(self) -> dict[str, int]:
        """Return non-sensitive process metrics for demos and interviews."""

        return {
            "created": self.created_count,
            "redirects": self.redirect_count,
            "cache_hits": self.cache_hits,
            "cache_misses": self.cache_misses,
            "bloom_rejects": self.bloom_rejects,
        }
