"""Click analytics aggregation with an in-memory demo and ClickHouse backend."""

from __future__ import annotations

import asyncio
from collections import Counter, defaultdict
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

from .events import ClickEvent


class InMemoryAnalytics:
    """Local aggregator used when ClickHouse is unavailable."""

    def __init__(self) -> None:
        self._clicks: Counter[str] = Counter()
        self._visitors: defaultdict[str, set[str]] = defaultdict(set)
        self._countries: defaultdict[str, Counter[str]] = defaultdict(Counter)
        self._referrers: defaultdict[str, Counter[str]] = defaultdict(Counter)
        self._lock = asyncio.Lock()

    async def record(self, event: ClickEvent) -> None:
        async with self._lock:
            self._clicks[event.short_code] += 1
            self._visitors[event.short_code].add(event.visitor_hash)
            self._countries[event.short_code][event.country] += 1
            self._referrers[event.short_code][event.referrer] += 1

    async def snapshot(self, short_code: str) -> dict[str, Any]:
        async with self._lock:
            return {
                "short_code": short_code,
                "clicks": self._clicks[short_code],
                "unique_visitors": len(self._visitors[short_code]),
                "top_countries": [
                    {"name": key, "clicks": count}
                    for key, count in self._countries[short_code].most_common(10)
                ],
                "top_referrers": [
                    {"name": key, "clicks": count}
                    for key, count in self._referrers[short_code].most_common(10)
                ],
                "generated_at": datetime.now(timezone.utc),
            }


class ClickHouseAnalytics:
    """ClickHouse adapter; synchronous SDK calls run in a thread pool."""

    def __init__(self, url: str) -> None:
        self.url = url
        self._client: Any | None = None

    def _connection_options(self) -> dict[str, Any]:
        """Convert the environment URL into stable clickhouse-connect options."""

        parsed = urlparse(self.url if "://" in self.url else f"http://{self.url}")
        secure = parsed.scheme in {"https", "clickhouses"}
        options: dict[str, Any] = {
            "host": parsed.hostname or "localhost",
            "port": parsed.port or (8443 if secure else 8123),
            "secure": secure,
        }
        if parsed.username:
            options["username"] = parsed.username
        if parsed.password:
            options["password"] = parsed.password
        if parsed.path and parsed.path != "/":
            options["database"] = parsed.path.lstrip("/")
        return options

    async def start(self) -> None:
        try:
            import clickhouse_connect

            self._client = await asyncio.to_thread(clickhouse_connect.get_client, **self._connection_options())
            await asyncio.to_thread(
                self._client.command,
                """
                CREATE TABLE IF NOT EXISTS url_clicks (
                    event_id String,
                    short_code String,
                    occurred_at DateTime64(3, 'UTC'),
                    visitor_hash String,
                    country LowCardinality(String),
                    referrer String,
                    user_agent String
                ) ENGINE = MergeTree ORDER BY (short_code, occurred_at)
                """,
            )
        except Exception:
            self._client = None

    async def record(self, event: ClickEvent) -> None:
        if self._client is None:
            return
        await asyncio.to_thread(
            self._client.insert,
            "url_clicks",
            [
                [
                    event.event_id,
                    event.short_code,
                    event.occurred_at,
                    event.visitor_hash,
                    event.country,
                    event.referrer,
                    event.user_agent,
                ]
            ],
            column_names=[
                "event_id",
                "short_code",
                "occurred_at",
                "visitor_hash",
                "country",
                "referrer",
                "user_agent",
            ],
        )

    async def snapshot(self, short_code: str) -> dict[str, Any] | None:
        if self._client is None:
            return None
        try:
            result = await asyncio.to_thread(
                self._client.query,
                """
                SELECT count(), uniqExact(visitor_hash)
                FROM url_clicks WHERE short_code = {short_code:String}
                """,
                parameters={"short_code": short_code},
            )
            clicks, visitors = result.result_rows[0]
            return {
                "short_code": short_code,
                "clicks": int(clicks),
                "unique_visitors": int(visitors),
                "top_countries": [],
                "top_referrers": [],
                "generated_at": datetime.now(timezone.utc),
            }
        except Exception:
            return None

    async def close(self) -> None:
        if self._client is not None:
            await asyncio.to_thread(self._client.close)
            self._client = None


class AnalyticsService:
    """Maintain a low-latency memory view alongside optional ClickHouse persistence."""

    def __init__(self, clickhouse_url: str | None) -> None:
        self.memory = InMemoryAnalytics()
        self.clickhouse = ClickHouseAnalytics(clickhouse_url) if clickhouse_url else None

    async def start(self) -> None:
        if self.clickhouse is not None:
            await self.clickhouse.start()

    async def record(self, event: ClickEvent) -> None:
        await self.memory.record(event)
        if self.clickhouse is not None:
            try:
                await self.clickhouse.record(event)
            except Exception:
                # Keep the in-memory view when ClickHouse fails; Kafka can replay the event.
                pass

    async def snapshot(self, short_code: str) -> dict[str, Any]:
        # The memory view is immediate; use persisted ClickHouse totals when available.
        memory_snapshot = await self.memory.snapshot(short_code)
        if self.clickhouse is None:
            return memory_snapshot
        persisted_snapshot = await self.clickhouse.snapshot(short_code)
        if persisted_snapshot is None:
            return memory_snapshot
        # Keep top dimensions in memory to avoid two extra GROUP BY queries per API request.
        persisted_snapshot["top_countries"] = memory_snapshot["top_countries"]
        persisted_snapshot["top_referrers"] = memory_snapshot["top_referrers"]
        return persisted_snapshot

    async def close(self) -> None:
        if self.clickhouse is not None:
            await self.clickhouse.close()
