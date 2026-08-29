from datetime import datetime, timezone

import pytest

from app.bloom import BloomFilter
from app.events import ClickEvent, EventBus
from app.rate_limiter import MemoryRateLimiter
from app.storage import ShardedURLStore, URLRecord


def test_bloom_filter_accepts_inserted_keys_and_rejects_most_unknown_keys() -> None:
    bloom = BloomFilter(capacity=1_000, error_rate=0.001)
    bloom.add("known-code")
    assert bloom.might_contain("known-code")
    assert not bloom.might_contain("definitely-unknown")


@pytest.mark.asyncio
async def test_memory_rate_limiter_enforces_window() -> None:
    limiter = MemoryRateLimiter(limit=2, window_seconds=60)
    assert (await limiter.allow("client")).allowed
    assert (await limiter.allow("client")).allowed
    blocked = await limiter.allow("client")
    assert not blocked.allowed
    assert blocked.remaining == 0


@pytest.mark.asyncio
async def test_shard_router_is_deterministic_and_persists(tmp_path) -> None:
    store = ShardedURLStore(tmp_path, shard_count=4)
    await store.initialize()
    try:
        record = URLRecord(
            short_code="abc1234",
            original_url="https://example.com",
            created_at=datetime.now(timezone.utc),
            expires_at=None,
            metadata={"source": "test"},
        )
        await store.create(record)
        assert store.shard_for("abc1234") == store.shard_for("abc1234")
        assert await store.get("abc1234") == record
        assert await store.count() == 1
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_kafka_event_uses_short_code_as_partition_key() -> None:
    class FakeProducer:
        def __init__(self) -> None:
            self.args = ()
            self.kwargs = {}

        async def send_and_wait(self, *args, **kwargs) -> None:
            self.args = args
            self.kwargs = kwargs

    producer = FakeProducer()
    bus = EventBus(bootstrap_servers=None, topic="url-clicks")
    bus._producer = producer
    event = ClickEvent.create("code123", "visitor", "US", "direct", "pytest")
    await bus._send_to_kafka(event)

    assert producer.args == ("url-clicks",)
    assert producer.kwargs["key"] == b"code123"
    assert b'"short_code": "code123"' in producer.kwargs["value"]
