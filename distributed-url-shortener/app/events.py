"""Click event bus: a local queue for demos and Kafka for production scale."""

from __future__ import annotations

import asyncio
import contextlib
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4


@dataclass(slots=True, frozen=True)
class ClickEvent:
    """Normalized click event written to Kafka and ClickHouse."""

    event_id: str
    short_code: str
    occurred_at: datetime
    visitor_hash: str
    country: str
    referrer: str
    user_agent: str

    @classmethod
    def create(
        cls,
        short_code: str,
        visitor_hash: str,
        country: str,
        referrer: str,
        user_agent: str,
    ) -> "ClickEvent":
        return cls(
            event_id=str(uuid4()),
            short_code=short_code,
            occurred_at=datetime.now(timezone.utc),
            visitor_hash=visitor_hash,
            country=country or "unknown",
            referrer=referrer or "direct",
            user_agent=user_agent[:512],
        )

    def to_json(self) -> str:
        payload = asdict(self)
        payload["occurred_at"] = self.occurred_at.isoformat()
        return json.dumps(payload, ensure_ascii=False)


class EventBus:
    """Bounded queue plus optional Kafka producer; publishing does not require Kafka."""

    def __init__(self, bootstrap_servers: str | None, topic: str, queue_size: int = 10_000) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.queue: asyncio.Queue[ClickEvent] = asyncio.Queue(maxsize=queue_size)
        self._producer: Any | None = None
        self._send_tasks: set[asyncio.Task[Any]] = set()
        self.dropped_events = 0

    async def start(self) -> None:
        if not self.bootstrap_servers:
            return
        try:
            from aiokafka import AIOKafkaProducer

            producer = AIOKafkaProducer(bootstrap_servers=self.bootstrap_servers)
            await producer.start()
            self._producer = producer
        except Exception:
            # Allow URL writes while Kafka is unavailable; a restart can reconnect later.
            self._producer = None

    async def publish(self, event: ClickEvent) -> None:
        try:
            self.queue.put_nowait(event)
        except asyncio.QueueFull:
            self.dropped_events += 1
        if self._producer is not None:
            task = asyncio.create_task(self._send_to_kafka(event))
            self._send_tasks.add(task)
            task.add_done_callback(self._send_tasks.discard)

    async def _send_to_kafka(self, event: ClickEvent) -> None:
        try:
            await self._producer.send_and_wait(
                self.topic,
                # Use the short code as the key so one link stays ordered in one partition.
                value=event.to_json().encode("utf-8"),
                key=event.short_code.encode("utf-8"),
            )
        except Exception:
            # Kafka failures do not affect the local analytics worker; production retries handle them.
            pass

    async def next_event(self) -> ClickEvent:
        return await self.queue.get()

    async def close(self) -> None:
        if self._send_tasks:
            await asyncio.gather(*self._send_tasks, return_exceptions=True)
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None


class AnalyticsWorker:
    """Consume the queue in the background and write to analytics storage."""

    def __init__(self, bus: EventBus, analytics: Any) -> None:
        self.bus = bus
        self.analytics = analytics
        self._stop = asyncio.Event()
        self._task: asyncio.Task[Any] | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="analytics-worker")

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                event = await asyncio.wait_for(self.bus.next_event(), timeout=0.5)
            except TimeoutError:
                continue
            await self.analytics.record(event)

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
