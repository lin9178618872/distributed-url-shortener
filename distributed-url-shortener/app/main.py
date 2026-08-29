"""FastAPI entry point and HTTP routes."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import AsyncIterator

from fastapi import Depends, FastAPI, HTTPException, Request, Response, status
from fastapi.responses import RedirectResponse

from .analytics import AnalyticsService
from .bloom import BloomFilterBackend
from .cache import CacheBackend
from .config import Settings, get_settings
from .events import AnalyticsWorker, EventBus
from .models import (
    AnalyticsResponse,
    CreateShortURLRequest,
    HealthResponse,
    ShortURLResponse,
)
from .rate_limiter import RateLimiter
from .service import AliasAlreadyExistsError, ExpirationInPastError, URLService
from .storage import ShardedURLStore


@dataclass(slots=True)
class AppContainer:
    """Application component bundle stored in app.state for routes and tests."""

    settings: Settings
    store: ShardedURLStore
    cache: CacheBackend
    bloom: BloomFilterBackend
    rate_limiter: RateLimiter
    event_bus: EventBus
    analytics: AnalyticsService
    service: URLService
    worker: AnalyticsWorker | None
    ready: bool = False


def _client_key(request: Request) -> str:
    """Prefer the proxy-provided client address so users do not share one rate bucket."""

    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",", 1)[0].strip()
    return request.client.host if request.client else "unknown"


async def enforce_rate_limit(request: Request) -> None:
    """Apply one rate-limiting policy to write, redirect, and analytics endpoints."""

    container: AppContainer = request.app.state.container
    result = await container.rate_limiter.allow(f"{_client_key(request)}:{request.url.path}")
    if not result.allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="rate limit exceeded",
            headers={
                "Retry-After": str(result.retry_after),
                "X-RateLimit-Remaining": str(result.remaining),
            },
        )
    request.state.rate_limit = result


@asynccontextmanager
async def _lifespan(app: FastAPI, settings: Settings) -> AsyncIterator[None]:
    store = ShardedURLStore(settings.database_dir, settings.shard_count)
    cache = CacheBackend(settings.redis_url, settings.cache_ttl_seconds)
    bloom = BloomFilterBackend(settings.bloom_capacity, settings.bloom_error_rate, settings.redis_url)
    limiter = RateLimiter(settings.rate_limit_requests, settings.rate_limit_window_seconds, settings.redis_url)
    event_bus = EventBus(settings.kafka_bootstrap_servers, settings.kafka_topic, settings.analytics_queue_size)
    analytics = AnalyticsService(settings.clickhouse_url)

    await store.initialize()
    await cache.start()
    await bloom.start()
    for short_code in await store.list_short_codes():
        bloom.add_local(short_code)
    await limiter.start()
    await event_bus.start()
    await analytics.start()

    service = URLService(settings, store, cache, bloom, event_bus)
    worker = AnalyticsWorker(event_bus, analytics) if settings.analytics_worker_enabled else None
    if worker is not None:
        await worker.start()
    container = AppContainer(settings, store, cache, bloom, limiter, event_bus, analytics, service, worker, True)
    app.state.container = container
    try:
        yield
    finally:
        if worker is not None:
            await worker.stop()
        await analytics.close()
        await event_bus.close()
        await limiter.close()
        await bloom.close()
        await cache.close()
        await store.close()
        container.ready = False


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create an app instance; explicit Settings isolate the test database."""

    current_settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with _lifespan(app, current_settings):
            yield

    app = FastAPI(
        title=current_settings.app_name,
        version="0.1.0",
        description="High-concurrency URL shortener designed for system design interviews",
        lifespan=lifespan,
    )

    @app.get("/", include_in_schema=False)
    async def root() -> dict[str, str]:
        return {"service": current_settings.app_name, "docs": "/docs"}

    @app.get("/healthz", response_model=HealthResponse, tags=["ops"])
    async def healthz(request: Request) -> HealthResponse:
        container: AppContainer = request.app.state.container
        return HealthResponse(
            status="ok",
            environment=container.settings.environment,
            shards=container.settings.shard_count,
            cache="redis+memory" if container.cache._redis is not None else "memory",
            event_bus="kafka+local" if container.event_bus._producer is not None else "local",
        )

    @app.get("/readyz", tags=["ops"])
    async def readyz(request: Request) -> dict[str, str]:
        container: AppContainer = request.app.state.container
        if not container.ready:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="starting")
        return {"status": "ready"}

    @app.post(
        "/api/v1/urls",
        response_model=ShortURLResponse,
        status_code=status.HTTP_201_CREATED,
        dependencies=[Depends(enforce_rate_limit)],
        tags=["urls"],
    )
    async def create_url(payload: CreateShortURLRequest, request: Request) -> ShortURLResponse:
        service: URLService = request.app.state.container.service
        try:
            record = await service.create(payload)
        except AliasAlreadyExistsError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="custom alias already exists") from exc
        except ExpirationInPastError as exc:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)) from exc
        return ShortURLResponse(
            short_code=record.short_code,
            short_url=f"{current_settings.base_url.rstrip('/')}/{record.short_code}",
            original_url=record.original_url,
            created_at=record.created_at,
            expires_at=record.expires_at,
        )

    @app.get(
        "/api/v1/urls/{short_code}/analytics",
        response_model=AnalyticsResponse,
        dependencies=[Depends(enforce_rate_limit)],
        tags=["analytics"],
    )
    async def analytics(short_code: str, request: Request) -> AnalyticsResponse:
        container: AppContainer = request.app.state.container
        record = await container.service.resolve(short_code, count_redirect=False)
        if record is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="short code not found")
        snapshot = await container.analytics.snapshot(short_code)
        return AnalyticsResponse(**snapshot)

    @app.get("/api/v1/stats", tags=["ops"], dependencies=[Depends(enforce_rate_limit)])
    async def stats(request: Request) -> dict[str, object]:
        container: AppContainer = request.app.state.container
        return {**container.service.stats(), "dropped_events": container.event_bus.dropped_events}

    @app.get("/{short_code}", include_in_schema=False, dependencies=[Depends(enforce_rate_limit)])
    async def redirect(short_code: str, request: Request) -> Response:
        service: URLService = request.app.state.container.service
        record = await service.resolve(short_code)
        if record is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="short code not found")
        await service.publish_click(short_code, request)
        return RedirectResponse(
            url=record.original_url,
            status_code=status.HTTP_307_TEMPORARY_REDIRECT,
            headers={"Cache-Control": "private, max-age=0"},
        )

    return app


app = create_app()
