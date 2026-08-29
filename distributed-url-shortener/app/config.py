"""Application settings; external dependencies are enabled through environment variables."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Centralized runtime settings with defaults for infrastructure-free local execution."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="URL_SHORTENER_",
        extra="ignore",
    )

    app_name: str = "Distributed URL Shortener"
    environment: str = "local"
    base_url: str = "http://localhost:8000"
    database_dir: Path = Path("./data")
    shard_count: int = Field(default=4, ge=1, le=64)
    short_code_length: int = Field(default=7, ge=5, le=32)

    # Empty dependency URLs select in-process implementations for demos and tests.
    redis_url: str | None = None
    kafka_bootstrap_servers: str | None = None
    kafka_topic: str = "url-clicks"
    clickhouse_url: str | None = None

    cache_ttl_seconds: int = Field(default=300, ge=1)
    rate_limit_requests: int = Field(default=120, ge=1)
    rate_limit_window_seconds: int = Field(default=60, ge=1)
    bloom_capacity: int = Field(default=100_000, ge=1_000)
    bloom_error_rate: float = Field(default=0.001, gt=0, lt=1)
    analytics_queue_size: int = Field(default=10_000, ge=100)
    analytics_worker_enabled: bool = True
    visitor_hash_salt: str = "local-demo-salt"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return process-wide settings; tests can pass a constructed Settings to create_app."""

    return Settings()
