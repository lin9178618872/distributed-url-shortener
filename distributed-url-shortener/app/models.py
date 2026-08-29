"""HTTP request, response, and domain models."""

from datetime import datetime
from typing import Any
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, Field, field_validator


class CreateShortURLRequest(BaseModel):
    """Create-short-URL request."""

    model_config = ConfigDict(str_strip_whitespace=True)

    url: str = Field(min_length=8, max_length=8_192)
    expires_at: datetime | None = None
    custom_alias: str | None = Field(default=None, min_length=3, max_length=64)
    metadata: dict[str, str] = Field(default_factory=dict, max_length=16)

    @field_validator("url")
    @classmethod
    def validate_http_url(cls, value: str) -> str:
        """Restrict URLs to HTTP(S) so the service cannot redirect arbitrary protocols."""

        parsed = urlparse(value)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("url must be an absolute http(s) URL")
        return value

    @field_validator("custom_alias")
    @classmethod
    def validate_alias(cls, value: str | None) -> str | None:
        """Allow only URL-safe alias characters to avoid route ambiguity."""

        allowed = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_")
        if value is not None and any(character not in allowed for character in value):
            raise ValueError("custom_alias may contain only letters, numbers, '-' and '_'")
        return value


class ShortURLResponse(BaseModel):
    """Create-short-URL response."""

    short_code: str
    short_url: str
    original_url: str
    created_at: datetime
    expires_at: datetime | None = None


class AnalyticsResponse(BaseModel):
    """Aggregated short-URL analytics response."""

    short_code: str
    clicks: int
    unique_visitors: int
    top_countries: list[dict[str, Any]]
    top_referrers: list[dict[str, Any]]
    generated_at: datetime


class HealthResponse(BaseModel):
    """Health-check response."""

    status: str
    environment: str
    shards: int
    cache: str
    event_bus: str
