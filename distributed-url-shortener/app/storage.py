"""SQLite-sharded URL metadata storage."""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import aiosqlite


class StorageConflictError(RuntimeError):
    """The short code already exists."""


@dataclass(slots=True, frozen=True)
class URLRecord:
    """Immutable URL record used by the storage layer."""

    short_code: str
    original_url: str
    created_at: datetime
    expires_at: datetime | None
    metadata: dict[str, str]

    def to_dict(self) -> dict[str, object]:
        """Convert to a JSON-safe cache structure."""

        return {
            "short_code": self.short_code,
            "original_url": self.original_url,
            "created_at": self.created_at.isoformat(),
            "expires_at": self.expires_at.isoformat() if self.expires_at else None,
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, value: dict[str, object]) -> "URLRecord":
        """Restore a domain object from cached data."""

        created_at = datetime.fromisoformat(str(value["created_at"]))
        expires_raw = value.get("expires_at")
        expires_at = datetime.fromisoformat(str(expires_raw)) if expires_raw else None
        metadata = value.get("metadata") or {}
        return cls(
            short_code=str(value["short_code"]),
            original_url=str(value["original_url"]),
            created_at=created_at,
            expires_at=expires_at,
            metadata={str(k): str(v) for k, v in dict(metadata).items()},
        )


class ShardedURLStore:
    """Hash short codes to fixed SQLite shards; the boundary can migrate to MySQL/PostgreSQL."""

    def __init__(self, database_dir: Path, shard_count: int) -> None:
        self.database_dir = Path(database_dir)
        self.shard_count = shard_count
        self._connections: list[aiosqlite.Connection | None] = [None] * shard_count
        self._locks = [asyncio.Lock() for _ in range(shard_count)]

    def shard_for(self, short_code: str) -> int:
        """Use the first eight SHA-256 bytes for consistent routing across processes."""

        digest = hashlib.sha256(short_code.encode("utf-8")).digest()
        return int.from_bytes(digest[:8], "big") % self.shard_count

    async def initialize(self) -> None:
        """Create all shards and indexes."""

        self.database_dir.mkdir(parents=True, exist_ok=True)
        for index in range(self.shard_count):
            connection = await self._get_connection(index)
            await connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS urls (
                    short_code TEXT PRIMARY KEY,
                    original_url TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    expires_at TEXT,
                    metadata_json TEXT NOT NULL DEFAULT '{}'
                );
                CREATE INDEX IF NOT EXISTS idx_urls_expires_at ON urls(expires_at);
                """
            )
            await connection.commit()

    async def _get_connection(self, shard: int) -> aiosqlite.Connection:
        connection = self._connections[shard]
        if connection is None:
            connection = await aiosqlite.connect(self.database_dir / f"urls-{shard}.db")
            connection.row_factory = aiosqlite.Row
            await connection.execute("PRAGMA journal_mode=WAL")
            await connection.execute("PRAGMA synchronous=NORMAL")
            self._connections[shard] = connection
        return connection

    @staticmethod
    def _record_from_row(row: aiosqlite.Row) -> URLRecord:
        expires_raw = row["expires_at"]
        return URLRecord(
            short_code=row["short_code"],
            original_url=row["original_url"],
            created_at=datetime.fromisoformat(row["created_at"]),
            expires_at=datetime.fromisoformat(expires_raw) if expires_raw else None,
            metadata=json.loads(row["metadata_json"]),
        )

    async def create(self, record: URLRecord) -> None:
        """Insert a record and translate primary-key conflicts into a domain error."""

        shard = self.shard_for(record.short_code)
        connection = await self._get_connection(shard)
        async with self._locks[shard]:
            try:
                await connection.execute(
                    """
                    INSERT INTO urls(short_code, original_url, created_at, expires_at, metadata_json)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        record.short_code,
                        record.original_url,
                        record.created_at.isoformat(),
                        record.expires_at.isoformat() if record.expires_at else None,
                        json.dumps(record.metadata, ensure_ascii=False),
                    ),
                )
                await connection.commit()
            except aiosqlite.IntegrityError as exc:
                await connection.rollback()
                raise StorageConflictError(record.short_code) from exc

    async def get(self, short_code: str) -> URLRecord | None:
        """Read a URL through its routed shard."""

        shard = self.shard_for(short_code)
        connection = await self._get_connection(shard)
        cursor = await connection.execute(
            "SELECT short_code, original_url, created_at, expires_at, metadata_json FROM urls WHERE short_code = ?",
            (short_code,),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return self._record_from_row(row) if row else None

    async def list_short_codes(self) -> list[str]:
        """Scan primary keys at startup to rebuild the Bloom Filter."""

        result: list[str] = []
        for shard in range(self.shard_count):
            connection = await self._get_connection(shard)
            cursor = await connection.execute("SELECT short_code FROM urls")
            # The aiosqlite cursor is asynchronous and must be consumed row by row.
            async for row in cursor:
                result.append(row[0])
            await cursor.close()
        return result

    async def count(self) -> int:
        """Return the record count across shards for health checks and demos."""

        total = 0
        for shard in range(self.shard_count):
            connection = await self._get_connection(shard)
            cursor = await connection.execute("SELECT COUNT(*) FROM urls")
            row = await cursor.fetchone()
            await cursor.close()
            total += int(row[0])
        return total

    async def close(self) -> None:
        """Close all connections gracefully."""

        for index, connection in enumerate(self._connections):
            if connection is not None:
                await connection.close()
                self._connections[index] = None
