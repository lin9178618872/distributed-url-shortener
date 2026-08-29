"""Lightweight async load test for demonstrating the concurrent read path."""

from __future__ import annotations

import argparse
import asyncio
import time
from collections import Counter

import httpx


async def run(base_url: str, short_code: str, requests: int, concurrency: int) -> None:
    semaphore = asyncio.Semaphore(concurrency)
    statuses: Counter[int] = Counter()

    async with httpx.AsyncClient(base_url=base_url, follow_redirects=False, timeout=10) as client:
        async def one_request() -> None:
            async with semaphore:
                response = await client.get(f"/{short_code}")
                statuses[response.status_code] += 1

        started = time.perf_counter()
        await asyncio.gather(*(one_request() for _ in range(requests)))
        elapsed = time.perf_counter() - started

    print(f"requests={requests} concurrency={concurrency} elapsed={elapsed:.3f}s")
    print(f"throughput={requests / elapsed:.1f} req/s statuses={dict(statuses)}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark the URL shortener redirect path")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--short-code", required=True)
    parser.add_argument("--requests", type=int, default=1_000)
    parser.add_argument("--concurrency", type=int, default=100)
    args = parser.parse_args()
    asyncio.run(run(args.base_url, args.short_code, args.requests, args.concurrency))


if __name__ == "__main__":
    main()
