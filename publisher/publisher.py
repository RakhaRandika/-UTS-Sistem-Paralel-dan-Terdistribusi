from __future__ import annotations

import asyncio
import os
import random
from datetime import datetime, timedelta, timezone

import httpx


AGGREGATOR_URL = os.getenv("AGGREGATOR_URL", "http://aggregator:8080")
PUBLISH_ENDPOINT = f"{AGGREGATOR_URL.rstrip('/')}/publish"

TOTAL_EVENTS = 6000
DUPLICATE_RATIO = 0.20
BATCH_SIZE = 50
MAX_CONCURRENCY = 10


def build_events(total_events: int, duplicate_ratio: float) -> tuple[list[dict], int, int]:
    duplicate_count = int(total_events * duplicate_ratio)
    unique_count = total_events - duplicate_count

    base_time = datetime.now(timezone.utc)
    unique_events: list[dict] = []
    for idx in range(unique_count):
        unique_events.append(
            {
                "topic": f"topic-{idx % 8}",
                "event_id": f"event-{idx}",
                "timestamp": (base_time + timedelta(milliseconds=idx)).isoformat(),
                "source": "publisher",
                "payload": {"sequence": idx, "kind": "unique"},
            }
        )

    duplicate_events = [
        {
            **event,
            "payload": {**event["payload"], "kind": "duplicate-resend"},
        }
        for event in random.choices(unique_events, k=duplicate_count)
    ]

    all_events = unique_events + duplicate_events
    random.shuffle(all_events)
    return all_events, unique_count, duplicate_count


def chunked(items: list[dict], batch_size: int) -> list[list[dict]]:
    return [items[i : i + batch_size] for i in range(0, len(items), batch_size)]


async def send_batch(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    batch: list[dict],
) -> None:
    async with semaphore:
        response = await client.post(PUBLISH_ENDPOINT, json=batch, timeout=30.0)
        response.raise_for_status()


async def main() -> None:
    events, expected_unique, expected_duplicates = build_events(TOTAL_EVENTS, DUPLICATE_RATIO)
    batches = chunked(events, BATCH_SIZE)

    semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
    async with httpx.AsyncClient() as client:
        tasks = [send_batch(client, semaphore, batch) for batch in batches]
        await asyncio.gather(*tasks)

    print(f"total sent: {len(events)}")
    print(f"expected unique: {expected_unique}")
    print(f"expected duplicates: {expected_duplicates}")


if __name__ == "__main__":
    asyncio.run(main())
