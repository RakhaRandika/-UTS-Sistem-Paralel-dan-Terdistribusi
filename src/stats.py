from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field


@dataclass(slots=True)
class StatsTracker:
    received: int = 0
    unique_processed: int = 0
    duplicate_dropped: int = 0
    topics: set[str] = field(default_factory=set)
    started_at: float = field(default_factory=time.monotonic)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def increment_received(self, topic: str) -> None:
        async with self.lock:
            self.received += 1
            self.topics.add(topic)

    async def increment_unique_processed(self, topic: str) -> None:
        async with self.lock:
            self.unique_processed += 1
            self.topics.add(topic)

    async def increment_duplicate_dropped(self, topic: str) -> None:
        async with self.lock:
            self.duplicate_dropped += 1
            self.topics.add(topic)

    async def snapshot(self) -> dict:
        async with self.lock:
            return {
                "received": self.received,
                "unique_processed": self.unique_processed,
                "duplicate_dropped": self.duplicate_dropped,
                "topics": sorted(self.topics),
                "uptime_seconds": time.monotonic() - self.started_at,
            }
