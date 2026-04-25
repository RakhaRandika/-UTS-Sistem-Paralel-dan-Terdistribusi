from __future__ import annotations

import asyncio
import logging

from src.dedup_store import DedupStore
from src.models import Event
from src.stats import StatsTracker


class QueueWorker:
    def __init__(
        self,
        queue: asyncio.Queue[Event | None],
        dedup_store: DedupStore,
        stats: StatsTracker,
    ) -> None:
        self.queue = queue
        self.dedup_store = dedup_store
        self.stats = stats
        self.logger = logging.getLogger("aggregator.worker")

    async def run(self) -> None:
        while True:
            event = await self.queue.get()
            try:
                if event is None:
                    return

                inserted = await self.dedup_store.insert_if_new(event)
                if inserted:
                    await self.stats.increment_unique_processed(event.topic)
                else:
                    self.logger.warning(
                        "Duplicate dropped — topic=%s event_id=%s",
                        event.topic,
                        event.event_id,
                    )
                    await self.stats.increment_duplicate_dropped(event.topic)
            finally:
                self.queue.task_done()

    async def stop(self) -> None:
        await self.queue.put(None)
