from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Query

from src.dedup_store import DedupStore
from src.models import Event, PublishResponse, StatsResponse
from src.queue_worker import QueueWorker
from src.stats import StatsTracker


"""
Total ordering is NOT required for this aggregator. Events are deduplicated by
(topic, event_id) — ordering within a topic is best-effort (insertion order).
Since the use case is aggregation and deduplication, not strict sequence
processing, partial ordering per topic is sufficient.
"""


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("aggregator.api")

DEFAULT_DB_PATH = os.path.join(os.getcwd(), "data", "dedup.db")
DB_PATH = os.getenv("DEDUP_DB_PATH", DEFAULT_DB_PATH)


def create_app(db_path: str = DB_PATH) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.event_queue = asyncio.Queue(maxsize=0)
        app.state.stats = StatsTracker()
        app.state.dedup_store = DedupStore(db_path=db_path)
        await app.state.dedup_store.initialize()

        worker = QueueWorker(app.state.event_queue, app.state.dedup_store, app.state.stats)
        worker_task = asyncio.create_task(worker.run(), name="event-queue-worker")

        app.state.worker = worker
        app.state.worker_task = worker_task
        logger.info("Aggregator service started")
        try:
            yield
        finally:
            await worker.stop()
            await app.state.event_queue.join()
            await worker_task
            logger.info("Aggregator service stopped")

    app = FastAPI(title="Event Aggregator", version="1.0.0", lifespan=lifespan)

    @app.post("/publish", response_model=PublishResponse)
    async def publish(events: Event | list[Event]) -> PublishResponse:
        event_list = events if isinstance(events, list) else [events]
        for event in event_list:
            await app.state.stats.increment_received(event.topic)
            await app.state.event_queue.put(event)

        return PublishResponse(received=len(event_list), queued=len(event_list))

    @app.get("/events")
    async def get_events(topic: str | None = Query(default=None)) -> Any:
        grouped = await app.state.dedup_store.get_events(topic=topic)
        
        if topic is not None:
            return grouped.get(topic, [])
        return grouped

    @app.get("/stats", response_model=StatsResponse)
    async def get_stats() -> StatsResponse:
        snapshot = await app.state.stats.snapshot()
        return StatsResponse(**snapshot)

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("src.main:app", host="0.0.0.0", port=8080)
