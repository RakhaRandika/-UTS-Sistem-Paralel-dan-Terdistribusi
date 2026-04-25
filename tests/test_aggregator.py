from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from src.dedup_store import DedupStore
from src.main import create_app
from src.models import Event


def make_event(topic: str, event_id: str, ts_offset: int = 0) -> dict:
    return {
        "topic": topic,
        "event_id": event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "test-suite",
        "payload": {"offset": ts_offset},
    }


async def wait_for_processing(app, expected_unique: int | None = None, timeout: float = 3.0) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if app.state.event_queue.empty():
            snapshot = await app.state.stats.snapshot()
            if expected_unique is None or snapshot["unique_processed"] >= expected_unique:
                return
        await asyncio.sleep(0.01)
    raise AssertionError("Timed out waiting for queue processing")


@pytest_asyncio.fixture
async def app(tmp_path):
    test_db = tmp_path / "test_dedup.db"
    test_app = create_app(db_path=str(test_db))
    async with test_app.router.lifespan_context(test_app):
        yield test_app


@pytest_asyncio.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


@pytest.mark.asyncio
async def test_valid_event_schema(client):
    response = await client.post("/publish", json=make_event("orders", "evt-1"))
    assert response.status_code == 200
    assert response.json() == {"received": 1, "queued": 1}


@pytest.mark.asyncio
async def test_invalid_event_missing_topic(client):
    invalid = make_event("orders", "evt-1")
    invalid.pop("topic")
    response = await client.post("/publish", json=invalid)
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_invalid_event_bad_timestamp(client):
    invalid = make_event("orders", "evt-2")
    invalid["timestamp"] = "not-an-iso8601-timestamp"
    response = await client.post("/publish", json=invalid)
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_batch_publish(client, app):
    events = [make_event("payments", f"evt-{i}", i) for i in range(10)]
    response = await client.post("/publish", json=events)
    assert response.status_code == 200
    assert response.json() == {"received": 10, "queued": 10}
    await wait_for_processing(app, expected_unique=10)


@pytest.mark.asyncio
async def test_dedup_single_duplicate(client, app):
    event = make_event("inventory", "dup-1")
    response1 = await client.post("/publish", json=event)
    response2 = await client.post("/publish", json=event)
    assert response1.status_code == 200
    assert response2.status_code == 200

    await wait_for_processing(app, expected_unique=1)
    events_response = await client.get("/events", params={"topic": "inventory"})
    events = events_response.json()
    assert len(events) == 1
    assert events[0]["event_id"] == "dup-1"


@pytest.mark.asyncio
async def test_dedup_many_duplicates(client, app):
    event = make_event("billing", "dup-many")
    payload = [event] + [event.copy() for _ in range(9)]
    response = await client.post("/publish", json=payload)
    assert response.status_code == 200

    await wait_for_processing(app, expected_unique=1)
    stats = (await client.get("/stats")).json()
    assert stats["unique_processed"] == 1
    assert stats["duplicate_dropped"] == 9


@pytest.mark.asyncio
async def test_dedup_store_persistence(tmp_path):
    db_path = str(tmp_path / "persist.db")
    store1 = DedupStore(db_path=db_path)
    await store1.initialize()

    event = Event(**make_event("persist", "evt-1"))
    inserted_first = await store1.insert_if_new(event)
    assert inserted_first is True

    store2 = DedupStore(db_path=db_path)
    await store2.initialize()
    inserted_second = await store2.insert_if_new(event)
    assert inserted_second is False


@pytest.mark.asyncio
async def test_stats_consistency(client, app):
    unique_events = [make_event("stats", f"evt-{i}") for i in range(7)]
    duplicates = [unique_events[0], unique_events[1], unique_events[1]]
    all_events = unique_events + duplicates

    response = await client.post("/publish", json=all_events)
    assert response.status_code == 200

    await wait_for_processing(app, expected_unique=7)
    stats = (await client.get("/stats")).json()
    assert stats["received"] == len(all_events)
    assert stats["unique_processed"] == 7
    assert stats["duplicate_dropped"] == 3


@pytest.mark.asyncio
async def test_get_events_by_topic(client, app):
    topic_a = [make_event("topic-a", f"a-{i}") for i in range(3)]
    topic_b = [make_event("topic-b", f"b-{i}") for i in range(2)]

    await client.post("/publish", json=topic_a + topic_b)
    await wait_for_processing(app, expected_unique=5)

    response = await client.get("/events", params={"topic": "topic-a"})
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 3
    assert all(item["topic"] == "topic-a" for item in data)


@pytest.mark.asyncio
async def test_stress_batch_performance(client, app):
    events = [make_event("perf", f"evt-{i}", i) for i in range(1000)]
    start = time.perf_counter()
    response = await client.post("/publish", json=events)
    elapsed = time.perf_counter() - start

    assert response.status_code == 200
    assert elapsed < 5
    assert response.json() == {"received": 1000, "queued": 1000}

    await wait_for_processing(app, expected_unique=1000, timeout=15.0)
