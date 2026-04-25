from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone

import aiosqlite

from src.models import Event


CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS processed_events(
    topic TEXT,
    event_id TEXT,
    timestamp TEXT,
    source TEXT,
    payload TEXT,
    processed_at TEXT,
    PRIMARY KEY(topic, event_id)
)
"""


@dataclass(slots=True)
class DedupStore:
    db_path: str

    async def initialize(self) -> None:
        if self.db_path != ":memory:":
            parent_dir = os.path.dirname(os.path.abspath(self.db_path))
            os.makedirs(parent_dir, exist_ok=True)
        async with aiosqlite.connect(self.db_path) as conn:
            await conn.execute(CREATE_TABLE_SQL)
            await conn.commit()

    async def insert_if_new(self, event: Event) -> bool:
        async with aiosqlite.connect(self.db_path) as conn:
            cursor = await conn.execute(
                "SELECT 1 FROM processed_events WHERE topic = ? AND event_id = ?",
                (event.topic, event.event_id),
            )
            row = await cursor.fetchone()
            await cursor.close()

            if row is not None:
                return False

            await conn.execute(
                """
                INSERT INTO processed_events(topic, event_id, timestamp, source, payload, processed_at)
                VALUES(?, ?, ?, ?, ?, ?)
                """,
                (
                    event.topic,
                    event.event_id,
                    event.timestamp.isoformat(),
                    event.source,
                    json.dumps(event.payload, separators=(",", ":")),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            await conn.commit()
            return True

    async def get_events(self, topic: str | None = None) -> dict[str, list[dict]]:
        query = (
            "SELECT topic, event_id, timestamp, source, payload "
            "FROM processed_events "
        )
        params: tuple[str, ...] = ()
        if topic is not None:
            query += "WHERE topic = ? "
            params = (topic,)
        query += "ORDER BY timestamp ASC"

        grouped: dict[str, list[dict]] = {}
        async with aiosqlite.connect(self.db_path) as conn:
            cursor = await conn.execute(query, params)
            rows = await cursor.fetchall()
            await cursor.close()

        for row_topic, event_id, timestamp, source, payload_json in rows:
            grouped.setdefault(row_topic, []).append(
                {
                    "topic": row_topic,
                    "event_id": event_id,
                    "timestamp": timestamp,
                    "source": source,
                    "payload": json.loads(payload_json),
                }
            )
        return grouped
