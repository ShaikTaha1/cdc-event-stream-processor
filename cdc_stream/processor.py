"""Debezium/Kafka-style CDC consumer with offset checkpoints, LSN ordering, tombstones, and DLQ."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS consumer_offsets (
    topic TEXT PRIMARY KEY,
    last_offset INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS entity_state (
    entity_key TEXT PRIMARY KEY,
    payload_json TEXT,
    is_deleted INTEGER NOT NULL CHECK (is_deleted IN (0, 1)),
    last_lsn INTEGER NOT NULL,
    last_op TEXT NOT NULL,
    event_ts TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS entity_history (
    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_offset INTEGER NOT NULL UNIQUE,
    entity_key TEXT NOT NULL,
    op TEXT NOT NULL,
    lsn INTEGER NOT NULL,
    payload_json TEXT,
    event_ts TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cdc_dlq (
    dlq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_offset INTEGER NOT NULL UNIQUE,
    reason TEXT NOT NULL,
    raw_line TEXT NOT NULL
);
"""

VALID_OPS = frozenset({"c", "u", "d"})


def _connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.executescript(SCHEMA_SQL)
    return conn


def consume_stream(events_path: Path, db_path: Path, topic: str = "orders.cdc") -> dict[str, Any]:
    conn = _connect(db_path)
    stats: dict[str, Any] = {"topic": topic, "applied": 0, "ignored_stale": 0, "dlq": 0, "skipped_checkpointed": 0}
    try:
        row = conn.execute("SELECT last_offset FROM consumer_offsets WHERE topic = ?", (topic,)).fetchone()
        last_offset = int(row[0]) if row else -1
        new_max_offset = last_offset

        with events_path.open("r", encoding="utf-8") as fh:
            for offset, raw_line in enumerate(fh):
                line = raw_line.strip()
                if not line:
                    continue
                if offset <= last_offset:
                    stats["skipped_checkpointed"] += 1
                    continue
                new_max_offset = max(new_max_offset, offset)

                try:
                    event = json.loads(line)
                    op = str(event["op"]).lower()
                    key = str(event["key"]).strip()
                    lsn = int(event["lsn"])
                    event_ts = str(event["event_ts"])
                    if op not in VALID_OPS or not key:
                        raise ValueError("Invalid op or empty key")
                    if op in {"c", "u"} and not isinstance(event.get("after"), dict):
                        raise ValueError("Create/update events require an 'after' object")
                except (KeyError, ValueError, TypeError, json.JSONDecodeError) as exc:
                    conn.execute(
                        "INSERT OR IGNORE INTO cdc_dlq (topic_offset, reason, raw_line) VALUES (?, ?, ?)",
                        (offset, str(exc), line),
                    )
                    stats["dlq"] += 1
                    continue

                payload_json = json.dumps(event["after"], sort_keys=True) if op in {"c", "u"} else None
                conn.execute(
                    """
                    INSERT OR IGNORE INTO entity_history (topic_offset, entity_key, op, lsn, payload_json, event_ts)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (offset, key, op, lsn, payload_json, event_ts),
                )

                current = conn.execute(
                    "SELECT last_lsn FROM entity_state WHERE entity_key = ?", (key,)
                ).fetchone()
                if current is not None and lsn < int(current[0]):
                    stats["ignored_stale"] += 1
                    continue

                conn.execute(
                    """
                    INSERT INTO entity_state (entity_key, payload_json, is_deleted, last_lsn, last_op, event_ts)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(entity_key) DO UPDATE SET
                        payload_json = excluded.payload_json,
                        is_deleted = excluded.is_deleted,
                        last_lsn = excluded.last_lsn,
                        last_op = excluded.last_op,
                        event_ts = excluded.event_ts
                    """,
                    (key, payload_json, 1 if op == "d" else 0, lsn, op, event_ts),
                )
                stats["applied"] += 1

        if new_max_offset > last_offset:
            conn.execute(
                """
                INSERT INTO consumer_offsets (topic, last_offset) VALUES (?, ?)
                ON CONFLICT(topic) DO UPDATE SET last_offset = excluded.last_offset
                """,
                (topic, new_max_offset),
            )
        conn.commit()

        stats["checkpoint_offset"] = new_max_offset
        stats["active_entities"] = conn.execute(
            "SELECT COUNT(*) FROM entity_state WHERE is_deleted = 0"
        ).fetchone()[0]
        stats["tombstoned_entities"] = conn.execute(
            "SELECT COUNT(*) FROM entity_state WHERE is_deleted = 1"
        ).fetchone()[0]
        return stats
    finally:
        conn.close()
