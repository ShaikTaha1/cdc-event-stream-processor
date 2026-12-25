"""Failure-mode and edge-case tests for CDC stream materializer."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from cdc_stream.processor import consume_stream


class TestCdcEdgeCases(unittest.TestCase):
    def test_tombstone_blocks_delayed_predelete_resurrection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            events = t / "events.jsonl"
            db = t / "cdc.db"
            events.write_text(
                "\n".join([
                    json.dumps({"op": "c", "key": "K-1", "lsn": 10, "event_ts": "2026-12-01T00:00:00Z", "after": {"v": 1}}),
                    json.dumps({"op": "d", "key": "K-1", "lsn": 20, "event_ts": "2026-12-01T00:02:00Z", "after": None}),
                    json.dumps({"op": "u", "key": "K-1", "lsn": 15, "event_ts": "2026-12-01T00:01:00Z", "after": {"v": 99}}),
                ]) + "\n",
                encoding="utf-8",
            )
            stats = consume_stream(events, db)
            self.assertEqual(stats["ignored_stale"], 1)
            self.assertEqual(stats["tombstoned_entities"], 1)
            conn = sqlite3.connect(str(db))
            try:
                row = conn.execute("SELECT is_deleted, last_lsn FROM entity_state WHERE entity_key = 'K-1'").fetchone()
                self.assertEqual(row, (1, 20))
            finally:
                conn.close()

    def test_incremental_append_processes_only_new_offsets(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            events = t / "events.jsonl"
            db = t / "cdc.db"
            events.write_text(json.dumps({"op": "c", "key": "K-1", "lsn": 1, "event_ts": "2026-12-01T00:00:00Z", "after": {"v": 1}}) + "\n")
            s1 = consume_stream(events, db)
            self.assertEqual(s1["applied"], 1)
            with events.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"op": "u", "key": "K-1", "lsn": 2, "event_ts": "2026-12-01T00:01:00Z", "after": {"v": 2}}) + "\n")
            s2 = consume_stream(events, db)
            self.assertEqual(s2["skipped_checkpointed"], 1)
            self.assertEqual(s2["applied"], 1)


if __name__ == "__main__":
    unittest.main()
