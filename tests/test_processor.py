import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from cdc_stream.processor import consume_stream

EVENTS = Path(__file__).resolve().parent.parent / "sample_data" / "events.jsonl"


class TestCdcProcessor(unittest.TestCase):
    def test_ordering_tombstones_dlq_and_checkpoint_replay(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "cdc.db"
            s1 = consume_stream(EVENTS, db)
            self.assertEqual(s1["applied"], 4)
            self.assertEqual(s1["ignored_stale"], 1)
            self.assertEqual(s1["dlq"], 2)
            self.assertEqual(s1["active_entities"], 1)
            self.assertEqual(s1["tombstoned_entities"], 1)

            conn = sqlite3.connect(str(db))
            try:
                ord1 = conn.execute("SELECT payload_json, last_lsn FROM entity_state WHERE entity_key = 'ORD-1'").fetchone()
                self.assertEqual(json.loads(ord1[0])["status"], "paid")
                self.assertEqual(ord1[1], 105)
            finally:
                conn.close()

            # Re-consume must skip all already-checkpointed offsets
            s2 = consume_stream(EVENTS, db)
            self.assertEqual(s2["applied"], 0)
            self.assertEqual(s2["skipped_checkpointed"], 7)


if __name__ == "__main__":
    unittest.main()
