"""Throughput benchmark for the CDC event stream materializer."""

from __future__ import annotations

import json
import tempfile
import time
from pathlib import Path

from cdc_stream.processor import consume_stream


def bench(n: int = 10_000) -> dict[str, int | float]:
    with tempfile.TemporaryDirectory() as tmp:
        t = Path(tmp)
        ev = t / "cdc.jsonl"
        with ev.open("w", encoding="utf-8") as fh:
            for i in range(n):
                op = "d" if (i % 25 == 24) else ("u" if i % 3 else "c")
                rec = {
                    "op": op,
                    "key": f"ORD-{i % 2000}",
                    "lsn": i,
                    "event_ts": f"2026-12-{(i % 20) + 1:02d}T10:00:00Z",
                    "after": None if op == "d" else {"status": "paid", "amt": i % 500},
                }
                fh.write(json.dumps(rec) + "\n")
        t0 = time.perf_counter()
        stats = consume_stream(ev, t / "cdc.db")
        elapsed = time.perf_counter() - t0
        return {"events": n, "elapsed_ms": round(elapsed * 1000, 1), "events_per_sec": round(n / max(elapsed, 1e-6)), "applied": stats["applied"]}


if __name__ == "__main__":
    print(json.dumps(bench(), indent=2))
