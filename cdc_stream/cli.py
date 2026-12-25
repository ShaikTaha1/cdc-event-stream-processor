"""CLI for consuming CDC event logs."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .processor import consume_stream


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="cdc-stream", description="Materialize Kafka-style CDC JSONL logs.")
    sub = parser.add_subparsers(dest="command", required=True)
    cmd = sub.add_parser("consume", help="Consume new events from JSONL log using checkpointed offset.")
    cmd.add_argument("--events", type=Path, required=True)
    cmd.add_argument("--db", type=Path, default=Path("artifacts/cdc.db"))
    cmd.add_argument("--topic", default="orders.cdc")
    args = parser.parse_args(argv)
    print(json.dumps(consume_stream(args.events, args.db, args.topic), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
