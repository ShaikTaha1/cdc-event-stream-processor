# CDC Event Stream Processor

[![CI](https://github.com/ShaikTaha1/cdc-event-stream-processor/actions/workflows/ci.yml/badge.svg)](https://github.com/ShaikTaha1/cdc-event-stream-processor/actions)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)

Zero-dependency Kafka-style **Change Data Capture (CDC)** stream consumer & materializer. Processes ordered JSONL event logs supporting `INSERT` (`c`), `UPDATE` (`u`), and `DELETE` (`d`) tombstones, **out-of-order event rejection via high-watermarks**, **dead-letter queueing (DLQ)**, **consumer offset checkpointing**, and **idempotent replay** into SQLite current-state + history tables.

## Architecture

```mermaid
flowchart LR
    A["CDC Topic Log\n(events.jsonl)"] --> B["Offset Checkpoint\n& Schema Validator"]
    B -->|"invalid event"| D["Dead-Letter Queue\n(cdc_dlq)"]
    B -->|"valid c/u/d"| C["Version & Ordering Guard\n(lsn / event_ts)"]
    C --> E["Current State\n(entity_state)"]
    C --> F["Immutable Audit Log\n(entity_history)"]
```

## Quick Start

```bash
python3 -m cdc_stream.cli consume --events sample_data/events.jsonl --db artifacts/cdc.db
# Re-running resumes from saved offset (0 duplicate writes!)
python3 -m cdc_stream.cli consume --events sample_data/events.jsonl --db artifacts/cdc.db
python3 -m unittest discover -s tests -v
```
