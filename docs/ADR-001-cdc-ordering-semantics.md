# ADR-001: LSN-Ordered CDC Materialization with Tombstones & Offset Checkpoints

- **Status:** Accepted
- **Owner:** Taha Shaik
- **Scope:** `cdc-event-stream-processor`

## Context

Change Data Capture (CDC) topics routinely deliver replayed offsets, out-of-order updates (`lsn=102` arriving after `lsn=105`), hard deletes (`op="d"`), and malformed JSON payloads. Consumers must converge deterministically without silently losing records or resurrecting deleted entities.

## Decision

1. **Durable Offset Ledger (`consumer_offsets`):** Tracks `last_offset` per topic so restarts resume idempotently with zero double-processing.
2. **Monotonic LSN Guard:** `entity_state` rejects writes with `lsn < last_lsn` while still appending the raw event to `entity_history` for auditability.
3. **Explicit Tombstones (`is_deleted = 1`):** Hard deletes retain a tombstone row rather than executing SQL `DELETE`, preventing delayed pre-delete updates from resurrecting deleted keys.
4. **Dead-Letter Queue (`cdc_dlq`):** Malformed JSON or invalid ops are isolated with reason and raw payload rather than stalling the entire partition.

## Trade-Offs & Scale Limits

- Single-file SQLite checkpointing mirrors single-partition semantics cleanly. For multi-partition high-volume production, shard by Kafka partition key and commit offsets atomically with sink transactions (Flink / Spark Structured Streaming + Delta/Iceberg).
