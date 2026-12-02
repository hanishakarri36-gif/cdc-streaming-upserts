# cdc-streaming-upserts

Spark Structured Streaming job that applies change-data-capture (CDC) events to a target table **correctly even
when events arrive late, duplicated or out of order**.

> **Portfolio project.** Independently written, clean-room demonstration using **synthetic account events**
> from `scripts/generate_events.py`. It contains no employer or client code, data or configuration.

## Business problem

Replacing nightly batch loads with CDC streaming cuts reporting latency from a day to minutes, but it introduces a
subtle risk: Kafka replays, partition rebalances and retries can deliver an older change after a newer one. If the
consumer applies events in arrival order, balances and statuses silently drift from the source system.

This job enforces one rule: **for each key, the event with the highest source sequence number wins**, and a delete is
kept as a tombstone so an older, late update cannot bring a deleted record back.

## Architecture

```mermaid
flowchart LR
    S[(Source DB)] -- CDC --> K[[Kafka / Redpanda topic<br/>or JSON files]]
    K --> R[readStream]
    R --> W[withWatermark event_time<br/>dropDuplicates event_id]
    W --> F[foreachBatch]
    F --> L[latest event per key<br/>by seq]
    L --> M[merge with current state<br/>seq > stored seq wins<br/>deletes = tombstones]
    M --> T[(Versioned target table<br/>atomic pointer swap)]
```

## Tech stack

Python 3.11 · PySpark 3.5 Structured Streaming · Kafka source (Redpanda via Docker Compose) · Parquet state with
atomic version swap · Delta Lake `MERGE` equivalent provided · pytest · ruff · GitHub Actions

## Quick start

```bash
pip install -r requirements-dev.txt     # Java 17 required for Spark
make run                                # 4 shuffled event files -> streaming job (availableNow) -> state table
make test
```

Kafka mode:

```bash
docker compose up -d
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  -m cdc.stream --source kafka --input accounts.cdc
```

## Sample run (synthetic data)

```
1200 events in 4 files; expected live accounts: 174
INFO cdc batch 0 applied: 313 events, 159 live rows
INFO cdc batch 1 applied: 302 events, 182 live rows
INFO cdc batch 2 applied: 295 events, 177 live rows
INFO cdc batch 3 applied: 290 events, 174 live rows
```

The live row count rises and falls as out-of-order creates, updates and deletes arrive, and it converges on the
expected 174 accounts. The end-to-end test checks the final `seq` of every key, not only the count.

## How correctness is tested

| Test | Scenario |
|---|---|
| `test_highest_seq_wins_within_batch` | Three versions of a key in one micro-batch, shuffled |
| `test_late_older_event_does_not_overwrite` | seq 4 arrives after seq 7 |
| `test_delete_tombstone_blocks_resurrection` | Older update arrives after a delete; a newer re-open is still accepted |
| `test_out_of_order_stream_converges_to_expected_state` | Full streaming run over shuffled files with 10% replays |

## Design decisions

- **Sequence number, not arrival time or event time, decides order.** Event clocks can tie or skew; a source commit sequence (LSN/SCN) is monotonic per key.
- **Watermark + `dropDuplicates(event_id)`** removes replays while keeping streaming state bounded. Events later than the watermark (default 1 hour) are dropped by Spark, so set it above the worst replay delay you expect.
- **Tombstones** keep deleted keys in state with their `seq`; consumers read through `live_rows()`.
- **Atomic version swap** means a failed micro-batch never leaves a half-written table. On Delta Lake, replace `StateStore` with `DELTA_MERGE_SQL` in `src/cdc/merge.py`.

## Security

No credentials are stored in the repository. Broker addresses come from environment variables (`.env.example`).
For a secured cluster, pass SASL/TLS options through Spark configuration sourced from a secret manager.

## Limitations and next steps

- Tombstones grow without limit; add a compaction job that purges tombstones older than the replay window.
- Kafka mode is documented but not run in CI (CI uses the file source).
- Next: Delta Lake `MERGE` path in CI, schema-registry (Avro) payloads, and a dead-letter topic for unparseable events.

## License

MIT
