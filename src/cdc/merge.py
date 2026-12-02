"""Order-safe CDC upsert logic.

CDC events can arrive late, duplicated, or out of order (e.g., Kafka partition
rebalances or replays). Applying them in arrival order corrupts the target.
The rule implemented here is: for each key, the event with the highest
`seq` (source commit sequence / LSN) wins, regardless of arrival order, and a
delete is only applied if it is the newest event for that key.

The same rule expressed as a Delta Lake MERGE is in `DELTA_MERGE_SQL`.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

KEY = "account_id"
VALUE_COLS = ["balance", "status", "updated_by"]

DELTA_MERGE_SQL = """
MERGE INTO accounts AS t
USING latest_batch AS s
ON t.account_id = s.account_id
WHEN MATCHED AND s.seq > t.seq AND s.op = 'd' THEN DELETE
WHEN MATCHED AND s.seq > t.seq THEN UPDATE SET *
WHEN NOT MATCHED AND s.op != 'd' THEN INSERT *
"""


def latest_per_key(events: DataFrame) -> DataFrame:
    """Collapse a micro-batch to the newest event per key (ties broken by event_id)."""
    w = Window.partitionBy(KEY).orderBy(F.col("seq").desc(), F.col("event_id").desc())
    return events.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def apply_batch(current: DataFrame | None, batch: DataFrame) -> DataFrame:
    """Return the new target state after applying a micro-batch of CDC events.

    `current` holds one row per live key with its last applied `seq`.
    Deleted keys are kept as tombstones (op='d') so that an older, late-arriving
    insert/update cannot resurrect them.
    """
    incoming = latest_per_key(batch).select(KEY, "seq", "op", *VALUE_COLS, "event_time")
    if current is None:
        combined = incoming
    else:
        combined = current.select(incoming.columns).unionByName(incoming)
    return latest_per_key(combined.withColumn("event_id", F.lit(""))).drop("event_id")


def live_rows(state: DataFrame) -> DataFrame:
    """Rows visible to consumers (tombstones removed)."""
    return state.filter(F.col("op") != "d")
