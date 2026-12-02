"""Structured Streaming job: CDC events -> order-safe upserted table.

Sources:
  * `file`  - JSON files in a directory (used in tests and local demos)
  * `kafka` - a Kafka/Redpanda topic carrying the same JSON payload

The job deduplicates replays by `event_id` inside an event-time watermark,
then applies each micro-batch with `apply_batch` in `foreachBatch`.
"""
from __future__ import annotations

import argparse
import logging
import os
import shutil
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, LongType, StringType, StructField, StructType, TimestampType

from .merge import apply_batch, live_rows

log = logging.getLogger("cdc")

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("account_id", StringType(), False),
        StructField("op", StringType(), False),  # c | u | d
        StructField("seq", LongType(), False),
        StructField("event_time", TimestampType(), False),
        StructField("balance", DecimalType(14, 2), True),
        StructField("status", StringType(), True),
        StructField("updated_by", StringType(), True),
    ]
)


def read_events(spark: SparkSession, source: str, path_or_topic: str) -> DataFrame:
    if source == "file":
        return spark.readStream.schema(EVENT_SCHEMA).option("maxFilesPerTrigger", 1).json(path_or_topic)
    if source == "kafka":
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
            .option("subscribe", path_or_topic)
            .option("startingOffsets", "earliest")
            .load()
        )
        return raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*")
    raise ValueError(f"unknown source {source!r}")


class StateStore:
    """Versioned Parquet state: each batch writes a new version, then swaps a pointer.

    A failed batch never leaves a half-written current version. With Delta Lake
    this class is replaced by `DELTA_MERGE_SQL` (see merge.py).
    """

    def __init__(self, root: str):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.pointer = self.root / "_CURRENT"

    def current_path(self) -> str | None:
        return self.pointer.read_text().strip() if self.pointer.exists() else None

    def read(self, spark: SparkSession) -> DataFrame | None:
        p = self.current_path()
        return spark.read.parquet(p) if p else None

    def commit(self, df: DataFrame, batch_id: int) -> None:
        new_path = str(self.root / f"v{batch_id:08d}")
        df.write.mode("overwrite").parquet(new_path)
        old = self.current_path()
        tmp = self.pointer.with_suffix(".tmp")
        tmp.write_text(new_path)
        tmp.replace(self.pointer)  # atomic rename on POSIX
        if old and old != new_path:
            shutil.rmtree(old, ignore_errors=True)


def build_query(spark: SparkSession, events: DataFrame, state_dir: str, checkpoint: str,
                watermark: str = "1 hour", available_now: bool = False):
    store = StateStore(state_dir)

    def process(batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        new_state = apply_batch(store.read(spark), batch).localCheckpoint()
        store.commit(new_state, batch_id)
        log.info("batch %s applied: %s events, %s live rows", batch_id, batch.count(), live_rows(new_state).count())

    deduped = events.withWatermark("event_time", watermark).dropDuplicates(["event_id", "event_time"])
    writer = deduped.writeStream.foreachBatch(process).option("checkpointLocation", checkpoint)
    writer = writer.trigger(availableNow=True) if available_now else writer.trigger(processingTime="10 seconds")
    return writer.start()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["file", "kafka"], default="file")
    p.add_argument("--input", default="data/events", help="directory (file) or topic (kafka)")
    p.add_argument("--state", default="data/state/accounts")
    p.add_argument("--checkpoint", default="data/checkpoints/accounts")
    p.add_argument("--once", action="store_true", help="process available data then stop")
    a = p.parse_args()
    spark = (
        SparkSession.builder.appName("cdc-upserts")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    q = build_query(spark, read_events(spark, a.source, a.input), a.state, a.checkpoint, available_now=a.once)
    q.awaitTermination()


if __name__ == "__main__":
    main()
