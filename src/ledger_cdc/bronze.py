"""Kafka to bronze: an append-only log of every message, exactly as it was received.

The table is its own checkpoint. The Kafka offsets of a batch are written into the properties of
the same Iceberg snapshot that adds its rows, so data and progress commit together or not at all.
There is no moment at which a crash can leave one without the other.
"""

import json
import math

from confluent_kafka import Consumer, TopicPartition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import config
from .config import failpoint
from .tables import BRONZE

OFFSETS_PROPERTY = "ledger.kafka-offsets"
BATCH_PROPERTY = "ledger.batch-id"

Offsets = dict[str, dict[str, int]]


def committed_state(spark: SparkSession) -> tuple[Offsets, int]:
    """Next offset to read for each partition, and the id of the last batch."""
    row = spark.sql(f"""
        SELECT summary['{OFFSETS_PROPERTY}'] AS offsets, summary['{BATCH_PROPERTY}'] AS batch_id
        FROM {BRONZE}.snapshots
        WHERE summary['{OFFSETS_PROPERTY}'] IS NOT NULL
        ORDER BY CAST(summary['{BATCH_PROPERTY}'] AS BIGINT) DESC LIMIT 1""").first()
    if row:
        return json.loads(row.offsets), int(row.batch_id)

    # Snapshot expiry removed the property. The rows themselves still hold the answer.
    offsets: Offsets = {}
    last_batch = 0
    for r in spark.sql(f"""
            SELECT topic, kafka_partition, max(kafka_offset) + 1 AS next, max(batch_id) AS batch_id
            FROM {BRONZE} GROUP BY topic, kafka_partition""").collect():
        offsets.setdefault(r.topic, {})[str(r.kafka_partition)] = r.next
        last_batch = max(last_batch, r.batch_id)
    return offsets, last_batch


def latest_offsets() -> Offsets:
    """Current end of every ledger topic."""
    consumer = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": "ledger-offsets"})
    try:
        topics = consumer.list_topics(timeout=20).topics
        return {
            name: {
                str(p): consumer.get_watermark_offsets(TopicPartition(name, p), timeout=20)[1]
                for p in meta.partitions
            }
            for name, meta in topics.items()
            if name.startswith(f"{config.TOPIC_PREFIX}.")
        }
    finally:
        consumer.close()


def limit(start: Offsets, end: Offsets, most: int) -> Offsets:
    """Shorten a batch to about `most` messages, taking the same share of each partition's backlog.

    This is what Spark's `maxOffsetsPerTrigger` does. It cuts through the middle of transactions,
    because partitions do not stop at the same point in time. The consistent cut deals with that.
    """
    backlog = sum(end[t][p] - start[t][p] for t in end for p in end[t])
    if backlog <= most:
        return end
    return {
        t: {p: start[t][p] + math.ceil((stop - start[t][p]) * most / backlog) for p, stop in parts.items()}
        for t, parts in end.items()
    }


def parse(messages: DataFrame, batch_id: int) -> DataFrame:
    """Lift the few fields the pipeline needs out of the Debezium envelope; keep the rest as JSON."""
    value = F.col("value").cast("string")

    def field(path: str):
        return F.get_json_object(value, path)

    return messages.select(
        F.lit(batch_id).cast("bigint").alias("batch_id"),
        "topic",
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        field("$.source.table").alias("source_table"),
        field("$.op").alias("op"),
        field("$.source.lsn").cast("bigint").alias("event_lsn"),
        field("$.source.txId").cast("bigint").alias("xid"),
        F.timestamp_micros(field("$.source.ts_us").cast("bigint")).alias("commit_ts"),
        F.col("key").cast("string").alias("row_key"),
        field("$.after").alias("after"),
        value.alias("payload"),
        F.current_timestamp().alias("ingested_at"),
    )


def append(rows: DataFrame, batch_id: int, offsets: Offsets) -> None:
    (
        rows.writeTo(BRONZE)
        .option(f"snapshot-property.{OFFSETS_PROPERTY}", json.dumps(offsets))
        .option(f"snapshot-property.{BATCH_PROPERTY}", str(batch_id))
        .append()
    )


def ingest(spark: SparkSession) -> int | None:
    """Append what is new in Kafka as one batch. Returns the batch id, or None if nothing is new."""
    done, last_batch = committed_state(spark)
    end = latest_offsets()
    start = {t: {p: done.get(t, {}).get(p, 0) for p in parts} for t, parts in end.items()}
    if start == end:
        return None

    end = limit(start, end, config.MAX_BATCH)
    batch_id = last_batch + 1
    messages = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", ",".join(end))
        .option("startingOffsets", json.dumps(start))
        .option("endingOffsets", json.dumps(end))
        .load()  # fails if Kafka already deleted messages we have not read
    )
    failpoint("before_bronze_commit")
    append(parse(messages, batch_id), batch_id, end)
    failpoint("after_bronze_commit")
    return batch_id
