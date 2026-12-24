"""Find the consistent cut: the newest point at which every transaction has fully arrived.

Kafka keeps order inside a partition, not across topics. A payment touches `accounts` twice and
`transfers` once, so a batch can easily contain half of it. Debezium publishes an END marker for
each transaction with the number of changes it made. A transaction is complete when that many
distinct changes are in bronze. The cut stops just before the first transaction that is not.

Transactions are ordered by the WAL position of their COMMIT. The position of the individual
changes will not do: a long transaction writes early and commits late, so its changes sort before
those of transactions that were visible first.
"""

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .config import NOTIFICATION_TOPIC, TRANSACTION_TOPIC


class ProtocolError(RuntimeError):
    """The change stream breaks an assumption that correctness depends on."""


@dataclass(frozen=True)
class Cut:
    lsn: int
    transactions: int
    held_back: int  # transactions seen but not yet safe to publish


def deduplicate(changes: DataFrame) -> DataFrame:
    """Drop redelivered changes.

    After a crash Kafka Connect sends recent changes again under new Kafka offsets, so the identity
    of a change has to come from the source: its place in the Postgres WAL.
    """
    return changes.dropDuplicates(["source_table", "event_lsn", "row_key", "op"])


def marker_part(marker_id: Column, part: int) -> Column:
    """Part 1 (xid) or 2 (commit LSN) of a marker id, which looks like `<xid>:<commit LSN>`.

    try_cast, because Spark may evaluate this before the filter that keeps only markers, and
    messages in other topics have ids of another shape. `find_cut` rejects a real marker that is NULL.
    """
    return F.split_part(marker_id, F.lit(":"), F.lit(part)).try_cast("bigint")


def end_markers(window: DataFrame) -> DataFrame:
    """One row per finished transaction."""
    body = F.from_json("payload", "status STRING, id STRING, event_count BIGINT")
    return (
        window.where(F.col("topic") == TRANSACTION_TOPIC)
        .select(body.alias("m"))
        .where("m.status = 'END'")
        .select(
            marker_part(F.col("m.id"), 1).alias("xid"),
            marker_part(F.col("m.id"), 2).alias("commit_lsn"),
            F.col("m.event_count").alias("expected"),
        )
        .groupBy("xid", "commit_lsn")
        .agg(F.max("expected").alias("expected"))
    )


def streamed_changes(window: DataFrame) -> DataFrame:
    return deduplicate(window.where("source_table IS NOT NULL AND op IN ('c', 'u', 'd')"))


def find_cut(window: DataFrame, after_lsn: int) -> Cut | None:
    """The new cut, or None if no further transaction can be published yet."""
    received = streamed_changes(window).groupBy("xid").agg(F.count("*").alias("received"))
    status = (
        end_markers(window)
        .join(received, "xid", "full")
        .withColumn("received", F.coalesce("received", F.lit(0)))
        .where((F.col("commit_lsn") > after_lsn) | F.col("commit_lsn").isNull())
        .cache()
    )
    try:
        if not status.where("expected IS NOT NULL AND (xid IS NULL OR commit_lsn IS NULL)").isEmpty():
            raise ProtocolError("an END marker has an id that is not <xid>:<commit LSN>")
        extra = status.where("received > expected").first()
        if extra:
            raise ProtocolError(f"transaction {extra.xid} has more changes than its END marker: {extra}")
        blocked = status.where("received < expected").agg(F.min("commit_lsn")).first()[0]
        # Changes whose END marker has not arrived have no commit position, so they are never ready.
        ready = status.where("commit_lsn IS NOT NULL")
        if blocked is not None:
            ready = ready.where(F.col("commit_lsn") < blocked)
        lsn, n_ready = ready.agg(F.max("commit_lsn"), F.count("*")).first()
        if lsn is None:
            return None
        return Cut(lsn=lsn, transactions=n_ready, held_back=status.count() - n_ready)
    finally:
        status.unpersist()


def changes_in_cut(window: DataFrame, after_lsn: int, cut: Cut) -> DataFrame:
    """Every change of every transaction in (after_lsn, cut.lsn], stamped with its commit position."""
    markers = end_markers(window).where(F.col("commit_lsn").between(after_lsn + 1, cut.lsn))
    return streamed_changes(window).join(markers.drop("expected"), "xid")


def initial_snapshot(window: DataFrame) -> tuple[Cut, DataFrame] | None:
    """The connector's first full copy of the tables, once all of it has arrived.

    The same rule applies: Debezium reports how many rows it scanned in each table, and nothing is
    published until that many are here.
    """
    schema = "type STRING, aggregate_type STRING, additional_data MAP<STRING, STRING>, timestamp BIGINT"
    notes = (
        window.where(F.col("topic") == NOTIFICATION_TOPIC)
        .select("kafka_offset", F.from_json("payload", schema).alias("n"))
        .where("n.aggregate_type = 'Initial Snapshot'")
        .select("kafka_offset", "n.*")
    )
    if notes.where("type = 'COMPLETED'").isEmpty():
        return None
    scanned = F.split_part(F.col("additional_data")["scanned_collection"], F.lit("."), F.lit(2))
    expected = {
        r.source_table: int(r.total)
        for r in notes.where("type = 'TABLE_SCAN_COMPLETED'")
        .groupBy(scanned.alias("source_table"))
        .agg(F.max_by(F.col("additional_data")["total_rows_scanned"], "kafka_offset").alias("total"))
        .collect()
    }

    rows = deduplicate(window.where("source_table IS NOT NULL AND op = 'r'"))
    # If the connector restarted during the copy, only the last attempt counts.
    lsn = rows.agg(F.max("event_lsn")).first()[0]
    if lsn is None:
        return None
    rows = rows.where(F.col("event_lsn") == lsn).withColumn("commit_lsn", F.lit(lsn).cast("bigint"))
    received = {r.source_table: r["count"] for r in rows.groupBy("source_table").count().collect()}
    if any(received.get(table, 0) < total for table, total in expected.items()):
        return None
    return Cut(lsn=lsn, transactions=0, held_back=0), rows
