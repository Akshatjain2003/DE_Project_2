"""Bronze to silver: apply complete transactions, then publish them all at once.

Iceberg commits one table at a time, so three MERGEs are three separate moments and a reader could
see money leave one table before it arrives in another. Readers therefore never read "the latest"
silver. They read the snapshot ids in the newest row of `control.publications`, and that row is
written last, in one atomic commit.

A crash before that row is written changes nothing for readers. The next run repeats the same work
on top of the half-finished tables. That is safe because every MERGE ignores changes that are older
than the row it would overwrite.
"""

from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import TRANSACTION_TOPIC, failpoint
from .contracts import Contract, check, load_contracts
from .cut import ProtocolError, changes_in_cut, end_markers, find_cut, initial_snapshot, marker_part
from .tables import BRONZE, DRIFT, HISTORY, PUBLICATIONS


@dataclass(frozen=True)
class Publication:
    publication_id: int = 0
    cut_lsn: int | None = None
    floor_batch: int = 0
    snapshots: dict[str, int] = field(default_factory=dict)
    transactions: int = 0
    events: int = 0
    held_back: int = 0


def latest_publication(spark: SparkSession) -> Publication:
    row = spark.table(PUBLICATIONS).orderBy(F.desc("publication_id")).first()
    if row is None:
        return Publication()
    return Publication(**{name: row[name] for name in Publication.__dataclass_fields__})


def apply(spark: SparkSession) -> Publication | None:
    """Move silver forward to the newest consistent cut. Returns None if there is nothing to publish."""
    previous = latest_publication(spark)
    window = spark.table(BRONZE).where(F.col("batch_id") >= previous.floor_batch).cache()
    try:
        if previous.cut_lsn is None:
            found = initial_snapshot(window)
            if found is None:
                return None
            cut, changes = found
        else:
            if not window.where((F.col("op") == "r") & (F.col("event_lsn") > previous.cut_lsn)).isEmpty():
                raise ProtocolError("the connector took a new snapshot; rebuild silver from bronze")
            cut = find_cut(window, previous.cut_lsn)
            if cut is None:
                return None
            changes = changes_in_cut(window, previous.cut_lsn, cut)
        changes = changes.localCheckpoint()  # computed once; the steps below reuse the result

        counts = {r.source_table: r["count"] for r in changes.groupBy("source_table").count().collect()}
        touched = [
            (contract, changes.where(F.col("source_table") == contract.table))
            for contract in load_contracts().values()
            if contract.table in counts
        ]
        for contract, events in touched:  # check everything before changing anything
            record_drift(spark, contract, check(events, contract))
        for contract, events in touched:
            merge_current(spark, events, contract)
            failpoint("between_merges")
            if contract.history:
                merge_history(spark, events, contract)

        failpoint("before_publish")
        return publish(spark, previous, cut, changes, next_floor(window, cut.lsn))
    finally:
        window.unpersist()


def typed(events: DataFrame, contract: Contract) -> DataFrame:
    """Parse the row image. A delete has none, so it keeps the key and leaves every other column NULL."""
    row = F.from_json("after", contract.ddl)
    key = F.get_json_object("row_key", f"$.{contract.key}").cast(contract.columns[contract.key]["type"])
    others = [F.col(f"row.{name}").alias(name) for name in contract.names if name != contract.key]
    return events.withColumn("row", row).select(
        key.alias(contract.key),
        *others,
        "event_lsn",
        "commit_lsn",
        "commit_ts",
        (F.col("op") == "d").alias("is_deleted"),
    )


def merge_current(spark: SparkSession, events: DataFrame, contract: Contract) -> None:
    """Upsert the last change of each key. Deletes stay as tombstones so a replay cannot revive a row."""
    by_key = Window.partitionBy(contract.key)
    latest = (
        typed(events, contract)
        .withColumn("created_commit_lsn", F.min("commit_lsn").over(by_key))
        .withColumn("rn", F.row_number().over(by_key.orderBy(F.desc("event_lsn"))))
        .where("rn = 1")
    )
    latest.createOrReplaceTempView("latest_changes")
    columns = contract.names
    updates = ", ".join(f"t.{c} = s.{c}" for c in columns if c != contract.key)
    spark.sql(f"""
        MERGE INTO lake.silver.{contract.table} t USING latest_changes s
        ON t.{contract.key} = s.{contract.key}
        WHEN MATCHED AND s.event_lsn >= t._event_lsn THEN UPDATE SET
            {updates}, t._event_lsn = s.event_lsn, t._commit_lsn = s.commit_lsn,
            t._commit_ts = s.commit_ts, t._is_deleted = s.is_deleted
        WHEN NOT MATCHED THEN INSERT
            ({", ".join(columns)}, _event_lsn, _commit_lsn, _created_commit_lsn, _commit_ts, _is_deleted)
            VALUES ({", ".join("s." + c for c in columns)},
                    s.event_lsn, s.commit_lsn, s.created_commit_lsn, s.commit_ts, s.is_deleted)""")


def merge_history(spark: SparkSession, events: DataFrame, contract: Contract) -> None:
    """Keep one row per version (SCD type 2), dated by commit position as well as by clock."""
    key = contract.key
    last_in_transaction = Window.partitionBy(key, "commit_lsn").orderBy(F.desc("event_lsn"))
    new = (
        typed(events, contract)
        .withColumn("rn", F.row_number().over(last_in_transaction))
        .where("rn = 1")
        .select(
            *contract.names,
            F.col("commit_lsn").alias("valid_from_lsn"),
            F.col("commit_ts").alias("valid_from"),
            F.col("event_lsn").alias("_event_lsn"),
            F.col("is_deleted").alias("_is_deleted"),
        )
    )
    known = spark.table(HISTORY).join(new.select(key).distinct(), key, "left_semi").select(new.columns)
    versions = Window.partitionBy(key).orderBy("valid_from_lsn")
    timeline = (
        known.unionByName(new)
        .dropDuplicates([key, "valid_from_lsn"])
        .withColumn("valid_to_lsn", F.lead("valid_from_lsn").over(versions))
        .withColumn("valid_to", F.lead("valid_from").over(versions))
    )
    timeline.createOrReplaceTempView("timeline")
    columns = ", ".join(timeline.columns)
    spark.sql(f"""
        MERGE INTO {HISTORY} t USING timeline s
        ON t.{key} = s.{key} AND t.valid_from_lsn = s.valid_from_lsn
        WHEN MATCHED AND NOT (t.valid_to_lsn <=> s.valid_to_lsn) THEN UPDATE SET
            t.valid_to_lsn = s.valid_to_lsn, t.valid_to = s.valid_to
        WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({", ".join("s." + c for c in timeline.columns)})""")


def next_floor(window: DataFrame, cut_lsn: int) -> int:
    """Oldest batch with a change or marker the cut leaves out, so later runs skip what is done."""
    markers = end_markers(window)
    applied = markers.where(F.col("commit_lsn") <= cut_lsn).select("xid")
    waiting_changes = (
        window.where("source_table IS NOT NULL AND op IN ('c', 'u', 'd')")
        .join(applied, "xid", "left_anti")
        .select("batch_id")
    )
    marker_lsn = marker_part(F.get_json_object("payload", "$.id"), 2)
    waiting_markers = window.where((F.col("topic") == TRANSACTION_TOPIC) & (marker_lsn > cut_lsn)).select(
        "batch_id"
    )
    floor = waiting_changes.union(waiting_markers).agg(F.min("batch_id")).first()[0]
    if floor is not None:
        return floor
    return window.agg(F.max("batch_id")).first()[0] + 1


def record_drift(spark: SparkSession, contract: Contract, columns: list[str]) -> None:
    if not columns:
        return
    recorded = spark.table(DRIFT).where(F.col("source_table") == contract.table).collect()
    for name in set(columns) - {r.column_name for r in recorded}:
        print(f"schema drift: {contract.table}.{name} is new; recorded and ignored", flush=True)
        spark.createDataFrame([(contract.table, name)], "source_table STRING, column_name STRING").withColumn(
            "first_seen", F.current_timestamp()
        ).writeTo(DRIFT).append()


def silver_tables() -> list[str]:
    return [*load_contracts(), "customers_history"]


def publish(spark: SparkSession, previous: Publication, cut, changes: DataFrame, floor: int) -> Publication:
    heads = " UNION ALL ".join(
        f"SELECT '{table}' AS name, snapshot_id FROM lake.silver.{table}.refs WHERE name = 'main'"
        for table in silver_tables()
    )
    # A table that has never had a row has no snapshot, so it is absent here.
    snapshots = {r.name: r.snapshot_id for r in spark.sql(heads).collect()}
    events, commit_ts = changes.agg(F.count("*"), F.max("commit_ts")).first()
    publication = Publication(
        publication_id=previous.publication_id + 1,
        cut_lsn=cut.lsn,
        floor_batch=floor,
        snapshots=snapshots,
        transactions=cut.transactions,
        events=events,
        held_back=cut.held_back,
    )
    schema = spark.table(PUBLICATIONS).drop("published_at").schema
    row = [(*[getattr(publication, n) for n in Publication.__dataclass_fields__], commit_ts)]
    spark.createDataFrame(row, schema).withColumn("published_at", F.current_timestamp()).writeTo(
        PUBLICATIONS
    ).append()
    return publication


def read_published(spark: SparkSession, table: str, publication: Publication | None = None) -> DataFrame:
    """A silver table exactly as it was published."""
    publication = publication or latest_publication(spark)
    if table not in publication.snapshots:
        return spark.table(f"lake.silver.{table}").limit(0)
    return spark.read.option("versionAsOf", publication.snapshots[table]).table(f"lake.silver.{table}")
