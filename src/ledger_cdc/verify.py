"""Check the lakehouse against the source and against the laws of bookkeeping."""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import config
from .contracts import load_contracts
from .cut import end_markers, streamed_changes
from .silver import Publication, read_published
from .tables import BRONZE, PUBLICATIONS


def source_table(spark: SparkSession, table: str, columns: list[str]) -> DataFrame:
    import psycopg

    contract = load_contracts().get(table)
    with psycopg.connect(config.PG_DSN) as conn:
        rows = conn.execute(f"SELECT {', '.join(columns)} FROM {table}").fetchall()
    if contract:
        ddl = ", ".join(f"{c} {contract.columns[c]['type']}" for c in columns)
    else:
        ddl = "seq BIGINT, xid BIGINT, op STRING, customer_id BIGINT, city STRING, risk_tier STRING"
    return spark.createDataFrame(rows, ddl)


def compare_current(spark: SparkSession) -> dict[str, dict[str, int]]:
    """Every row and column against Postgres, in both directions. Hashed columns cannot be compared."""
    result = {}
    for contract in load_contracts().values():
        columns = contract.public_columns
        source = source_table(spark, contract.table, columns).cache()
        lake = read_published(spark, contract.table).where("NOT _is_deleted").select(columns).cache()
        result[contract.table] = {
            "source_rows": source.count(),
            "lake_rows": lake.count(),
            "missing_or_different": source.exceptAll(lake).count(),
            "extra_or_different": lake.exceptAll(source).count(),
        }
    return result


def compare_history(spark: SparkSession) -> dict[str, int]:
    """Every customer version against the trigger log. The history keeps the last change per transaction."""
    audit = source_table(spark, "customer_audit", ["seq", "xid", "op", "customer_id", "city", "risk_tier"])
    last = Window.partitionBy("customer_id", "xid").orderBy(F.desc("seq"))
    order = Window.partitionBy("customer_id").orderBy("seq")
    is_delete = F.col("op") == "DELETE"
    truth = (
        audit.withColumn("rn", F.row_number().over(last))
        .where("rn = 1")
        .select(
            "customer_id",
            F.row_number().over(order).alias("version"),
            F.when(~is_delete, F.col("city")).alias("city"),
            F.when(~is_delete, F.col("risk_tier")).alias("risk_tier"),
        )
    )
    versions = Window.partitionBy("customer_id").orderBy("valid_from_lsn")
    lake = read_published(spark, "customers_history").select(
        "customer_id", F.row_number().over(versions).alias("version"), "city", "risk_tier"
    )
    return {
        "source_versions": truth.count(),
        "lake_versions": lake.count(),
        "missing_or_different": truth.exceptAll(lake).count(),
        "extra_or_different": lake.exceptAll(truth).count(),
    }


def money_errors(accounts: DataFrame, transfers: DataFrame) -> tuple[int, int]:
    """How far the total is off, and how many accounts disagree with their own transfers."""
    settled = transfers.where("status = 'settled'")
    moves = settled.select(
        F.col("from_account_id").alias("account_id"), (-F.col("amount_paise")).alias("move")
    ).unionAll(
        settled.select(F.col("to_account_id").alias("account_id"), F.col("amount_paise").alias("move"))
    )
    checked = accounts.join(
        moves.groupBy("account_id").agg(F.sum("move").alias("moved")), "account_id", "left"
    )
    drift = F.col("balance_paise") - F.col("opening_balance_paise")
    total, wrong = checked.agg(
        F.coalesce(F.sum(drift), F.lit(0)), F.count_if(drift != F.coalesce("moved", F.lit(0)))
    ).first()
    return int(total), int(wrong)


def audit_publications(spark: SparkSession) -> list[dict]:
    """Go back to every version readers were ever given and check that its books balance."""
    audited = []
    for row in spark.table(PUBLICATIONS).orderBy("publication_id").collect():
        publication = Publication(**{n: row[n] for n in Publication.__dataclass_fields__})
        off_by, wrong = money_errors(
            read_published(spark, "accounts", publication), read_published(spark, "transfers", publication)
        )
        audited.append(
            {
                "publication_id": row.publication_id,
                "transactions": row.transactions,
                "events": row.events,
                "held_back": row.held_back,
                "lag_seconds": (row.published_at - row.source_commit_ts).total_seconds(),
                "total_off_by_paise": off_by,
                "accounts_wrong": wrong,
            }
        )
    return audited


def audit_naive(spark: SparkSession) -> list[dict]:
    """What readers would have seen if each batch had been merged as soon as it arrived.

    This replays the same bronze batches through the usual design: keep the newest change of each
    key, no waiting for complete transactions.
    """
    log = spark.table(BRONZE).where("op IN ('r', 'c', 'u', 'd')").cache()
    batches = [r.batch_id for r in log.select("batch_id").distinct().orderBy("batch_id").collect()]
    contracts = load_contracts()

    def newest(table: str, batch: int) -> DataFrame:
        order = Window.partitionBy("row_key").orderBy(F.desc("event_lsn"))
        return (
            log.where((F.col("source_table") == table) & (F.col("batch_id") <= batch))
            .withColumn("rn", F.row_number().over(order))
            .where("rn = 1 AND op != 'd'")
            .select(F.from_json("after", contracts[table].ddl).alias("row"))
            .select("row.*")
        )

    result = []
    for batch in batches:
        off_by, wrong = money_errors(newest("accounts", batch), newest("transfers", batch))
        result.append({"batch_id": batch, "total_off_by_paise": off_by, "accounts_wrong": wrong})
    log.unpersist()
    return result


def stream_stats(spark: SparkSession) -> dict[str, int]:
    """How rough the change stream really was."""
    log = spark.table(BRONZE)
    raw = log.where("source_table IS NOT NULL AND op IN ('c', 'u', 'd')")
    changes = streamed_changes(log).cache()
    markers = end_markers(log).cache()
    # A transaction is split when its changes reached bronze in more than one batch.
    split = changes.groupBy("xid").agg(F.count_distinct("batch_id").alias("n")).where("n > 1").count()
    # An overlap: a change written before an earlier-committed transaction had finished.
    ordered = Window.orderBy("commit_lsn").rowsBetween(Window.unboundedPreceding, -1)
    spans = changes.join(markers, "xid").groupBy("xid", "commit_lsn").agg(F.min("event_lsn").alias("first"))
    overlapping = (
        spans.withColumn("previous_commit", F.max("commit_lsn").over(ordered))
        .where("first < previous_commit")
        .count()
    )
    return {
        "change_events": raw.count(),
        "duplicate_events": raw.count() - changes.count(),
        "transactions": markers.count(),
        "transactions_split_across_batches": split,
        "transactions_overlapping_another": overlapping,
    }
