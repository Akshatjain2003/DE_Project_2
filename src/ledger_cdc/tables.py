"""Iceberg table definitions."""

from pyspark.sql import SparkSession

from .contracts import load_contracts

BRONZE = "lake.bronze.changes"
PUBLICATIONS = "lake.control.publications"
DRIFT = "lake.control.schema_drift"
HISTORY = "lake.silver.customers_history"

META = """
    _event_lsn BIGINT COMMENT 'WAL position of the change; stops old events overwriting new ones',
    _commit_lsn BIGINT COMMENT 'WAL position of the commit; the global order of transactions',
    _created_commit_lsn BIGINT COMMENT 'Commit position of the first change seen for this key',
    _commit_ts TIMESTAMP,
    _is_deleted BOOLEAN
"""

MERGE_ON_READ = "TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='merge-on-read')"


def create_tables(spark: SparkSession) -> None:
    for namespace in ("bronze", "silver", "gold", "control"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{namespace}")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {BRONZE} (
            batch_id BIGINT, topic STRING, kafka_partition INT, kafka_offset BIGINT,
            source_table STRING COMMENT 'NULL for transaction markers and notifications',
            op STRING, event_lsn BIGINT, xid BIGINT, commit_ts TIMESTAMP,
            row_key STRING, after STRING, payload STRING, ingested_at TIMESTAMP
        ) USING iceberg TBLPROPERTIES ('format-version'='2')""")

    for contract in load_contracts().values():
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS lake.silver.{contract.table} ({contract.ddl}, {META})
            USING iceberg {MERGE_ON_READ}""")

    customers = load_contracts()["customers"]
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {HISTORY} (
            {customers.ddl},
            valid_from_lsn BIGINT, valid_to_lsn BIGINT,
            valid_from TIMESTAMP, valid_to TIMESTAMP,
            _event_lsn BIGINT, _is_deleted BOOLEAN
        ) USING iceberg {MERGE_ON_READ}""")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {PUBLICATIONS} (
            publication_id BIGINT,
            cut_lsn BIGINT COMMENT 'Every transaction committed up to here is included, none after',
            floor_batch BIGINT COMMENT 'Oldest bronze batch that still holds unapplied changes',
            snapshots MAP<STRING, BIGINT> COMMENT 'Iceberg snapshot of each silver table to read',
            transactions BIGINT, events BIGINT, held_back BIGINT,
            source_commit_ts TIMESTAMP, published_at TIMESTAMP
        ) USING iceberg""")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DRIFT} (
            source_table STRING, column_name STRING, first_seen TIMESTAMP
        ) USING iceberg""")
