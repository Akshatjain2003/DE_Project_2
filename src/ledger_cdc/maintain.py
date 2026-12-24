"""Table upkeep: small files are merged and old snapshots are dropped."""

from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession

from .silver import silver_tables

KEEP_DAYS = 7


def maintain(spark: SparkSession, keep_days: float = KEEP_DAYS) -> dict[str, dict]:
    """Rows and published snapshots newer than `keep_days` are never touched.

    Readers always use the newest publication, whose snapshots are far younger than that, or are
    still the current snapshot of a table that has not changed.
    """
    cutoff = datetime.now(UTC) - timedelta(days=keep_days)
    report = {}
    for table in ["bronze.changes", *(f"silver.{t}" for t in silver_tables())]:
        compacted = spark.sql(f"""
            CALL lake.system.rewrite_data_files(table => '{table}', options => map('min-input-files', '5'))
            """).first()
        expired = spark.sql(f"""
            CALL lake.system.expire_snapshots(
                table => '{table}',
                older_than => TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}',
                retain_last => 5)""").first()
        report[table] = {
            "files_merged": compacted.rewritten_data_files_count,
            "files_written": compacted.added_data_files_count,
            "files_deleted": expired.deleted_data_files_count,
        }
    return report
