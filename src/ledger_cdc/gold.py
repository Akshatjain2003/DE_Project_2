"""Silver to gold with dbt, reading only published snapshots."""

import json
import os

from pyspark.sql import SparkSession

from . import config
from .silver import latest_publication


def build(spark: SparkSession, command: str = "build") -> None:
    """Run dbt in this process, so that it uses this Spark session and its Iceberg catalog."""
    from dbt.cli.main import dbtRunner

    publication = latest_publication(spark)
    if not publication.snapshots:
        raise RuntimeError("nothing has been published yet")
    os.environ["DBT_PROFILES_DIR"] = str(config.DBT_DIR)
    variables = json.dumps({"snapshots": publication.snapshots})
    result = dbtRunner().invoke([command, "--project-dir", str(config.DBT_DIR), "--vars", variables])
    if not result.success:
        raise RuntimeError(f"dbt {command} failed: {result.exception or 'see the log above'}")
