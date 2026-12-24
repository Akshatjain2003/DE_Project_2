"""One Spark session with the Iceberg catalog `lake` as the default catalog."""

from pyspark.sql import SparkSession

from . import config

PACKAGES = [
    "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4",
    "org.postgresql:postgresql:42.7.8",
]


def get_spark(app: str = "ledger-cdc", conf: dict[str, str] | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .master("local[4]")
        .config("spark.jars.packages", ",".join(PACKAGES))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.warehouse", config.WAREHOUSE)
        # Another process may have written the table, so always read the latest metadata.
        .config("spark.sql.catalog.lake.cache-enabled", "false")
        .config("spark.sql.defaultCatalog", "lake")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "3g")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if config.CATALOG_TYPE == "jdbc":
        builder = (
            builder.config("spark.sql.catalog.lake.type", "jdbc")
            .config("spark.sql.catalog.lake.uri", config.CATALOG_URI)
            .config("spark.sql.catalog.lake.jdbc.user", config.CATALOG_USER)
            .config("spark.sql.catalog.lake.jdbc.password", config.CATALOG_PASSWORD)
            .config("spark.sql.catalog.lake.jdbc.schema-version", "V1")
        )
    else:
        builder = builder.config("spark.sql.catalog.lake.type", config.CATALOG_TYPE)
    for name, value in (conf or {}).items():
        builder = builder.config(name, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
