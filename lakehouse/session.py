"""One Spark session factory for local runs. On Databricks the runtime provides `spark`
(Delta, Unity Catalog and Kafka built in), so jobs call get_spark() and this file is unused."""

import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"


def spark(app: str = "lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "12g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "64"))
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.sql.warehouse.dir", os.environ.get("WAREHOUSE", "/data/warehouse"))
        .config("spark.ui.showConsoleProgress", "false")
        # Scratch (shuffle, disk cache) on the data volume, not the container's disk: inside Docker
        # Desktop that disk is a VHDX that grows and never shrinks on its own.
        .config("spark.local.dir", os.environ.get("SPARK_LOCAL_DIRS", "/tmp"))
    )
    s = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PKG]).getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s


def get_spark(app: str = "lakehouse") -> SparkSession:
    active = SparkSession.getActiveSession()
    return active if active is not None else spark(app)
