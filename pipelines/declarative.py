"""Lakeflow Declarative Pipeline version of bronze -> silver -> gold (Databricks only).
Uses the same expectation rules as the local pipeline (lakehouse.silver.RULES)."""

import dlt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.bronze import SCHEMAS
from lakehouse.gold import zones
from lakehouse.silver import RULES, finish, from_fhvhv, from_yellow

spark = SparkSession.getActiveSession()  # the pipeline runtime starts the session

LANDING = spark.conf.get("landing")


def _autoloader(source):
    schema = ", ".join(f"`{k}` {v}" for k, v in SCHEMAS[source].items())
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .schema(schema)
        .load(f"{LANDING}/{source}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dlt.table(name="bronze_fhvhv", comment="Raw high-volume for-hire trips, one row per file row")
def bronze_fhvhv():
    return _autoloader("fhvhv")


@dlt.table(name="bronze_yellow", comment="Raw yellow cab trips")
def bronze_yellow():
    return _autoloader("yellow")


DROP = {r.name: r.condition for r in RULES if r.action == "drop"}
WARN = {r.name: r.condition for r in RULES if r.action == "warn"}


@dlt.table(name="trips", comment="Typed, deduplicated trips", cluster_by=["pickup_date", "pu_zone"])
@dlt.expect_all_or_drop(DROP)
@dlt.expect_all(WARN)
def trips():
    app = finish(from_fhvhv(dlt.read_stream("bronze_fhvhv")))
    cab = finish(from_yellow(dlt.read_stream("bronze_yellow")))
    return app.unionByName(cab).withWatermark("pickup_ts", "2 days").dropDuplicatesWithinWatermark(["trip_id"])


@dlt.table(name="zone_hour_demand", comment="Gold: trips and revenue per zone, hour, service")
def zone_hour_demand():
    return (
        dlt.read("trips")
        .groupBy("pickup_date", "pickup_hour", "pu_zone", "service")
        .agg(F.count(F.lit(1)).alias("trips"), F.round(F.sum("total"), 2).alias("revenue"))
        .join(zones(spark).withColumnRenamed("zone", "pu_zone"), "pu_zone", "left")
    )
