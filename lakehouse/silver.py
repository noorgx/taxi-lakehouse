"""Silver: one typed, deduplicated `trips` table for yellow cabs and app-based rides.

Streams from each bronze Delta table (only new rows per run), applies expectations, quarantines
the failures with their rule names, and MERGEs on a stable trip_id so reprocessing a file never
creates duplicates."""

import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import config, expectations
from .expectations import Expectation
from .session import get_spark

RULES = [
    Expectation("pickup_before_dropoff", "dropoff_ts > pickup_ts"),
    Expectation("duration_under_6h", "duration_s BETWEEN 30 AND 21600"),
    Expectation(
        "pickup_in_file_month", "pickup_ts >= file_month - INTERVAL 1 DAY AND pickup_ts < file_month + INTERVAL 32 DAYS"
    ),
    Expectation("distance_0_to_200_miles", "miles > 0 AND miles < 200"),
    Expectation("fare_not_negative", "fare >= 0 AND fare < 2000"),
    Expectation("valid_pickup_zone", "pu_zone BETWEEN 1 AND 265"),  # 264 unknown, 265 outside NYC: real trips
    Expectation("valid_dropoff_zone", "do_zone BETWEEN 1 AND 265"),
    Expectation("speed_under_90_mph", "try_divide(miles, duration_s / 3600.0) < 90", action="warn"),
]

SILVER_COLS = [
    "trip_id",
    "service",
    "pickup_ts",
    "dropoff_ts",
    "request_ts",
    "pu_zone",
    "do_zone",
    "miles",
    "duration_s",
    "fare",
    "tips",
    "tolls",
    "total",
    "driver_pay",
    "shared",
    "pickup_date",
    "pickup_hour",
    "_source_file",
    "file_month",
]


def _file_month(col):
    return F.to_timestamp(F.regexp_extract(col, r"(\d{4}-\d{2})\.parquet$", 1), "yyyy-MM")


def from_fhvhv(df: DataFrame) -> DataFrame:
    service = F.coalesce(
        F.element_at(
            F.create_map(*[x for k, v in config.SERVICES.items() for x in (F.lit(k), F.lit(v))]), F.col("hvfhs_license_num")
        ),
        F.lit("other_app"),
    )
    fare = F.col("base_passenger_fare")
    total = sum(
        F.coalesce(F.col(c), F.lit(0.0))
        for c in [
            "base_passenger_fare",
            "tolls",
            "bcf",
            "sales_tax",
            "congestion_surcharge",
            "airport_fee",
            "tips",
            "cbd_congestion_fee",
        ]
    )
    return df.select(
        service.alias("service"),
        F.col("pickup_datetime").alias("pickup_ts"),
        F.col("dropoff_datetime").alias("dropoff_ts"),
        F.col("request_datetime").alias("request_ts"),
        F.col("PULocationID").alias("pu_zone"),
        F.col("DOLocationID").alias("do_zone"),
        F.col("trip_miles").alias("miles"),
        F.col("trip_time").alias("duration_s"),
        fare.alias("fare"),
        F.col("tips"),
        F.col("tolls"),
        total.alias("total"),
        F.col("driver_pay"),
        (F.col("shared_match_flag") == "Y").alias("shared"),
        F.col("_source_file"),
    )


def from_yellow(df: DataFrame) -> DataFrame:
    return df.select(
        F.lit("yellow").alias("service"),
        F.col("tpep_pickup_datetime").alias("pickup_ts"),
        F.col("tpep_dropoff_datetime").alias("dropoff_ts"),
        F.lit(None).cast("timestamp_ntz").alias("request_ts"),
        F.col("PULocationID").alias("pu_zone"),
        F.col("DOLocationID").alias("do_zone"),
        F.col("trip_distance").alias("miles"),
        (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")).alias("duration_s"),
        F.col("fare_amount").alias("fare"),
        F.col("tip_amount").alias("tips"),
        F.col("tolls_amount").alias("tolls"),
        F.col("total_amount").alias("total"),
        F.lit(None).cast("double").alias("driver_pay"),
        F.lit(False).alias("shared"),
        F.col("_source_file"),
    )


def finish(df: DataFrame) -> DataFrame:
    key = F.concat_ws("|", "service", "pickup_ts", "dropoff_ts", "pu_zone", "do_zone", "miles", "fare")
    return (
        df.withColumn("trip_id", F.sha2(key, 256).substr(1, 32))
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .withColumn("file_month", _file_month(F.col("_source_file")))
        .select(*SILVER_COLS)
    )


def _ensure(spark, layer, name, df, cluster_by=None):
    if config.exists(spark, layer, name):
        return
    w = df.limit(0).write.format("delta")
    if cluster_by:
        w = w.clusterBy(*cluster_by)
    if config.ON_DATABRICKS:
        w.saveAsTable(config.table(layer, name))
    else:
        w.save(config.table(layer, name))


def make_batch_writer(source: str):
    def write(batch: DataFrame, batch_id: int):
        spark = batch.sparkSession
        shaped = finish(from_fhvhv(batch) if source == "fhvhv" else from_yellow(batch))
        passed, quarantined, metrics, checked = expectations.apply(shaped, RULES, f"silver.trips[{source}]", batch_id)
        # Within one batch the same trip can appear twice (TLC duplicates): keep one before the MERGE.
        passed = passed.dropDuplicates(["trip_id"])
        _ensure(spark, "silver", "trips", passed, cluster_by=["pickup_date", "pu_zone"])
        lo, hi = passed.agg(F.min("pickup_date"), F.max("pickup_date")).first()
        if lo is not None:
            # Literal date bounds let Delta skip every file outside this batch's dates; without them
            # each MERGE scans the whole (growing) table.
            cond = (
                f"t.pickup_date BETWEEN DATE'{lo}' AND DATE'{hi}' "
                "AND t.trip_id = s.trip_id AND t.pickup_date = s.pickup_date"
            )
            (
                config.delta_table(spark, "silver", "trips")
                .alias("t")
                .merge(passed.alias("s"), cond)
                .whenNotMatchedInsertAll()
                .execute()
            )
        q = quarantined.withColumn("_quarantined_at", F.current_timestamp())
        _ensure(spark, "quality", "trips_quarantine", q)
        # Appends are made idempotent per (stream, batch): if the job dies after this point but before
        # the checkpoint commit, the replayed batch is skipped here (the MERGE above is idempotent anyway).
        app_id = f"silver_trips_{source}"
        w = q.write.format("delta").mode("append").option("txnAppId", app_id).option("txnVersion", batch_id)
        w.saveAsTable(config.table("quality", "trips_quarantine")) if config.ON_DATABRICKS else w.save(
            config.table("quality", "trips_quarantine")
        )
        expectations.write_metrics(spark, metrics, app_id)
        checked.unpersist()
        failed = {m[2]: m[5] for m in metrics}
        print(f"silver {source} batch {batch_id}: {metrics[0][4]:,} rows, failed {failed}", flush=True)

    return write


def run(source: str, max_bytes: str = "512m"):
    spark = get_spark(f"silver-{source}")
    stream = config.read_stream(spark, "bronze", source, maxBytesPerTrigger=max_bytes)
    q = (
        stream.writeStream.foreachBatch(make_batch_writer(source))
        .option("checkpointLocation", f"{config.CHECKPOINTS}/silver_trips_{source}")
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination()


if __name__ == "__main__":
    for src in sys.argv[1:] or ["yellow", "fhvhv"]:
        run(src)
