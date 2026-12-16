"""Bronze: raw TLC files into Delta, exactly once per file.

On Databricks this is Auto Loader (cloudFiles, schema rescue). Locally the same contract is kept
by a file log table: each landed file is read once with its own schema, cast to the canonical
bronze schema, and columns the schema does not know go to `_rescued_data` as JSON. TLC changes
column types between months (ints become doubles, ids become int64), which a single-schema
file stream cannot read."""

import os
import sys
from datetime import UTC, datetime

from pyspark.sql import functions as F

from . import config
from .session import get_spark

SCHEMAS = {
    "fhvhv": {
        "hvfhs_license_num": "string",
        "dispatching_base_num": "string",
        "originating_base_num": "string",
        "request_datetime": "timestamp_ntz",
        "on_scene_datetime": "timestamp_ntz",
        "pickup_datetime": "timestamp_ntz",
        "dropoff_datetime": "timestamp_ntz",
        "PULocationID": "int",
        "DOLocationID": "int",
        "trip_miles": "double",
        "trip_time": "long",
        "base_passenger_fare": "double",
        "tolls": "double",
        "bcf": "double",
        "sales_tax": "double",
        "congestion_surcharge": "double",
        "airport_fee": "double",
        "tips": "double",
        "driver_pay": "double",
        "shared_request_flag": "string",
        "shared_match_flag": "string",
        "access_a_ride_flag": "string",
        "wav_request_flag": "string",
        "wav_match_flag": "string",
        "cbd_congestion_fee": "double",
    },
    "yellow": {
        "VendorID": "int",
        "tpep_pickup_datetime": "timestamp_ntz",
        "tpep_dropoff_datetime": "timestamp_ntz",
        "passenger_count": "double",
        "trip_distance": "double",
        "RatecodeID": "double",
        "store_and_fwd_flag": "string",
        "PULocationID": "int",
        "DOLocationID": "int",
        "payment_type": "long",
        "fare_amount": "double",
        "extra": "double",
        "mta_tax": "double",
        "tip_amount": "double",
        "tolls_amount": "double",
        "improvement_surcharge": "double",
        "total_amount": "double",
        "congestion_surcharge": "double",
        "Airport_fee": "double",
        "cbd_congestion_fee": "double",
    },
}
LOG = ("bronze", "_file_log")


def _canonical(df, source: str, path: str):
    schema = SCHEMAS[source]
    lower = {c.lower(): c for c in df.columns}
    cols = []
    for name, typ in schema.items():
        src = lower.get(name.lower())
        cols.append((F.col(src).cast(typ) if src else F.lit(None).cast(typ)).alias(name))
    known = {n.lower() for n in schema}
    extra = [c for c in df.columns if c.lower() not in known]
    rescued = F.to_json(F.struct(*[F.col(c) for c in extra])) if extra else F.lit(None).cast("string")
    return df.select(
        *cols,
        rescued.alias("_rescued_data"),
        F.lit(path).alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )


def _logged(spark) -> set[tuple[str, int]]:
    if not config.exists(spark, *LOG):
        return set()
    return {(r.path, r.size) for r in config.read(spark, *LOG).select("path", "size").collect()}


def ingest(source: str, limit: int | None = None) -> dict:
    """Load every landed file of one source not yet in the file log. Safe to rerun."""
    spark = get_spark(f"bronze-{source}")
    folder = f"{config.LANDING}/{source}"
    done = _logged(spark)
    files = sorted(
        (os.path.join(folder, f), os.path.getsize(os.path.join(folder, f)))
        for f in os.listdir(folder)
        if f.endswith(".parquet")
    )
    todo = [(p, s) for p, s in files if (p, s) not in done][:limit]
    target = config.table("bronze", source)
    stats = {"source": source, "files": 0, "rows": 0, "skipped": len(files) - len(todo)}
    for path, size in todo:
        df = _canonical(spark.read.parquet(path), source, path)
        rows = df.count()
        # Write the data and then the log entry; a crash between the two re-ingests one file, which
        # silver's MERGE on trip_id absorbs (at-least-once into bronze, exactly-once into silver).
        df.write.format("delta").mode("append").option("mergeSchema", "false").save(target)
        spark.createDataFrame(
            [(path, size, rows, datetime.now(UTC))], "path string, size long, rows long, at timestamp"
        ).write.format("delta").mode("append").save(config.table(*LOG))
        stats["files"] += 1
        stats["rows"] += rows
        print(f"bronze {source}: {os.path.basename(path)} {rows:,} rows", flush=True)
    return stats


def ingest_databricks(source: str):
    """Databricks path: Auto Loader with schema rescue, trigger once per run."""
    spark = get_spark()
    schema = ", ".join(f"`{k}` {v}" for k, v in SCHEMAS[source].items())
    (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .schema(schema)
        .load(f"{config.LANDING}/{source}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .writeStream.option("checkpointLocation", f"{config.CHECKPOINTS}/bronze_{source}")
        .trigger(availableNow=True)
        .toTable(config.table("bronze", source))
        .awaitTermination()
    )


if __name__ == "__main__":
    for src in sys.argv[1:] or ["yellow", "fhvhv"]:
        print(ingest_databricks(src) if config.ON_DATABRICKS else ingest(src))
