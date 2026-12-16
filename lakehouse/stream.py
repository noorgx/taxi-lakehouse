"""Live path: Kafka events -> bronze.trip_events (raw, append) and gold.live_zone_demand
(5-minute windows per zone, deduplicated within a 10-minute watermark). Each micro-batch records
its end-to-end lag (producer timestamp to commit) in quality.stream_lag."""

import sys

from pyspark.sql import functions as F

from . import config
from .session import get_spark

SCHEMA = (
    "event_id string, service string, pickup_ts timestamp, pu_zone int, do_zone int, miles double, "
    "fare double, produced_at timestamp"
)


def _ensure(spark, df, layer, name):
    if not config.exists(spark, layer, name):
        df.limit(0).write.format("delta").save(config.table(layer, name))


def run(seconds: int = 180):
    spark = get_spark("stream")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA)
        .option("subscribe", config.TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 200_000)
        .load()
    )
    events = raw.select(
        F.col("value").cast("string").alias("json"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("partition"),
        F.col("offset"),
    )

    bronze = (
        events.writeStream.format("delta")
        .option("checkpointLocation", f"{config.CHECKPOINTS}/bronze_trip_events")
        .trigger(processingTime="5 seconds")
        .start(config.table("bronze", "trip_events"))
    )

    parsed = (
        events.select(F.from_json("json", SCHEMA).alias("e"), "kafka_ts")
        .select("e.*", "kafka_ts")
        .withWatermark("pickup_ts", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    windows = (
        parsed.groupBy(F.window("pickup_ts", "5 minutes").alias("w"), "pu_zone")
        .agg(
            F.count(F.lit(1)).alias("trips"),
            F.round(F.sum("fare"), 2).alias("fares"),
            F.max("produced_at").alias("last_produced_at"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "pu_zone",
            "trips",
            "fares",
            "last_produced_at",
        )
    )

    def upsert(batch, batch_id):
        s = batch.sparkSession
        b = batch.withColumn("updated_at", F.current_timestamp()).cache()
        if b.isEmpty():
            b.unpersist()
            return
        _ensure(s, b, "gold", "live_zone_demand")
        (
            config.delta_table(s, "gold", "live_zone_demand")
            .alias("t")
            .merge(b.alias("s"), "t.window_start = s.window_start AND t.pu_zone = s.pu_zone")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        lag = b.select(
            F.expr("percentile_approx(unix_millis(updated_at) - unix_millis(last_produced_at), 0.5)").alias("p50"),
            F.expr("percentile_approx(unix_millis(updated_at) - unix_millis(last_produced_at), 0.95)").alias("p95"),
            F.sum("trips").alias("trips_in_batch"),
        )
        lag.withColumn("batch_id", F.lit(batch_id)).withColumn("at", F.current_timestamp()).write.format("delta").mode(
            "append"
        ).save(config.table("quality", "stream_lag"))
        b.unpersist()

    gold = (
        windows.writeStream.foreachBatch(upsert)
        .outputMode("update")
        .option("checkpointLocation", f"{config.CHECKPOINTS}/gold_live_zone_demand")
        .trigger(processingTime="5 seconds")
        .start()
    )
    gold.awaitTermination(seconds)
    bronze.stop()
    gold.stop()


if __name__ == "__main__":
    run(int(sys.argv[1]) if len(sys.argv) > 1 else 180)
