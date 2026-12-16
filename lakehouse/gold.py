"""Gold: business tables built from silver.trips.

- zone_hour_demand: trips, revenue and averages per zone, hour and service (forecast input).
- daily_service_kpis: per day and service; app rides add wait time (request to pickup) and the
  share of the fare paid to drivers.
- borough_flows: daily trips between boroughs.
Rebuilt per month touched (replaceWhere), so reruns are idempotent and cheap."""

import sys

from pyspark.sql import functions as F

from . import config
from .session import get_spark


def zones(spark):
    path = f"{config.LANDING}/reference/taxi_zone_lookup.csv"
    return (
        spark.read.option("header", True)
        .csv(path)
        .select(
            F.col("LocationID").cast("int").alias("zone"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone_name"),
            F.col("service_zone"),
        )
    )


def _write(df, name: str, where: str | None):
    w = df.write.format("delta").mode("overwrite")
    if where:
        w = w.option("replaceWhere", where)
    if config.ON_DATABRICKS:
        w.saveAsTable(config.table("gold", name))
    else:
        w.save(config.table("gold", name))


def build(months: list[str] | None = None):
    spark = get_spark("gold")
    trips = config.read(spark, "silver", "trips")
    where = None
    if months:
        lo, hi = min(months) + "-01", max(months) + "-01"
        cond = f"pickup_date >= DATE'{lo}' AND pickup_date < add_months(DATE'{hi}', 1)"
        trips = trips.where(cond)
        where = cond
    z = zones(spark)

    demand = (
        trips.groupBy("pickup_date", "pickup_hour", "pu_zone", "service")
        .agg(
            F.count(F.lit(1)).alias("trips"),
            F.round(F.sum("total"), 2).alias("revenue"),
            F.round(F.avg("fare"), 2).alias("avg_fare"),
            F.round(F.avg("miles"), 2).alias("avg_miles"),
            F.round(F.sum("tips") / F.nullif(F.sum("fare"), F.lit(0)), 4).alias("tip_rate"),
        )
        .join(z.select(F.col("zone").alias("pu_zone"), "borough", "zone_name"), "pu_zone", "left")
    )
    _write(demand, "zone_hour_demand", where)

    kpis = trips.groupBy("pickup_date", "service").agg(
        F.count(F.lit(1)).alias("trips"),
        F.round(F.sum("total"), 2).alias("revenue"),
        F.round(F.avg("fare"), 2).alias("avg_fare"),
        F.round(F.percentile_approx(F.unix_timestamp("pickup_ts") - F.unix_timestamp("request_ts"), 0.5), 0).alias(
            "median_wait_s"
        ),
        F.round(F.sum("driver_pay") / F.nullif(F.sum("fare"), F.lit(0)), 4).alias("driver_pay_share"),
        F.round(F.avg(F.col("shared").cast("int")), 4).alias("shared_rate"),
    )
    _write(kpis, "daily_service_kpis", where)

    flows = (
        trips.join(z.select(F.col("zone").alias("pu_zone"), F.col("borough").alias("from_borough")), "pu_zone")
        .join(z.select(F.col("zone").alias("do_zone"), F.col("borough").alias("to_borough")), "do_zone")
        .groupBy("pickup_date", "from_borough", "to_borough")
        .agg(F.count(F.lit(1)).alias("trips"))
    )
    _write(flows, "borough_flows", where)
    print("gold built" + (f" for {months}" if months else ""), flush=True)


if __name__ == "__main__":
    build(sys.argv[1:] or None)
