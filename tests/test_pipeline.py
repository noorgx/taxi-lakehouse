"""Bronze -> silver -> gold on small synthetic files shaped like TLC data (incl. type drift)."""

from datetime import datetime

import pandas as pd
import pytest


def fhvhv_rows(month: str, n: int, id_dtype="int32"):
    base = datetime.fromisoformat(f"{month}-10 08:00:00")
    df = pd.DataFrame(
        {
            "hvfhs_license_num": ["HV0003", "HV0005"] * (n // 2),
            "dispatching_base_num": "B03404",
            "originating_base_num": "B03404",
            "request_datetime": [base + pd.Timedelta(minutes=int(i)) for i in range(n)],
            "on_scene_datetime": [base + pd.Timedelta(minutes=int(i), seconds=60) for i in range(n)],
            "pickup_datetime": [base + pd.Timedelta(minutes=int(i), seconds=180) for i in range(n)],
            "dropoff_datetime": [base + pd.Timedelta(minutes=int(i) + 20) for i in range(n)],
            "PULocationID": pd.array([132, 161] * (n // 2), dtype=id_dtype),
            "DOLocationID": pd.array([230] * n, dtype=id_dtype),
            "trip_miles": 5.0,
            "trip_time": 1020,
            "base_passenger_fare": 25.0,
            "tolls": 0.0,
            "bcf": 0.7,
            "sales_tax": 2.2,
            "congestion_surcharge": 2.75,
            "airport_fee": 0.0,
            "tips": 3.0,
            "driver_pay": 18.0,
            "shared_request_flag": "N",
            "shared_match_flag": "N",
            "access_a_ride_flag": "N",
            "wav_request_flag": "N",
            "wav_match_flag": "N",
        }
    )
    return df


def test_end_to_end(lake):
    from lakehouse import bronze, config, gold, silver
    from lakehouse.session import get_spark

    spark = get_spark("test")
    pd.DataFrame(
        {
            "LocationID": [132, 161, 230],
            "Borough": ["Queens", "Manhattan", "Manhattan"],
            "Zone": ["JFK Airport", "Midtown Center", "Times Sq"],
            "service_zone": ["Airports", "Yellow Zone", "Yellow Zone"],
        }
    ).to_csv(lake / "landing/reference/taxi_zone_lookup.csv", index=False)

    jan = fhvhv_rows("2025-01", 10)
    jan.loc[0, "dropoff_datetime"] = jan.loc[0, "pickup_datetime"]  # zero duration -> quarantined
    jan.loc[1, "trip_miles"] = 500.0  # impossible distance -> quarantined
    jan.loc[2, "pickup_datetime"] = datetime(2002, 1, 1)  # stray year -> quarantined (and bad order)
    jan.loc[0, "trip_time"] = 0  # real files have zero trip times: rules must not divide by zero (ANSI mode)
    jan = pd.concat([jan, jan.iloc[[5]]])  # a duplicate row in the same file
    jan.to_parquet(lake / "landing/fhvhv/fhvhv_tripdata_2025-01.parquet", coerce_timestamps="us")
    feb = fhvhv_rows("2025-02", 6, id_dtype="int64")  # type drift between months
    feb["brand_new_column"] = "x"  # unknown column -> _rescued_data
    feb.to_parquet(
        lake / "landing/fhvhv/fhvhv_tripdata_2025-02.parquet", coerce_timestamps="us"
    )  # TLC files use microseconds

    s1 = bronze.ingest("fhvhv")
    s2 = bronze.ingest("fhvhv")
    assert (s1["files"], s1["rows"]) == (2, 17)
    assert (s2["files"], s2["skipped"]) == (0, 2)  # rerun does nothing
    b = config.read(spark, "bronze", "fhvhv")
    assert b.where("_rescued_data LIKE '%brand_new_column%'").count() == 6

    silver.run("fhvhv")
    trips = config.read(spark, "silver", "trips")
    assert trips.count() == 13  # 17 - 3 bad - 1 duplicate
    assert trips.select("trip_id").distinct().count() == 13
    assert {r.service for r in trips.select("service").distinct().collect()} == {"uber", "lyft"}
    q = config.read(spark, "quality", "trips_quarantine")
    rules = {r for row in q.select("_failed_rules").collect() for r in row[0]}
    assert {"pickup_before_dropoff", "distance_0_to_200_miles", "pickup_in_file_month"} <= rules
    assert q.count() == 3

    # Reprocessing bronze from scratch (new checkpoint) must not duplicate silver: MERGE on trip_id.
    import shutil

    shutil.rmtree(f"{config.CHECKPOINTS}/silver_trips_fhvhv")
    silver.run("fhvhv")
    assert config.read(spark, "silver", "trips").count() == 13

    # A micro-batch replayed after a crash (same batch id): nothing is written twice.
    q_before = config.read(spark, "quality", "trips_quarantine").count()
    m_before = config.read(spark, "quality", "expectation_metrics").count()
    silver.make_batch_writer("fhvhv")(config.read(spark, "bronze", "fhvhv"), 0)
    assert config.read(spark, "quality", "trips_quarantine").count() == q_before
    assert config.read(spark, "quality", "expectation_metrics").count() == m_before
    assert config.read(spark, "silver", "trips").count() == 13

    m = config.read(spark, "quality", "expectation_metrics")
    assert m.where("rule = 'distance_0_to_200_miles' AND failed > 0").count() >= 1

    gold.build()
    d = config.read(spark, "gold", "zone_hour_demand")
    assert d.agg({"trips": "sum"}).first()[0] == 13
    k = config.read(spark, "gold", "daily_service_kpis").where("service = 'uber'").first()
    assert k.median_wait_s == 180 and k.driver_pay_share == pytest.approx(0.72)
    f = config.read(spark, "gold", "borough_flows").where("from_borough = 'Queens'").agg({"trips": "sum"}).first()[0]
    assert f > 0


def test_expectation_fail_action_stops_batch(lake):
    from lakehouse import expectations
    from lakehouse.expectations import Expectation, ExpectationFailed
    from lakehouse.session import get_spark

    df = get_spark("test").createDataFrame([(1,), (-1,)], "x int")
    with pytest.raises(ExpectationFailed):
        expectations.apply(df, [Expectation("x_positive", "x > 0", action="fail")], "t", 0)
    passed, quarantined, metrics, _ = expectations.apply(df, [Expectation("x_positive", "x > 0")], "t", 0)
    assert (passed.count(), quarantined.count(), metrics[0][5]) == (1, 1, 1)
