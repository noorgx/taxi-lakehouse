"""Demand forecast: hourly pickups per zone, 7 days ahead, for the busiest zones.

Direct multi-horizon: features use only lags of 7 days or more, so every hour of the next week is
predicted from known values (no recursive error build-up). Backtest = the last 28 days, compared
with seasonal naive (same hour one week earlier). Tracked in MLflow; registered as `champion`
only when it beats the baseline on WAPE."""

import sys
from datetime import date

import lightgbm as lgb
import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from pyspark.sql import functions as F

from lakehouse import config
from lakehouse.session import get_spark

TOP_ZONES = 50
TEST_DAYS = 28
HORIZON_H = 7 * 24
MODEL_NAME = "zone_demand_forecast"
US_HOLIDAYS = {
    date(*d)
    for d in [
        (2024, 11, 28),
        (2024, 12, 25),
        (2025, 1, 1),
        (2025, 1, 20),
        (2025, 2, 17),
        (2025, 5, 26),
        (2025, 6, 19),
        (2025, 7, 4),
        (2025, 9, 1),
        (2025, 10, 13),
        (2025, 11, 11),
        (2025, 11, 27),
        (2025, 12, 25),
        (2026, 1, 1),
        (2026, 1, 19),
        (2026, 2, 16),
        (2026, 5, 25),
        (2026, 6, 19),
        (2026, 7, 3),
        (2026, 9, 7),
    ]
}
FEATURES = [
    "zone",
    "hour",
    "dow",
    "holiday",
    "lag_168",
    "lag_336",
    "lag_504",
    "mean_4w_same_hour",
    "mean_7d_lagged",
    "zone_level",
]


def load_series(spark) -> pd.DataFrame:
    d = (
        config.read(spark, "gold", "zone_hour_demand")
        .groupBy("pickup_date", "pickup_hour", "pu_zone")
        .agg(F.sum("trips").alias("trips"))
    )
    top = [
        r.pu_zone
        for r in d.groupBy("pu_zone").agg(F.sum("trips").alias("t")).orderBy(F.desc("t")).limit(TOP_ZONES).collect()
    ]
    # Window edges hold a few stray trips (a pickup just past midnight of the next month); zero-filling
    # those days would create fake "no demand" days. Keep only days with at least half the median volume.
    daily = d.groupBy("pickup_date").agg(F.sum("trips").alias("t")).toPandas()
    full_days = daily[daily.t >= 0.5 * daily.t.median()].pickup_date
    d = d.where(F.col("pickup_date").between(full_days.min(), full_days.max()))
    pdf = d.where(F.col("pu_zone").isin(top)).toPandas()
    pdf["ts"] = pd.to_datetime(pdf["pickup_date"]) + pd.to_timedelta(pdf["pickup_hour"], unit="h")
    full = pd.MultiIndex.from_product(
        [top, pd.date_range(pdf["ts"].min().normalize(), pdf["ts"].max().normalize() + pd.Timedelta(hours=23), freq="h")],
        names=["zone", "ts"],
    )
    return pdf.set_index(["pu_zone", "ts"])["trips"].rename_axis(["zone", "ts"]).reindex(full, fill_value=0).reset_index()


def features(s: pd.DataFrame) -> pd.DataFrame:
    s = s.sort_values(["zone", "ts"]).copy()
    g = s.groupby("zone")["trips"]
    for k in (168, 336, 504):
        s[f"lag_{k}"] = g.shift(k)
    s["mean_4w_same_hour"] = (s["lag_168"] + s["lag_336"] + s["lag_504"] + g.shift(672)) / 4
    s["mean_7d_lagged"] = g.transform(lambda x: x.shift(168).rolling(168, min_periods=24).mean())
    s["zone_level"] = g.transform(lambda x: x.shift(168).rolling(24 * 28, min_periods=168).mean())
    s["hour"] = s["ts"].dt.hour
    s["dow"] = s["ts"].dt.dayofweek
    s["holiday"] = s["ts"].dt.date.isin(US_HOLIDAYS).astype(int)
    s["zone"] = s["zone"].astype("category")
    return s


def wape(y, yhat):
    return float(np.abs(y - yhat).sum() / max(np.abs(y).sum(), 1))


def main():
    spark = get_spark("forecast")
    series = load_series(spark)
    data = features(series).dropna(subset=["lag_504", "zone_level"])
    cutoff = data["ts"].max().normalize() - pd.Timedelta(days=TEST_DAYS - 1)
    train, test = data[data["ts"] < cutoff], data[data["ts"] >= cutoff]
    params = {
        "objective": "tweedie",
        "tweedie_variance_power": 1.2,
        "learning_rate": 0.05,
        "num_leaves": 127,
        "min_data_in_leaf": 50,
        "feature_fraction": 0.9,
        "bagging_fraction": 0.8,
        "bagging_freq": 1,
        "verbose": -1,
    }
    mlflow.set_experiment("taxi-demand")
    with mlflow.start_run(run_name="lightgbm-direct-7d") as run:
        model = lgb.train(params, lgb.Dataset(train[FEATURES], train["trips"]), num_boost_round=600)
        pred = np.clip(model.predict(test[FEATURES]), 0, None)
        naive = test["lag_168"].to_numpy()
        busy = test["trips"] >= 20
        m = {
            "wape": wape(test["trips"].to_numpy(), pred),
            "wape_seasonal_naive": wape(test["trips"].to_numpy(), naive),
            "mape_busy_hours": float(np.mean(np.abs(test["trips"][busy] - pred[busy]) / test["trips"][busy])),
            "mape_busy_hours_naive": float(np.mean(np.abs(test["trips"][busy] - naive[busy]) / test["trips"][busy])),
            "train_rows": len(train),
            "test_rows": len(test),
            "zones": TOP_ZONES,
        }
        m["wape_improvement"] = 1 - m["wape"] / m["wape_seasonal_naive"]
        mlflow.log_params(
            {**params, "num_boost_round": 600, "features": ",".join(FEATURES), "test_from": str(cutoff.date())}
        )
        mlflow.log_metrics(m)
        info = mlflow.lightgbm.log_model(
            model, name="model", input_example=test[FEATURES].head(5), registered_model_name=MODEL_NAME
        )
        client = MlflowClient()
        version = info.registered_model_version
        if m["wape"] < m["wape_seasonal_naive"]:
            client.set_registered_model_alias(MODEL_NAME, "champion", version)

        # Next 7 days after the data: features exist because they only look back 7+ days.
        last = series["ts"].max()
        future = pd.MultiIndex.from_product(
            [series["zone"].unique(), pd.date_range(last + pd.Timedelta(hours=1), periods=HORIZON_H, freq="h")],
            names=["zone", "ts"],
        ).to_frame(index=False)
        future["trips"] = np.nan
        fut = features(pd.concat([series, future]))
        fut = fut[fut["ts"] > last]
        fut["forecast"] = np.clip(model.predict(fut[FEATURES]), 0, None).round(1)
        back = test[["zone", "ts", "trips"]].assign(forecast=pred.round(1), seasonal_naive=naive, kind="backtest")
        ahead = fut[["zone", "ts"]].assign(trips=np.nan, forecast=fut["forecast"], seasonal_naive=np.nan, kind="forecast")
        out = pd.concat([back, ahead])
        out["zone"] = out["zone"].astype(int)
        out["model_version"] = int(version)
        spark.createDataFrame(out).write.format("delta").mode("overwrite").option("overwriteSchema", True).save(
            config.table("gold", "demand_forecast")
        )
        print(
            {k: round(v, 4) if isinstance(v, float) else v for k, v in m.items()},
            "run",
            run.info.run_id,
            "version",
            version,
            flush=True,
        )


if __name__ == "__main__":
    sys.exit(main())
