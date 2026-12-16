import time

import lightgbm as lgb
import numpy as np
import pandas as pd

from lakehouse.session import get_spark
from ml import forecast as f

t = time.time()
spark = get_spark("debug")
series = f.load_series(spark)
print("load", round(time.time() - t), "s", series.shape, series.ts.min(), series.ts.max(), flush=True)
t = time.time()
data = f.features(series).dropna(subset=["lag_504", "zone_level"])
print("features", round(time.time() - t), "s", data.shape, flush=True)
print(data.groupby(data.ts.dt.to_period("M"))["trips"].sum().to_string(), flush=True)
cutoff = data["ts"].max().normalize() - pd.Timedelta(days=f.TEST_DAYS - 1)
train, test = data[data.ts < cutoff], data[data.ts >= cutoff]
t = time.time()
params = {"objective": "tweedie", "tweedie_variance_power": 1.2, "learning_rate": 0.05, "num_leaves": 127,
          "min_data_in_leaf": 50, "verbose": -1}
m = lgb.train(params, lgb.Dataset(train[f.FEATURES], train["trips"]), num_boost_round=200)
print("train", round(time.time() - t), "s", flush=True)
p = m.predict(test[f.FEATURES])
print("wape", f.wape(test.trips.to_numpy(), p), "naive", f.wape(test.trips.to_numpy(), test.lag_168.to_numpy()))
print(dict(zip(f.FEATURES, m.feature_importance("gain").round())))
z = test[test.zone == test.zone.iloc[0]].assign(pred=p[test.zone.to_numpy() == test.zone.iloc[0]]).head(30)
print(z[["ts", "trips", "lag_168", "pred", "zone_level"]].to_string())
