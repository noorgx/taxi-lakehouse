"""Row counts per table from the Delta log (no data scan) and quality totals. Writes data/stats.json."""

import json
import os

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable

LAKE = os.environ.get("LAKE", "/data/lake")


def rows(path):
    dt = DeltaTable(f"{LAKE}/{path}")
    adds = pd.DataFrame(pa.record_batch(dt.get_add_actions(flatten=True)).to_pydict())  # deltalake 1.x returns arro3
    return int(adds["num_records"].sum()), len(adds), round(adds["size_bytes"].sum() / 1e9, 2)


out = {}
for t in [
    "bronze/fhvhv",
    "bronze/yellow",
    "silver/trips",
    "quality/trips_quarantine",
    "gold/zone_hour_demand",
    "gold/daily_service_kpis",
    "gold/borough_flows",
]:
    r, files, gb = rows(t)
    out[t] = {"rows": r, "files": files, "gb": gb}
# Per-rule counts from the quarantine itself (one row can fail several rules), so deletes stay reflected.
from deltalake import QueryBuilder

qb = QueryBuilder().register("q", DeltaTable(f"{LAKE}/quality/trips_quarantine"))
r = pa.table(
    qb.execute(
        "SELECT rule, count(*) n FROM (SELECT unnest(_failed_rules) rule FROM q) GROUP BY rule ORDER BY n DESC"
    ).read_all()
)
out["quarantined_by_rule"] = dict(zip(r["rule"].to_pylist(), r["n"].to_pylist()))
k = DeltaTable(f"{LAKE}/gold/daily_service_kpis").to_pandas()
k["pickup_date"] = pd.to_datetime(k["pickup_date"])
out["days"] = int(k["pickup_date"].nunique())
out["by_service"] = k.groupby("service")["trips"].sum().astype(int).to_dict()
out["median_wait_s_uber_lyft"] = float(k[k.service.isin(["uber", "lyft"])]["median_wait_s"].median())
out["driver_pay_share"] = (
    k[k.service.isin(["uber", "lyft"])].groupby("service")["driver_pay_share"].mean().round(3).to_dict()
)
print(json.dumps(out, indent=1))
with open("/data/stats.json", "w") as f:
    json.dump(out, f, indent=1)
