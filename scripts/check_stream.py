import pyarrow as pa
from deltalake import DeltaTable, QueryBuilder

q = QueryBuilder()
q.register("g", DeltaTable("/data/lake/gold/live_zone_demand"))
q.register("l", DeltaTable("/data/lake/quality/stream_lag"))
q.register("b", DeltaTable("/data/lake/bronze/trip_events"))
for sql in ["SELECT count(*) raw_events FROM b",
            "SELECT sum(trips) events_in_gold, count(DISTINCT pu_zone) zones, count(DISTINCT window_start) windows FROM g",
            "SELECT count(*) AS batches, median(p50) AS lag_p50_ms, median(p95) AS lag_p95_median_ms, max(p95) AS lag_p95_max_ms FROM l"]:
    print(pa.table(q.execute(sql).read_all()).to_pandas().to_string(index=False))
