import pyarrow as pa
from deltalake import DeltaTable, QueryBuilder

q = QueryBuilder()
q.register("s", DeltaTable("/data/lake/silver/trips"))
q.register("g", DeltaTable("/data/lake/gold/zone_hour_demand"))
for sql in ["SELECT service, _source_file, count(*) n FROM s WHERE pickup_date > DATE '2025-11-02' GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 8",
            "SELECT min(pickup_date) lo, max(pickup_date) hi, count(*) n FROM g"]:
    print(pa.table(q.execute(sql).read_all()).to_pandas().to_string(index=False))
