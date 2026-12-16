import pyarrow as pa
from deltalake import DeltaTable, QueryBuilder

q = QueryBuilder()
q.register("log", DeltaTable("/data/lake/bronze/_file_log"))
q.register("b", DeltaTable("/data/lake/bronze/fhvhv"))
for sql in ["SELECT count(*) entries, count(DISTINCT path) paths, sum(rows) rows FROM log WHERE path LIKE '%fhvhv%'",
            "SELECT regexp_replace(_source_file, '.*/', '') f, count(*) n FROM b GROUP BY 1 ORDER BY 1"]:
    print(pa.table(q.execute(sql).read_all()).to_pandas().to_string(index=False))
