"""Remove one landed month from bronze (data and file-log entry), e.g. after narrowing the window."""

import sys

from lakehouse import config
from lakehouse.session import get_spark

source, month = sys.argv[1], sys.argv[2]
spark = get_spark("drop-month")
config.delta_table(spark, "bronze", source).delete(f"_source_file LIKE '%{source}_tripdata_{month}.parquet'")
config.delta_table(spark, "bronze", "_file_log").delete(f"path LIKE '%{source}_tripdata_{month}.parquet'")
# Silver and quarantine keep the source file name, so the month leaves every layer.
fname = f"{source}_tripdata_{month}.parquet"
for layer, name in (("silver", "trips"), ("quality", "trips_quarantine")):
    if config.exists(spark, layer, name):
        # Early silver batches kept the full path, later ones the file name: match both.
        config.delta_table(spark, layer, name).delete(f"_source_file LIKE '%{fname}'")
print("dropped", source, month, "rows left:", config.read(spark, "bronze", source).count())
