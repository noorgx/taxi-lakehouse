"""Remove one landed month from bronze (data and file-log entry), e.g. after narrowing the window."""

import sys

from lakehouse import config
from lakehouse.session import get_spark

source, month = sys.argv[1], sys.argv[2]
spark = get_spark("drop-month")
config.delta_table(spark, "bronze", source).delete(f"_source_file LIKE '%{source}_tripdata_{month}.parquet'")
config.delta_table(spark, "bronze", "_file_log").delete(f"path LIKE '%{source}_tripdata_{month}.parquet'")
print("dropped", source, month, "rows left:", config.read(spark, "bronze", source).count())
