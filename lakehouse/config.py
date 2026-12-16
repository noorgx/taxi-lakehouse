"""Paths and table names. Locally tables are Delta folders under LAKE; on Databricks they are
Unity Catalog tables (catalog.schema.table) and paths are Volumes."""

import os

ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
CATALOG = os.environ.get("LAKEHOUSE_CATALOG", "taxi")
LANDING = os.environ.get("LANDING", "/data/landing")
LAKE = os.environ.get("LAKE", "/data/lake")
CHECKPOINTS = os.environ.get("CHECKPOINTS", f"{LAKE}/_checkpoints")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC = os.environ.get("TRIP_TOPIC", "trip-events")

SERVICES = {"HV0002": "juno", "HV0003": "uber", "HV0004": "via", "HV0005": "lyft"}


def table(layer: str, name: str) -> str:
    """Delta path locally, UC name on Databricks."""
    if ON_DATABRICKS:
        return f"{CATALOG}.{layer}.{name}"
    return f"{LAKE}/{layer}/{name}"


def read(spark, layer: str, name: str):
    t = table(layer, name)
    return spark.read.table(t) if ON_DATABRICKS else spark.read.format("delta").load(t)


def read_stream(spark, layer: str, name: str, **opts):
    r = spark.readStream.format("delta").options(**opts)
    t = table(layer, name)
    return r.table(t) if ON_DATABRICKS else r.load(t)


def exists(spark, layer: str, name: str) -> bool:
    from delta.tables import DeltaTable

    t = table(layer, name)
    return spark.catalog.tableExists(t) if ON_DATABRICKS else DeltaTable.isDeltaTable(spark, t)


def delta_table(spark, layer: str, name: str):
    from delta.tables import DeltaTable

    t = table(layer, name)
    return DeltaTable.forName(spark, t) if ON_DATABRICKS else DeltaTable.forPath(spark, t)
