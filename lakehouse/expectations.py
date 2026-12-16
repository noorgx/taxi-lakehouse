"""Data quality expectations, the same three actions as Lakeflow Declarative Pipelines:
warn (keep, count), drop (send to quarantine with the rule names), fail (stop the batch).
Every batch writes one metrics row per rule to quality.expectation_metrics."""

from dataclasses import dataclass
from datetime import UTC, datetime

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import config


@dataclass(frozen=True)
class Expectation:
    name: str
    condition: str  # SQL boolean; NULL counts as a failure
    action: str = "drop"  # warn | drop | fail


class ExpectationFailed(Exception):
    pass


def apply(df: DataFrame, rules: list[Expectation], dataset: str, batch_id: int):
    """Returns (passed, quarantined, metrics rows). Quarantined rows carry `_failed_rules`."""
    flags = [F.coalesce(F.expr(r.condition), F.lit(False)).alias(f"_ok_{i}") for i, r in enumerate(rules)]
    # Disk only: a memory-first cache builds whole columnar batches on the heap and ran out of it
    # on 20M-row batches; the batch is read three times (metrics, merge, quarantine), so keep it.
    checked = df.select("*", *flags).persist(StorageLevel.DISK_ONLY)
    counts = checked.agg(
        F.count(F.lit(1)).alias("rows"),
        *[F.sum(F.when(F.col(f"_ok_{i}"), 0).otherwise(1)).alias(f"f{i}") for i in range(len(rules))],
    ).first()
    total = counts["rows"]
    now = datetime.now(UTC)
    metrics = [(dataset, batch_id, r.name, r.action, total, int(counts[f"f{i}"] or 0), now) for i, r in enumerate(rules)]
    for i, r in enumerate(rules):
        if r.action == "fail" and (counts[f"f{i}"] or 0) > 0:
            checked.unpersist()
            raise ExpectationFailed(f"{dataset}: {counts[f'f{i}']} rows violate {r.name}")
    drop_ix = [i for i, r in enumerate(rules) if r.action == "drop"]
    all_ok = F.lit(True)
    for i in drop_ix:
        all_ok = all_ok & F.col(f"_ok_{i}")
    failed_names = (
        F.array_compact(F.array(*[F.when(~F.col(f"_ok_{i}"), F.lit(rules[i].name)) for i in drop_ix]))
        if drop_ix
        else F.array().cast("array<string>")
    )
    flag_cols = [f"_ok_{i}" for i in range(len(rules))]
    passed = checked.where(all_ok).drop(*flag_cols)
    quarantined = checked.where(~all_ok).withColumn("_failed_rules", failed_names).drop(*flag_cols)
    return passed, quarantined, metrics, checked


METRICS_SCHEMA = "dataset string, batch_id long, rule string, action string, rows long, failed long, at timestamp"


def write_metrics(spark, metrics, app_id: str | None = None):
    df = spark.createDataFrame(metrics, METRICS_SCHEMA)
    t = config.table("quality", "expectation_metrics")
    w = df.write.format("delta").mode("append")
    if app_id is not None:  # idempotent append: a replayed micro-batch is skipped by Delta
        w = w.option("txnAppId", app_id).option("txnVersion", metrics[0][1])
    w.saveAsTable(t) if config.ON_DATABRICKS else w.save(t)
