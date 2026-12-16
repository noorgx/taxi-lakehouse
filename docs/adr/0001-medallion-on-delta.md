# 0001. Medallion layers on Delta Lake, one code base for local and Databricks

Date: 2026-12-16. Status: accepted.

## Context
Half a billion trip rows a year, two sources with drifting schemas, plus a live event stream. The same pipeline must run on a laptop (tests, demos) and on Databricks (production).

## Options
1. Databricks only (notebooks): fastest start, untestable locally, no CI without a workspace.
2. dbt on a warehouse: good for SQL models, weak for streaming and Python ML in one place.
3. **PySpark package + Delta Lake**: bronze, silver, gold as modules; `config.table()` maps a name to a Delta path locally or a Unity Catalog table on Databricks; Auto Loader and Lakeflow on Databricks, equivalent local paths.

## Decision
Option 3. Spark 4.3 with Delta 4.5 locally (Docker), Databricks Runtime in production. The Lakeflow declarative pipeline imports the same transformation and expectation code.

## Consequences
- Pipeline tests run in CI with no workspace.
- Two ingestion paths for bronze (Auto Loader vs the local file log) must keep one contract: exactly once per file, rescued unknown columns. A test covers the local one.
