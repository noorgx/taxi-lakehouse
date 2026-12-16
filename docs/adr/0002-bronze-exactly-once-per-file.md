# 0002. Bronze: exactly once per file, schema drift rescued

Date: 2026-12-16. Status: accepted.

## Context
TLC files change types between months (ids int32 to int64, counts int to double) and add columns (cbd_congestion_fee in 2025). A Spark file stream with one schema fails on such files.

## Decision
- Databricks: Auto Loader, `schemaEvolutionMode = rescue`, checkpointed.
- Local: a Delta file log (path, size). Each new file is read with its own schema, cast to the canonical schema, unknown columns go to `_rescued_data` as JSON, then the log row is written.
- A crash between data and log re-ingests one file; silver's MERGE on trip_id absorbs it (at least once into bronze, exactly once into silver).

## Consequences
- Bronze keeps every source row and the file it came from.
- New TLC columns appear in `_rescued_data` and can be promoted without reloading.
