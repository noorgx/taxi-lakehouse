# 0003. Expectations with quarantine and metrics, not silent filters

Date: 2026-12-16. Status: accepted.

## Context
Raw TLC data has zero-length trips, stray years (2002 pickups in a 2025 file), 500-mile trips and negative fares. Filtering them in a WHERE hides how much is lost.

## Decision
A small expectations module with Lakeflow's three actions (warn, drop, fail). Dropped rows go to `quality.trips_quarantine` with the names of the rules they failed; every batch writes counts per rule to `quality.expectation_metrics`. On Databricks the same rules feed `@dlt.expect_all_or_drop`.

## Consequences
- Data loss per rule is visible on the dashboard and can be alerted on.
- `fail` stops a batch before bad data reaches silver (used for contract checks).
