# 0004. Silver MERGE on trip_id, pruned by the batch's dates

Date: 2026-12-16. Status: accepted.

## Context
TLC has no trip id, and the same trip can appear twice. Reprocessing must never duplicate.

## Decision
trip_id = hash of service, pickup, dropoff, zones, miles, fare. Silver streams from bronze (only new rows) and MERGEs on trip_id. The MERGE condition carries the batch's min and max pickup_date as literals, and the table is clustered by (pickup_date, pu_zone), so Delta skips files outside the batch's dates.

## Consequences
- Without the literal bounds each MERGE scans the whole table, which grows to hundreds of millions of rows.
- Two genuinely different trips with identical values collapse into one; acceptable at this grain.
