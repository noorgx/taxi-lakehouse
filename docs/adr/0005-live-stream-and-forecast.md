# 0005. Live stream on Kafka; forecast with lags of a week or more

Date: 2026-12-16. Status: accepted.

## Context
Dispatch wants current demand per zone; planning wants next week's demand per zone and hour.

## Decision
- Live: trip events on Kafka (Redpanda locally, Event Hubs Kafka endpoint on Azure). Structured Streaming: raw events to bronze; parsed, deduplicated within a 10-minute watermark, 5-minute windows per zone MERGEd into gold. Each micro-batch records its end-to-end lag.
- Forecast: one LightGBM model across the 50 busiest zones, Tweedie loss, features limited to lags of 7 days or more, so all 168 hours ahead come from known values. Baseline: same hour last week. MLflow registry alias `champion` moves only if the model beats the baseline on WAPE.

## Consequences
- No recursive forecasting error; the model cannot use yesterday's level, which costs some accuracy on sudden changes (weather, events).
