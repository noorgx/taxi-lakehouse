# Taxi Lakehouse: NYC trips, batch and streaming on Delta Lake

Showcase project on public NYC TLC trip records. Runs locally (Spark 4.3 + Delta Lake 4.5 in Docker); deploys to Azure Databricks with an Asset Bundle and Terraform.

- **Scale:** 313 million trip rows: 13 months (Oct 2024 to Oct 2025) of app rides (Uber, Lyft) and yellow cabs
- **Batch:** bronze, silver, gold on Delta. Exactly once per file, schema drift rescued, MERGE on a stable trip id, 8 quality rules with quarantine.
- **Live:** Kafka events into bronze and a 5-minute zone demand table, with dedupe in a watermark and lag measured per batch
- **Forecast:** next-week hourly demand for the 50 busiest zones; LightGBM in MLflow, promoted only if it beats last week's numbers
- **Governance:** Unity Catalog catalog, schemas, grants, a column mask on driver pay and a row filter by borough (Terraform + SQL)

![Overview](docs/screenshots/01-overview.png)

## Results

| What | Result |
|---|---|
| Rows through bronze | **313,132,335** (261.7M app rides, 51.4M yellow), 13 + 13 files, each loaded exactly once |
| Silver `trips` | **308,769,961** (Uber 191.3M, Lyft 70.4M, yellow 47.1M) |
| Quarantined | **4,359,693** (1.39%): negative or over-2,000 fares 2.65M, impossible distances 1.40M, trips over 6 h 0.92M, dropoff before pickup 0.44M |
| Duplicates removed by the MERGE | 2,681 (bronze = silver + quarantine + 2,681) |
| Forecast, 28-day backtest, 50 busiest zones | WAPE **11.3%** vs 12.7% for same hour last week (10.4% better); busy-hour MAPE 11.9% vs 13.8%. Registered as `champion` |
| Live stream, 60 s replay of 15 Oct 2025 at 60x | 16,661 events sent (157 duplicates on purpose), **16,504 counted once**; lag p50 1.1 s, p95 9.7 s |
| Batch runtimes on one machine (8 cores, 5 GB driver) | bronze 13 files 20 min, silver 156M rows about 50 min, gold 3 to 5 min, forecast 41 s |
| Pipeline tests | **2 passed** (bronze to gold on synthetic files with type drift, bad rows, a duplicate and a replayed batch) |
| Terraform (azurerm 4.81 + databricks 1.x) | validates |

Facts the data shows: median app wait 4.0 minutes from request to pickup; drivers receive 77% (Uber) and 79% (Lyft) of the base fare; LaGuardia and JFK lead pickups.

## What testing found

What the real data broke:

1. **ANSI mode (Spark 4 default).** The speed rule divided by zero on real trips with `trip_time = 0`. Fixed with `try_divide`, test added.
2. **Zone rule was wrong.** Rejecting zones 264/265 dropped 1.75M valid trips (265 is "Outside of NYC"). Valid range is 1 to 265.
3. **Driver ran out of heap** Building an in-memory cache of 40M-row batches; disk-only cache, short file names, smaller batches.
4. **Replayed micro-batches** After a crash would have duplicated quarantine rows; appends now use Delta's idempotent writes (`txnAppId`, `txnVersion`), test added.
5. **An out-of-window month** (Sep 2026) landed early and reached silver; removing it showed early batches kept full paths and later ones file names, so the delete matches both.
6. **Forecast first lost to the baseline** (66% WAPE): the series had a 10-month zero gap from that stray month, and later one zero-filled edge day. With a clean window the model wins.
7. **Docker Desktop crashed 4 times.** Heavy file IO filled the WSL VM until the host ran out of memory. Spark now uses a 5 GB driver and puts its scratch space on the data volume.

## How it works

| Layer | Tables | How |
|---|---|---|
| bronze | `fhvhv`, `yellow`, `trip_events`, `_file_log` | every source row, canonical types, `_rescued_data` for unknown columns, source file |
| silver | `trips` | one schema for cabs and app rides, `trip_id` hash, MERGE (date-pruned), clustered by date and zone |
| quality | `trips_quarantine`, `expectation_metrics`, `stream_lag` | failed rows with rule names, counts per rule and batch, live lag |
| gold | `zone_hour_demand`, `daily_service_kpis`, `borough_flows`, `live_zone_demand`, `demand_forecast` | rebuilt per month (replaceWhere); live table MERGEd per micro-batch |

Decisions in `docs/adr/`: medallion on Delta with one code base, exactly once per file, expectations with quarantine, date-pruned MERGE, stream and forecast design.

## Screenshots

<!-- gallery:screenshots:start -->
4 screenshots from local runs (showcase, not client data).

<table>
<tr><td width="50%" valign="top"><a href="docs/screenshots/01-overview.png"><img src="docs/screenshots/01-overview.png" alt="Overview"></a><br><sub>Overview</sub></td><td width="50%" valign="top"><a href="docs/screenshots/02-forecast.png"><img src="docs/screenshots/02-forecast.png" alt="Forecast"></a><br><sub>Forecast</sub></td></tr>
<tr><td width="50%" valign="top"><a href="docs/screenshots/03-live-stream.png"><img src="docs/screenshots/03-live-stream.png" alt="Live stream"></a><br><sub>Live stream</sub></td><td width="50%" valign="top"><a href="docs/screenshots/04-data-quality.png"><img src="docs/screenshots/04-data-quality.png" alt="Data quality"></a><br><sub>Data quality</sub></td></tr>
</table>
<!-- gallery:screenshots:end -->

## Architecture

<!-- gallery:architecture:start -->
Nine draw.io diagrams; source in `docs/diagrams/architecture.drawio`. Click for full size.

<table>
<tr><td width="33%" valign="top"><a href="docs/diagrams/1-context.png"><img src="docs/diagrams/1-context.png" alt="1. System context"></a><br><sub>1. System context</sub></td><td width="33%" valign="top"><a href="docs/diagrams/2-containers.png"><img src="docs/diagrams/2-containers.png" alt="2. Containers"></a><br><sub>2. Containers</sub></td><td width="33%" valign="top"><a href="docs/diagrams/3-deployment.png"><img src="docs/diagrams/3-deployment.png" alt="3. Deployment"></a><br><sub>3. Deployment</sub></td></tr>
<tr><td width="33%" valign="top"><a href="docs/diagrams/4-data-flow.png"><img src="docs/diagrams/4-data-flow.png" alt="4. Data flow"></a><br><sub>4. Data flow</sub></td><td width="33%" valign="top"><a href="docs/diagrams/5-sequence.png"><img src="docs/diagrams/5-sequence.png" alt="5. Sequence"></a><br><sub>5. Sequence</sub></td><td width="33%" valign="top"><a href="docs/diagrams/6-use-cases.png"><img src="docs/diagrams/6-use-cases.png" alt="6. Use cases"></a><br><sub>6. Use cases</sub></td></tr>
<tr><td width="33%" valign="top"><a href="docs/diagrams/7-modules.png"><img src="docs/diagrams/7-modules.png" alt="7. Modules"></a><br><sub>7. Modules</sub></td><td width="33%" valign="top"><a href="docs/diagrams/8-data-model.png"><img src="docs/diagrams/8-data-model.png" alt="8. Data model"></a><br><sub>8. Data model</sub></td><td width="33%" valign="top"><a href="docs/diagrams/9-state-machines.png"><img src="docs/diagrams/9-state-machines.png" alt="9. State machines"></a><br><sub>9. State machines</sub></td></tr>
</table>
<!-- gallery:architecture:end -->

## Run it

Needs Docker (20 GB memory for the full data; the tests need 4 GB).

```bash
python download.py 13 2024-10                     # TLC files into data/landing (about 7 GB)
docker compose build
docker compose --profile jobs run --rm job python -m lakehouse.bronze
docker compose --profile jobs run --rm job python -m lakehouse.silver
docker compose --profile jobs run --rm job python -m lakehouse.gold
docker compose up -d mlflow && docker compose --profile jobs run --rm job python -m ml.forecast
docker compose up -d redpanda && docker compose exec redpanda rpk topic create trip-events -p 8
docker compose --profile jobs run --rm -d job python -m lakehouse.stream 240
docker compose --profile jobs run --rm producer
docker build -t taxi-dashboard dashboard && docker run --rm -p 8501:8501 -v "$PWD/data:/data" taxi-dashboard
```

Tests: `docker run --rm -v "$PWD:/app" -w /app taxi-lakehouse-spark sh -c "pip install pytest && pytest tests"`.

## Cloud version

- `databricks.yml`: Lakeflow pipeline (`pipelines/declarative.py`, same rules through `@dlt.expect_all_or_drop`), a daily job (bronze, silver, gold, forecast on serverless), a continuous stream job.
- `deploy/terraform`: workspace (Premium, VNet-injected, no public IPs), ADLS Gen2 with an access connector as the Unity Catalog storage credential, external locations, catalog `taxi` with 6 schemas, least-privilege grants per Entra group, a cluster policy, Event Hubs with the Kafka endpoint.
- `governance/unity_catalog.sql`: driver pay masked outside finance, a row filter by borough, tags.

| Azure (East US 2, list prices) | Per month |
|---|---|
| Daily batch job, serverless jobs compute (incremental day, about 10 DBU) | about USD 140 |
| Live stream, single-node classic cluster (D4ds v5 + DBU), always on | about USD 420 |
| Lakeflow pipeline, serverless, daily | about USD 100 |
| SQL warehouse 2X-Small for dashboards, 3 h/day | about USD 200 |
| Event Hubs Standard 2 TU, ADLS Gen2 ZRS 100 GB, Log Analytics | about USD 110 |
| **Total** | **about USD 970** |

## Decisions

<!-- gallery:decisions:start -->
- [0001. Medallion layers on Delta Lake, one code base for local and Databricks](docs/adr/0001-medallion-on-delta.md)
- [0002. Bronze: exactly once per file, schema drift rescued](docs/adr/0002-bronze-exactly-once-per-file.md)
- [0003. Expectations with quarantine and metrics, not silent filters](docs/adr/0003-expectations-and-quarantine.md)
- [0004. Silver MERGE on trip_id, pruned by the batch's dates](docs/adr/0004-silver-merge-with-date-pruning.md)
- [0005. Live stream on Kafka; forecast with lags of a week or more](docs/adr/0005-live-stream-and-forecast.md)
<!-- gallery:decisions:end -->

## Limits

- Not deployed to Databricks: Terraform validates and the bundle is written; deploying needs an Azure subscription and a workspace. `databricks bundle validate` runs in CI once a workspace is configured.
- Locally, Unity Catalog grants and masks are not enforced (plain Delta folders); they are Terraform and SQL for the workspace.
- CI is committed but has not run (GitHub Actions billing).
