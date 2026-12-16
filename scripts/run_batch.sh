#!/usr/bin/env bash
# Daily batch locally: bronze (new files only) -> silver (new bronze rows) -> gold -> forecast.
# Same order as the Databricks job in databricks.yml. Writes stage timings to data/timings.log.
set -euo pipefail
cd "$(dirname "$0")/.."
# Heavy file IO fills the WSL VM's page cache, which Windows counts as VM memory; on a busy host that
# took Docker Desktop down three times. Flushing the cache between stages keeps the VM small.
drop_caches() { docker run --rm --privileged alpine:3.22 sh -c "sync; echo 3 > /proc/sys/vm/drop_caches" >/dev/null 2>&1 || true; }
run() {
  local name=$1; shift
  drop_caches
  local t0=$(date +%s)
  docker compose --profile jobs run --rm --no-deps job "$@" > "data/$name.log" 2>&1
  echo "$name $(( $(date +%s) - t0 )) s" | tee -a data/timings.log
}
docker compose up -d mlflow >/dev/null
run silver-resume python -m lakehouse.silver fhvhv yellow
run bronze python -m lakehouse.bronze fhvhv yellow
run silver python -m lakehouse.silver fhvhv yellow
run gold python -m lakehouse.gold
run forecast python -m ml.forecast
