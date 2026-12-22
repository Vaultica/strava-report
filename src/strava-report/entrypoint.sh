#!/bin/bash
set -e

# Usage:
#   entrypoint.sh activities                                            # activity ingestion
#   entrypoint.sh sync    [--source S] [--replace] [--max-enrich N]     # daily routes incremental
#   entrypoint.sh enrich  [--source S] [--type location|surface|both] [--max-enrich N] [--replace]
#   entrypoint.sh weather                                               # weather forecast ingestion + dbt
#
# --source defaults to all (strava,rwgps,komoot); comma-separated for a subset.
# 'routes' and 'all' are kept as legacy aliases so existing scheduled jobs keep working.
# sync/enrich forward only --replace/--max-enrich to the fetchers; --source/--type are
# consumed here. enrich without --replace re-runs enrichment on BigQuery-stored geometry
# (enrich_routes.py); enrich --replace is a full re-fetch + reprocess via the sync fetchers.

OPERATION="${1:-sync}"
case "$OPERATION" in
  all|activities|routes|sync|enrich|weather) ;;
  *) echo "Unknown operation: $OPERATION (expected all|activities|routes|sync|enrich|weather)"; exit 2 ;;
esac
if [ $# -gt 0 ]; then shift; fi

SOURCE="all"
TYPE="both"
REPLACE=""
MAX_ENRICH=""
while [ $# -gt 0 ]; do
  case "$1" in
    --source)       SOURCE="$2"; shift 2 ;;
    --source=*)     SOURCE="${1#*=}"; shift ;;
    --type)         TYPE="$2"; shift 2 ;;
    --type=*)       TYPE="${1#*=}"; shift ;;
    --max-enrich)   MAX_ENRICH="$2"; shift 2 ;;
    --max-enrich=*) MAX_ENRICH="${1#*=}"; shift ;;
    --replace)      REPLACE="1"; shift ;;
    *) echo "Unknown flag: $1"; exit 2 ;;
  esac
done

# Legacy alias: 'routes' is now 'sync'.
if [ "$OPERATION" = "routes" ]; then OPERATION="sync"; fi

run_sync_source() {
  local src="$1"
  local script=""
  case "$src" in
    strava) script=get_strava_routes.py ;;
    rwgps)  script=get_ridewithgps_routes.py ;;
    komoot) script=get_komoot_routes.py ;;
    *) echo "Unknown source: $src (expected strava|rwgps|komoot)"; exit 2 ;;
  esac
  local args=()
  if [ -n "$REPLACE" ]; then args+=(--replace); fi
  if [ -n "$MAX_ENRICH" ]; then args+=(--max-enrich "$MAX_ENRICH"); fi
  echo "=== Syncing routes: $src ==="
  python "/app/data_pipeline/$script" "${args[@]}"
}

run_selected_sources() {
  local sources="$SOURCE"
  if [ "$sources" = "all" ]; then sources="strava,rwgps,komoot"; fi
  local src_arr=()
  IFS=',' read -ra src_arr <<< "$sources"
  local src
  for src in "${src_arr[@]}"; do
    run_sync_source "$src"
  done
}

case "$OPERATION" in
  activities)
    echo "=== 1. Running Strava Activity Ingestion ==="
    python /app/data_pipeline/get_strava_activities.py
    ;;
  all)
    echo "=== 1. Running Strava Activity Ingestion ==="
    python /app/data_pipeline/get_strava_activities.py
    run_selected_sources
    ;;
  sync)
    run_selected_sources
    ;;
  enrich)
    if [ -n "$REPLACE" ]; then
      # Full reprocess: re-fetch from source and replace (same as sync --replace).
      run_selected_sources
    else
      echo "=== Re-enriching routes from stored geometry (type=$TYPE) ==="
      enrich_args=(--source "$SOURCE" --type "$TYPE")
      if [ -n "$MAX_ENRICH" ]; then enrich_args+=(--max-enrich "$MAX_ENRICH"); fi
      python /app/data_pipeline/enrich_routes.py "${enrich_args[@]}"
    fi
    ;;
  weather)
    echo "=== Fetching Weather Forecasts ==="
    python /app/data_pipeline/get_weather_forecasts.py
    ;;
esac

echo "=== Running dbt Transformation ==="
cd /app
DBT_TARGET="prod"
if [ "${ROUTES_DATASET:-strava}" = "strava_qa" ]; then
  DBT_TARGET="qa"
fi

if [ "$OPERATION" = "weather" ]; then
  dbt run --profiles-dir . --target "$DBT_TARGET" --select stg_weather__hourly route_weather_windows weather_alerts
else
  dbt run --profiles-dir . --target "$DBT_TARGET"
fi

echo "=== Pipeline Completed Successfully ($OPERATION) ==="
