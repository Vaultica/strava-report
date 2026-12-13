#!/bin/bash
set -e

# Usage: entrypoint.sh [all|activities|routes] [args for the selected fetchers]
# Modes let schedulers decouple the nightly activity load from the (more
# expensive) route refresh. 'all' preserves the original single-job behavior.
# Extra args are forwarded to the selected fetch scripts only.
MODE="${1:-all}"
case "$MODE" in
  all|activities|routes) ;;
  *) echo "Unknown mode: $MODE (expected all|activities|routes)"; exit 2 ;;
esac
if [ $# -gt 0 ]; then shift; fi

if [ "$MODE" = "all" ] || [ "$MODE" = "activities" ]; then
  echo "=== 1. Running Strava Activity Ingestion ==="
  python /app/data_pipeline/get_strava_activities.py "$@"
fi

if [ "$MODE" = "all" ] || [ "$MODE" = "routes" ]; then
  echo "=== 2. Running Strava Routes Ingestion ==="
  python /app/data_pipeline/get_strava_routes.py "$@"

  echo "=== 3. Running RideWithGPS Routes Ingestion ==="
  python /app/data_pipeline/get_ridewithgps_routes.py "$@"

  echo "=== 3b. Running Komoot Routes Ingestion ==="
  python /app/data_pipeline/get_komoot_routes.py "$@"
fi

echo "=== 4. Running dbt Transformation (All Models) ==="
cd /app
dbt run --profiles-dir .

echo "=== Pipeline Completed Successfully ($MODE) ==="
