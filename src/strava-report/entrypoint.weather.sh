#!/bin/bash
set -e

# Weather Window Watch pipeline entrypoint.
# Runs Open-Meteo ingestion then dbt weather models.

echo "=== Fetching Weather Forecasts ==="
python /app/data_pipeline/get_weather_forecasts.py

echo "=== Running dbt Weather Models ==="
cd /app
DBT_TARGET="prod"
if [ "${ROUTES_DATASET:-strava}" = "strava_qa" ]; then
  DBT_TARGET="qa"
fi
dbt run --profiles-dir . --target "$DBT_TARGET" \
  --select stg_weather__hourly route_weather_windows weather_alerts

echo "=== Weather Pipeline Completed ==="
