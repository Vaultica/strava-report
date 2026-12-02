#!/bin/bash
set -e

echo "=== 1. Running Strava Activity Ingestion ==="
python /app/data_pipeline/get_strava_activities.py "$@"

echo "=== 2. Running Strava Routes Ingestion ==="
python /app/data_pipeline/get_strava_routes.py "$@"

echo "=== 3. Running RideWithGPS Routes Ingestion ==="
python /app/data_pipeline/get_ridewithgps_routes.py "$@"

echo "=== 4. Running dbt Transformation (All Models) ==="
cd /app
dbt run --profiles-dir .

echo "=== Pipeline Completed Successfully ==="
