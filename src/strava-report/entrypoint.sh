#!/bin/bash
set -e

echo "=== 1. Running Strava Activity Ingestion ==="
python /app/data_pipeline/get_strava_activities.py "$@"

echo "=== 2. Running dbt Transformation (activities) ==="
cd /app
dbt run --select activities_features --profiles-dir .

echo "=== 3. Running Strava Routes Ingestion ==="
python /app/data_pipeline/get_strava_routes.py

echo "=== 4. Running dbt Transformation (routes) ==="
dbt run --select routes_features --profiles-dir .

echo "=== Pipeline Completed Successfully ==="
