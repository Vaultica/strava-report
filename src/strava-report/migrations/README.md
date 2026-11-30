# Migrations

One-off BigQuery schema/data operations that are not automated by the pipeline or dbt.

## 001_phase1_map_polyline.sql — Phase 1 (activity map previews)

Run with `bq query --use_legacy_sql=false < migrations/001_phase1_map_polyline.sql`
or paste the sections into the BigQuery console.

The file contains three steps — run them in order:

1. **QA copy** — copies the live `strava.new_activities` and `strava.activities_features`
   tables into a `strava_qa` dataset in the same project (the dataset is created if missing).
   Equivalent CLI alternative (a straight copy, which also preserves partitioning):

   ```bash
   bq --project_id=secret-compass-181513 cp -f strava.new_activities strava_qa.new_activities
   bq --project_id=secret-compass-181513 cp -f strava.activities_features strava_qa.activities_features
   ```

2. **QA schema change** — adds `map_polyline STRING` to the QA tables (idempotent).

3. **Prod schema change** — adds `map_polyline STRING` to the live tables.
   Only run after QA testing passes. Must run **before** the next pipeline execution
   (which appends to `strava.new_activities`) and **before** the next `dbt run`
   (whose incremental insert expects the column on `activities_features`).

   Alternative for `activities_features`: `dbt run --full-refresh --select activities_features`
   rebuilds the table from source and backfills the column for historical rows that have one.

## Testing against QA

- **dbt:** `dbt run --target qa` builds models into `strava_qa` (target added in `profiles.yml`).
- **Report app:** point the app at the QA tables with environment variables:

  ```bash
  ACTIVITIES_TABLE='secret-compass-181513.strava_qa.activities_features' \
  ROUTES_TABLE='secret-compass-181513.strava_qa.routes_features' \
  python report/app.py
  ```

- **Pipelines:** load into QA tables with:

  ```bash
  BQ_DESTINATION_TABLE='strava_qa.new_activities' python data_pipeline/get_strava_activities.py
  BQ_DESTINATION_TABLE='strava_qa.new_routes' python data_pipeline/get_strava_routes.py
  ```

  Note: the Strava tokens/secrets are shared between prod and QA runs.

- **Go live:** run STEP 3 of the migration, then run the pipelines and `dbt run`
  with the default prod configuration (no environment variables set).
