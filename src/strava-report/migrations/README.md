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

## 002_rwgps_routes.sql — RideWithGPS routes catalogue

Run with `bq query --use_legacy_sql=false < migrations/002_rwgps_routes.sql`
or paste the sections into the BigQuery console.

The file contains two steps — run them in order:

1. **QA prep** — refreshes `strava_qa.new_routes` from prod, adds the
   `source STRING` column (idempotent), and creates an empty
   `strava_qa.rwgps_routes` landing table (the pipeline appends to it; dbt
   needs it to exist even if the `rwgps_credentials` secret is not set yet).
   Then rebuild the model with the new unique key:

   ```bash
   dbt run --full-refresh --select routes_features --target qa
   ```

2. **Prod prep** — same `source` column and empty `strava.rwgps_routes`
   landing table on the live dataset. Only run after QA testing passes.
   Then, after deploying the updated pipeline image:

   ```bash
   dbt run --full-refresh --select routes_features
   ```

The full refresh is required once because `routes_features` changes its unique
key from `id` to `route_key` (`strava:<id>` / `rwgps:<id>`) and gains the
`source`, `external_url`, and `type_label` columns. Later runs are the usual
incremental merge.

QA usage is unchanged: load RWGPS rows with
`BQ_DESTINATION_TABLE='strava_qa.rwgps_routes' python data_pipeline/get_ridewithgps_routes.py`
and point the app at `strava_qa.routes_features` via `ROUTES_TABLE`.


## 003_activity_photos.sql — activity photos

Run with `bq query --use_legacy_sql=false < migrations/003_activity_photos.sql`
or paste the sections into the BigQuery console.

Two steps, in order:

1. **QA schema change** — adds `photos_json STRING` to `strava_qa.new_activities`
   and `strava_qa.activities_features` (idempotent).
2. **Prod schema change** — same ALTERs on the live tables. Only run after QA
   testing passes, before the next pipeline execution (which appends
   `photos_json` to `strava.new_activities`) and before the next `dbt run`
   (whose incremental insert expects the column on `activities_features`).

Both steps are idempotent; if the column already exists (e.g. it was added
manually during deployment), the ALTERs are no-ops.


## 004_route_surface.sql — route surface metadata (gravel feature)

Run with `bq query --use_legacy_sql=false < migrations/004_route_surface.sql`
or paste the sections into the BigQuery console.

Two steps, in order:

1. **QA schema change** — adds `sub_type` / `surface` / `unpaved_pct` to the QA
   route landing tables and the unified surface columns to
   `strava_qa.routes_features` (idempotent). Then rebuild the model once:

   ```bash
   dbt run --full-refresh --select routes_features --target qa
   ```

2. **Prod schema change** — same ALTERs on the live tables. Only run after QA
   testing passes, before the next pipeline execution (which appends the new
   columns) and before the next `dbt run`.

The unified `surface_class` / `unpaved_pct` / `surface_source` columns come from
source-provided data (RideWithGPS native fields, Overpass-derived values for
Strava routes) and the athlete-declared Strava `sub_type`. The optional
`routes_surface` dbt model adds measured OSM enrichment; it is disabled by
default because `bigquery-public-data.geo_openstreetmap` lives in the US
multi-region while the project datasets are in europe-west2. Enable it once the
OSM data is available in europe-west2 with:

```bash
dbt run --full-refresh --select routes_surface routes_features \
  --vars '{enable_osm_surface: true}'
```


## 006_komoot_routes.sql — Komoot planned-tours landing table

Run with `bq query --use_legacy_sql=false < migrations/006_komoot_routes.sql`
or paste the sections into the BigQuery console.

Two steps, in order:

1. **QA prep** — creates an empty `strava_qa.komoot_routes` landing table (the
   pipeline appends to it; dbt needs it to exist even before the
   `komoot_credentials` secret is configured). Then rebuild the model with the
   new source:

   ```bash
   dbt run --full-refresh --select routes_features --target qa
   ```

2. **Prod prep** — same empty `strava.komoot_routes` landing table on the live
   dataset. Only run after QA testing passes. Then rebuild the model once:

   ```bash
   dbt run --full-refresh --select routes_features
   ```

QA usage: `BQ_DESTINATION_TABLE='strava_qa.komoot_routes' python data_pipeline/get_komoot_routes.py`
and point the app at `strava_qa.routes_features` via `ROUTES_TABLE`.

Credentials: `KOMOOT_EMAIL` / `KOMOOT_PASSWORD` / `KOMOOT_USER_ID` env vars or
the `komoot_credentials` Secret Manager secret. The pipeline uses the
unofficial `api.komoot.de/v007` endpoint (Basic auth) and fetches **planned
tours only**; region-locked tours (403) are skipped and logged.

## 008_activity_ingested_at.sql — ingest timestamp for the activity landing table

Run with `bq query --use_legacy_sql=false < migrations/008_activity_ingested_at.sql`
or paste the steps into the BigQuery console. Idempotent.

1. **QA schema change** — adds `ingested_at TIMESTAMP` to `strava_qa.new_activities`.
2. **Prod schema change** — same ALTER on `strava.new_activities`. Only run after
   QA testing passes, and **before** deploying the updated pipeline: the next
   pipeline execution appends `ingested_at` with every row and fails against the
   old table.

Background: the pipeline re-fetches the last 30 activities every run into an
append-only table, so `new_activities` holds one row per activity per nightly
sync, all with an identical `start_date_local`. The dbt dedup in
`activities_features` previously ordered only by `start_date_local`, making the
winning row arbitrary — one nightly photos-fetch failure (e.g. a silent 429)
produced a NULL-photos duplicate that could wipe photos from the report. With
`ingested_at`, the newest ingest deterministically wins, and
`get_strava_activities.py` reuses the last known `photos_json` when the Strava
photos endpoint fails, so transient failures no longer produce NULL rows at all.

No dbt rebuild is required; rows without the column simply sort last during the
transition.

## 007_table_descriptions.sql — dataset table descriptions

Run with:

```bash
bq query --use_legacy_sql=false --project_id=secret-compass-181513 \
  < src/strava-report/migrations/007_table_descriptions.sql
```

Metadata only (no data or schema change), idempotent. Describes the raw
landing tables (`new_activities`, `new_routes`, `rwgps_routes`, `komoot_routes`)
and the manually seeded `strava_gear` lookup; marks the dead (`all_activities`)
and temporary/conditional (`routes_surface`) artifacts.

Descriptions for the two serving tables are also set here (in addition to being
pushed by dbt's persist_docs on every build). The other dbt models
(`all_activities_features`, `routes_surface`) are not set here: their descriptions live in
`models/strava/schema.yml` and are pushed to BigQuery by `persist_docs`
(configured in `dbt_project.yml`) on every build, so they survive rebuilds and
full refreshes.

The dead/temporary tables are commented out: a missing table makes the ALTER
error and abort the script, so uncomment a line only when the table exists —
if it does not, the table is already gone and the line can be deleted.

Out of scope: the `strava_qa` QA dataset (copies, documented per migration
above) and `strava_osm.osm_surface_lines` (generated by
`data_pipeline/extract_osm_surface.py`, only needed for the disabled OSM
surface enrichment).

## 010_segment_index.sql — multi-point weather sampling

Run with `bq query --use_legacy_sql=false < migrations/010_segment_index.sql`
or paste the steps into the BigQuery console. Idempotent.

Adds `segment_index INT64` to `raw_hourly_forecast` so each route can have
5 forecast points (start, 25%, 50%, 75%, end) instead of 1. Foundation for
time-aware route scoring (issue #50, item 3).

1. **QA schema change** — adds `segment_index` to `strava_qa.raw_hourly_forecast`.
2. **Prod schema change** — same ALTER on `strava.raw_hourly_forecast`. Only run
   after QA testing passes, and **before** deploying the updated ingestion
   script (`get_weather_forecasts.py`), which appends `segment_index` with
   every row.

After the migration, re-run ingestion to backfill all routes with multi-point
sampling (~5x API calls). The dbt models (`stg_weather__hourly`,
`route_weather_windows`) are updated to handle the new column — the existing
scoring filters to `segment_index = 2` (midpoint) for backward compatibility
until the time-aware scoring (item 4) replaces it.
