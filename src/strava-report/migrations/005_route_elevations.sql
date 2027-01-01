-- Migration 005: precomputed route elevation.
--
-- The routes gain `elevations_json` (a ~150-point elevation sample along the
-- route, sampled at the same positions the dashboard's profile chart uses).
-- Sources: Komoot native `alt` (no new calls), Strava altitude stream
-- (1 call/route at ingest), RWGPS native `track_points[].e` (no new calls);
-- Open-Meteo only as a one-time backfill for rows without native data.
--
-- STEP 1 applies the schema changes to the QA tables.
-- STEP 2 applies the schema changes to the live tables -- only run this once QA
-- testing has passed, before the next pipeline execution and dbt run.
--
-- After either step, rebuild the model once (new column on an incremental
-- merge model; `on_schema_change='append_new_columns'` is ineffective on
-- dbt-bigquery 1.5.0):
--
--   dbt run --full-refresh --select routes_features

-- ============================================================
-- STEP 1 (QA): add the new column to the QA tables
-- ============================================================

ALTER TABLE `secret-compass-181513.strava_qa.new_routes`
ADD COLUMN IF NOT EXISTS elevations_json STRING;
ALTER TABLE `secret-compass-181513.strava_qa.rwgps_routes`
ADD COLUMN IF NOT EXISTS elevations_json STRING;
ALTER TABLE `secret-compass-181513.strava_qa.komoot_routes`
ADD COLUMN IF NOT EXISTS elevations_json STRING;
ALTER TABLE `secret-compass-181513.strava_qa.routes_features`
ADD COLUMN IF NOT EXISTS elevations_json STRING;

-- ============================================================
-- STEP 2 (PROD, only after QA passes): add the new column to the live tables
-- ============================================================

ALTER TABLE `secret-compass-181513.strava.new_routes`
ADD COLUMN IF NOT EXISTS elevations_json STRING;
ALTER TABLE `secret-compass-181513.strava.rwgps_routes`
ADD COLUMN IF NOT EXISTS elevations_json STRING;
ALTER TABLE `secret-compass-181513.strava.komoot_routes`
ADD COLUMN IF NOT EXISTS elevations_json STRING;
ALTER TABLE `secret-compass-181513.strava.routes_features`
ADD COLUMN IF NOT EXISTS elevations_json STRING;
