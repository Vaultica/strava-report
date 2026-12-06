-- Migration 004: route surface metadata (gravel feature).
--
-- Run the sections in order with `bq query < file` or the BigQuery console.
-- Adjust `secret-compass-181513` if the project differs.
--
-- The pipelines now land surface fields on routes: Strava rows carry
-- `sub_type` plus Overpass-derived `surface` / `unpaved_pct`, RideWithGPS rows
-- carry their native `surface` / `unpaved_pct`. The dbt `routes_features` model
-- passes them through and derives the unified `surface_class`, `unpaved_pct`,
-- and `surface_source` columns (and optionally joins the `routes_surface` OSM
-- enrichment model).
--
-- STEP 1 applies the schema changes to the QA tables.
-- STEP 2 applies the schema changes to the live tables -- only run this once QA
-- testing has passed, before the next pipeline execution and dbt run.
--
-- After STEP 1/2, rebuild the model once (new columns and the unified logic):
--
--   dbt run --full-refresh --select routes_features
--
-- (Run `dbt run --full-refresh --select routes_surface routes_features
-- --vars '{enable_osm_surface: true}'` instead when the OSM public dataset has
-- been replicated into europe-west2 and you want the OSM enrichment active.)

-- ============================================================
-- STEP 1 (QA): add the new columns to the QA tables
-- ============================================================

ALTER TABLE `secret-compass-181513.strava_qa.new_routes`
ADD COLUMN IF NOT EXISTS sub_type INTEGER;
ALTER TABLE `secret-compass-181513.strava_qa.new_routes`
ADD COLUMN IF NOT EXISTS surface STRING;
ALTER TABLE `secret-compass-181513.strava_qa.new_routes`
ADD COLUMN IF NOT EXISTS unpaved_pct FLOAT64;

ALTER TABLE `secret-compass-181513.strava_qa.rwgps_routes`
ADD COLUMN IF NOT EXISTS surface STRING;
ALTER TABLE `secret-compass-181513.strava_qa.rwgps_routes`
ADD COLUMN IF NOT EXISTS unpaved_pct FLOAT64;

ALTER TABLE `secret-compass-181513.strava_qa.routes_features`
ADD COLUMN IF NOT EXISTS sub_type INTEGER;
ALTER TABLE `secret-compass-181513.strava_qa.routes_features`
ADD COLUMN IF NOT EXISTS surface STRING;
ALTER TABLE `secret-compass-181513.strava_qa.routes_features`
ADD COLUMN IF NOT EXISTS source_unpaved_pct FLOAT64;
ALTER TABLE `secret-compass-181513.strava_qa.routes_features`
ADD COLUMN IF NOT EXISTS osm_unpaved_pct FLOAT64;
ALTER TABLE `secret-compass-181513.strava_qa.routes_features`
ADD COLUMN IF NOT EXISTS osm_tagged_pct FLOAT64;
ALTER TABLE `secret-compass-181513.strava_qa.routes_features`
ADD COLUMN IF NOT EXISTS unpaved_pct FLOAT64;
ALTER TABLE `secret-compass-181513.strava_qa.routes_features`
ADD COLUMN IF NOT EXISTS surface_class STRING;
ALTER TABLE `secret-compass-181513.strava_qa.routes_features`
ADD COLUMN IF NOT EXISTS surface_source STRING;

-- ============================================================
-- STEP 2 (PROD, only after QA passes): add the new columns to the live tables
-- ============================================================

ALTER TABLE `secret-compass-181513.strava.new_routes`
ADD COLUMN IF NOT EXISTS sub_type INTEGER;
ALTER TABLE `secret-compass-181513.strava.new_routes`
ADD COLUMN IF NOT EXISTS surface STRING;
ALTER TABLE `secret-compass-181513.strava.new_routes`
ADD COLUMN IF NOT EXISTS unpaved_pct FLOAT64;

ALTER TABLE `secret-compass-181513.strava.rwgps_routes`
ADD COLUMN IF NOT EXISTS surface STRING;
ALTER TABLE `secret-compass-181513.strava.rwgps_routes`
ADD COLUMN IF NOT EXISTS unpaved_pct FLOAT64;

ALTER TABLE `secret-compass-181513.strava.routes_features`
ADD COLUMN IF NOT EXISTS sub_type INTEGER;
ALTER TABLE `secret-compass-181513.strava.routes_features`
ADD COLUMN IF NOT EXISTS surface STRING;
ALTER TABLE `secret-compass-181513.strava.routes_features`
ADD COLUMN IF NOT EXISTS source_unpaved_pct FLOAT64;
ALTER TABLE `secret-compass-181513.strava.routes_features`
ADD COLUMN IF NOT EXISTS osm_unpaved_pct FLOAT64;
ALTER TABLE `secret-compass-181513.strava.routes_features`
ADD COLUMN IF NOT EXISTS osm_tagged_pct FLOAT64;
ALTER TABLE `secret-compass-181513.strava.routes_features`
ADD COLUMN IF NOT EXISTS unpaved_pct FLOAT64;
ALTER TABLE `secret-compass-181513.strava.routes_features`
ADD COLUMN IF NOT EXISTS surface_class STRING;
ALTER TABLE `secret-compass-181513.strava.routes_features`
ADD COLUMN IF NOT EXISTS surface_source STRING;
