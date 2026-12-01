-- Migration 002: multi-source routes catalogue (Strava + RideWithGPS).
--
-- Run the sections in order with `bq query < file` or the BigQuery console.
-- Adjust `secret-compass-181513` if the project differs.
--
-- STEP 1 prepares the QA dataset: refreshes the new_routes copy, adds the
-- `source` column, and creates an empty rwgps_routes landing table so dbt can
-- build the multi-source routes_features before any RideWithGPS data exists.
-- STEP 2 applies the same changes to the live dataset -- only run this once QA
-- testing has passed, before the next pipeline execution and dbt run.
--
-- Note: routes_features itself is NOT recreated here. Because the model's
-- unique key changes from `id` to `route_key`, rebuild it once with dbt after
-- the relevant step:
--   QA:  dbt run --full-refresh --select routes_features --target qa
--   PROD: dbt run --full-refresh --select routes_features

-- ============================================================
-- STEP 1 (QA): prepare strava_qa
-- ============================================================

CREATE SCHEMA IF NOT EXISTS `secret-compass-181513.strava_qa`;

-- 1a. Fresh copy of the raw routes table
CREATE OR REPLACE TABLE `secret-compass-181513.strava_qa.new_routes` AS
SELECT * FROM `secret-compass-181513.strava.new_routes`;

-- 1b. Add the source column (idempotent)
ALTER TABLE `secret-compass-181513.strava_qa.new_routes`
ADD COLUMN IF NOT EXISTS source STRING;

-- 1c. Empty RideWithGPS landing table -- the pipeline appends to this, but dbt
-- needs it to exist even when the rwgps_credentials secret is not yet set
CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava_qa.rwgps_routes` (
  id STRING,
  name STRING,
  description STRING,
  type STRING,
  distance FLOAT64,
  elevation_gain FLOAT64,
  polyline STRING,
  coords_json STRING,
  start_lat FLOAT64,
  start_lng FLOAT64,
  city STRING,
  state STRING,
  country STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  private BOOLEAN,
  fetched_at TIMESTAMP,
  source STRING
);

-- Then: dbt run --full-refresh --select routes_features --target qa

-- ============================================================
-- STEP 2 (PROD, only after QA passes)
-- ============================================================

ALTER TABLE `secret-compass-181513.strava.new_routes`
ADD COLUMN IF NOT EXISTS source STRING;

CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava.rwgps_routes` (
  id STRING,
  name STRING,
  description STRING,
  type STRING,
  distance FLOAT64,
  elevation_gain FLOAT64,
  polyline STRING,
  coords_json STRING,
  start_lat FLOAT64,
  start_lng FLOAT64,
  city STRING,
  state STRING,
  country STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  private BOOLEAN,
  fetched_at TIMESTAMP,
  source STRING
);

-- Then, after deploying the updated pipeline image:
-- dbt run --full-refresh --select routes_features
