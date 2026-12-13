-- Migration 006: Komoot planned-tours landing table (third route source).
--
-- Run the sections in order with `bq query --use_legacy_sql=false < file` or
-- the BigQuery console. Adjust `secret-compass-181513` if the project differs.
--
-- STEP 1 prepares the QA dataset: creates an empty strava_qa.komoot_routes
-- landing table so dbt can build the three-source routes_features before any
-- Komoot data exists. The pipeline appends to it with:
--   BQ_DESTINATION_TABLE='strava_qa.komoot_routes' python data_pipeline/get_komoot_routes.py
-- Then rebuild the model once so the komoot source is picked up:
--   dbt run --full-refresh --select routes_features --target qa
--
-- STEP 2 applies the same landing table to the live dataset -- only run this
-- once QA testing has passed, before the next pipeline execution and dbt run.
--
-- routes_features itself is NOT recreated here (its schema only gains rows
-- from the new source, not new columns), but a one-time full refresh keeps
-- the merge key space consistent:
--   PROD: dbt run --full-refresh --select routes_features

-- ============================================================
-- STEP 1 (QA): create the landing table in strava_qa
-- ============================================================

CREATE SCHEMA IF NOT EXISTS `secret-compass-181513.strava_qa`;

CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava_qa.komoot_routes` (
  id STRING,
  name STRING,
  description STRING,
  type STRING,
  surface STRING,
  unpaved_pct FLOAT64,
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
  source STRING,
  surfaces_json STRING,
  way_types_json STRING
);

-- ============================================================
-- STEP 2 (PROD, only after QA passes)
-- ============================================================

CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava.komoot_routes` (
  id STRING,
  name STRING,
  description STRING,
  type STRING,
  surface STRING,
  unpaved_pct FLOAT64,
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
  source STRING,
  surfaces_json STRING,
  way_types_json STRING
);
