-- Migration 001: add the map_polyline column for activity map previews (Phase 1).
--
-- Run the sections in order with `bq query < file` or the BigQuery console.
-- Adjust `secret-compass-181513` if the project differs.
--
-- STEP 1 copies the live tables into a `strava_qa` dataset (same project) so the
-- pipeline, dbt model and app can be tested against QA data before going live.
-- STEP 2 applies the schema change to the QA tables.
-- STEP 3 applies the schema change to the live tables -- only run this once QA
-- testing has passed, before the next pipeline execution and dbt run.

-- ============================================================
-- STEP 1 (QA): copy live tables into strava_qa
-- ============================================================

CREATE SCHEMA IF NOT EXISTS `secret-compass-181513.strava_qa`;

CREATE OR REPLACE TABLE `secret-compass-181513.strava_qa.new_activities` AS
SELECT * FROM `secret-compass-181513.strava.new_activities`;

-- activities_features is partitioned by start_date (dbt incremental model);
-- recreate that partitioning on the QA copy.
CREATE OR REPLACE TABLE `secret-compass-181513.strava_qa.activities_features`
PARTITION BY DATE(start_date) AS
SELECT * FROM `secret-compass-181513.strava.activities_features`;

-- ============================================================
-- STEP 2 (QA): add the new column to the QA tables
-- ============================================================

ALTER TABLE `secret-compass-181513.strava_qa.new_activities`
ADD COLUMN IF NOT EXISTS map_polyline STRING;

ALTER TABLE `secret-compass-181513.strava_qa.activities_features`
ADD COLUMN IF NOT EXISTS map_polyline STRING;

-- ============================================================
-- STEP 3 (PROD, only after QA passes): add the new column to the live tables
-- ============================================================

ALTER TABLE `secret-compass-181513.strava.new_activities`
ADD COLUMN IF NOT EXISTS map_polyline STRING;

ALTER TABLE `secret-compass-181513.strava.activities_features`
ADD COLUMN IF NOT EXISTS map_polyline STRING;
