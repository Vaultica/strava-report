-- Migration 003: activity photos (photos_json column).
--
-- Run the sections in order with `bq query < file` or the BigQuery console.
-- Adjust `secret-compass-181513` if the project differs.
--
-- The pipeline stores the JSON array of photo URLs for each activity in
-- `photos_json`; the dbt `activities_features` model and the dashboard pass it
-- through to the photo carousel UI.
--
-- STEP 1 applies the schema change to the QA tables.
-- STEP 2 applies the schema change to the live tables -- only run this once QA
-- testing has passed, before the next pipeline execution and dbt run.

-- ============================================================
-- STEP 1 (QA): add the new column to the QA tables
-- ============================================================

ALTER TABLE `secret-compass-181513.strava_qa.new_activities`
ADD COLUMN IF NOT EXISTS photos_json STRING;

ALTER TABLE `secret-compass-181513.strava_qa.activities_features`
ADD COLUMN IF NOT EXISTS photos_json STRING;

-- ============================================================
-- STEP 2 (PROD, only after QA passes): add the new column to the live tables
-- ============================================================

ALTER TABLE `secret-compass-181513.strava.new_activities`
ADD COLUMN IF NOT EXISTS photos_json STRING;

ALTER TABLE `secret-compass-181513.strava.activities_features`
ADD COLUMN IF NOT EXISTS photos_json STRING;
