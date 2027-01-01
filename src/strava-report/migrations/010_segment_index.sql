-- Migration 010: Multi-point weather sampling — add segment_index column
--
-- Adds segment_index INT64 to raw_hourly_forecast so each route can have
-- 5 forecast points (start, 25%, 50%, 75%, end) instead of 1.
-- Foundation for time-aware route scoring (issue #50, item 3).
--
-- Run the sections in order with `bq query < file` or the BigQuery console.
-- Adjust `secret-compass-181513` if the project differs.
--
-- STEP 1 adds the column in the QA dataset (strava_qa).
-- STEP 2 adds the column in the live dataset (strava) — only run after
-- QA testing has passed, and BEFORE deploying the updated ingestion script
-- (which appends segment_index with every row).

-- ============================================================
-- STEP 1 (QA): add segment_index to strava_qa.raw_hourly_forecast
-- ============================================================

ALTER TABLE `secret-compass-181513.strava_qa.raw_hourly_forecast`
ADD COLUMN IF NOT EXISTS segment_index INT64;

-- ============================================================
-- STEP 2 (PROD, only after QA passes): add segment_index to strava.raw_hourly_forecast
-- ============================================================

ALTER TABLE `secret-compass-181513.strava.raw_hourly_forecast`
ADD COLUMN IF NOT EXISTS segment_index INT64;
