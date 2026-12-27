-- Migration 012: Add is_day column for daylight/darkness indicator (issue #72)
--
-- Adds is_day INT64 (1 = daylight, 0 = darkness) to raw_hourly_forecast.
-- Sourced from Open-Meteo hourly is_day variable.
--
-- Additive change — existing rows will have NULL is_day until
-- the next forecast ingestion run populates them.
--
-- STEP 1: QA dataset. STEP 2: PROD (only after QA testing passes).

-- ============================================================
-- STEP 1 (QA): add is_day to strava_qa.raw_hourly_forecast
-- ============================================================

ALTER TABLE `secret-compass-181513.strava_qa.raw_hourly_forecast`
ADD COLUMN IF NOT EXISTS is_day INT64;

-- ============================================================
-- STEP 2 (PROD, only after QA passes): add is_day to strava.raw_hourly_forecast
-- ============================================================

ALTER TABLE `secret-compass-181513.strava.raw_hourly_forecast`
ADD COLUMN IF NOT EXISTS is_day INT64;
