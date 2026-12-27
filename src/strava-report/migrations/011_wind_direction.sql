-- Migration 011: Add wind_direction column for relative wind analysis (issue #70)
--
-- Adds wind_direction FLOAT64 (degrees 0-360, direction wind comes FROM)
-- to raw_hourly_forecast. Sourced from Open-Meteo wind_direction_10m.
--
-- Additive change — existing rows will have NULL wind_direction until
-- the next forecast ingestion run populates them.
--
-- STEP 1: QA dataset. STEP 2: PROD (only after QA testing passes).

-- ============================================================
-- STEP 1 (QA): add wind_direction to strava_qa.raw_hourly_forecast
-- ============================================================

ALTER TABLE `secret-compass-181513.strava_qa.raw_hourly_forecast`
ADD COLUMN IF NOT EXISTS wind_direction FLOAT64;

-- ============================================================
-- STEP 2 (PROD, only after QA passes): add wind_direction to strava.raw_hourly_forecast
-- ============================================================

ALTER TABLE `secret-compass-181513.strava.raw_hourly_forecast`
ADD COLUMN IF NOT EXISTS wind_direction FLOAT64;
