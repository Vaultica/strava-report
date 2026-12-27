-- Migration 013: Partition raw_hourly_forecast by DATE(forecast_time) with
-- 30-day expiration + cluster by route_id, segment_index (issue #73)
--
-- BigQuery cannot ALTER a table to add partitioning — the table must be
-- recreated. This migration:
--   1. Creates a new table partitioned by DATE(forecast_time), clustered by
--      (route_id, segment_index), with 30-day partition expiration.
--   2. Copies the last 30 days of forecast_time from the old table.
--   3. Swaps old → new.
--
-- Data older than 30 days is dropped during the copy. This is intentional:
-- forecasts older than 30 days are stale and have no analytical value yet.
--
-- Downtime: brief. Run immediately after a scheduled pipeline run completes
-- (pipeline runs every 3h). The pipeline appends to raw_hourly_forecast, so
-- any rows written between DROP and RENAME would be lost — keep the window
-- small.
--
-- STEP 1: QA dataset. STEP 2: PROD (only after QA testing passes).

-- ============================================================
-- STEP 1 (QA): migrate strava_qa.raw_hourly_forecast
-- ============================================================

-- 1a. Create new partitioned + clustered table
CREATE TABLE `secret-compass-181513.strava_qa.raw_hourly_forecast_new`
PARTITION BY DATE(forecast_time)
CLUSTER BY route_id, segment_index
OPTIONS(
  partition_expiration_days=30,
  description='Open-Meteo hourly forecasts. Partitioned by forecast_time (30d expiration), clustered by route_id+segment_index. Issue #73.'
) AS
SELECT
  route_id,
  segment_index,
  location_lat,
  location_lon,
  forecast_time,
  ingested_at,
  temp_c,
  precip_mm,
  precip_prob,
  wind_kmh,
  wind_direction,
  gust_kmh,
  weather_code,
  is_day
FROM `secret-compass-181513.strava_qa.raw_hourly_forecast`
WHERE forecast_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY);

-- 1b. Swap tables
DROP TABLE `secret-compass-181513.strava_qa.raw_hourly_forecast`;
ALTER TABLE `secret-compass-181513.strava_qa.raw_hourly_forecast_new`
  RENAME TO raw_hourly_forecast;

-- ============================================================
-- STEP 2 (PROD, only after QA passes): migrate strava.raw_hourly_forecast
-- ============================================================

-- 2a. Create new partitioned + clustered table
CREATE TABLE `secret-compass-181513.strava.raw_hourly_forecast_new`
PARTITION BY DATE(forecast_time)
CLUSTER BY route_id, segment_index
OPTIONS(
  partition_expiration_days=30,
  description='Open-Meteo hourly forecasts. Partitioned by forecast_time (30d expiration), clustered by route_id+segment_index. Issue #73.'
) AS
SELECT
  route_id,
  segment_index,
  location_lat,
  location_lon,
  forecast_time,
  ingested_at,
  temp_c,
  precip_mm,
  precip_prob,
  wind_kmh,
  wind_direction,
  gust_kmh,
  weather_code,
  is_day
FROM `secret-compass-181513.strava.raw_hourly_forecast`
WHERE forecast_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY);

-- 2b. Swap tables
DROP TABLE `secret-compass-181513.strava.raw_hourly_forecast`;
ALTER TABLE `secret-compass-181513.strava.raw_hourly_forecast_new`
  RENAME TO raw_hourly_forecast;
