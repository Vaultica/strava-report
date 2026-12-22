-- Migration 009: Weather Window Watch — raw forecast + scoring tables
--
-- Run the sections in order with `bq query < file` or the BigQuery console.
-- Adjust `secret-compass-181513` if the project differs.
--
-- Creates three tables for the weather feature:
--   1. raw_hourly_forecast  — append-only landing of Open-Meteo hourly data
--   2. route_weather_windows — dbt-model: 3h slots with computed score + flags
--   3. weather_alerts        — dbt-model: alert rows when thresholds are crossed
--
-- STEP 1 creates the tables in the QA dataset (strava_qa).
-- STEP 2 creates the tables in the live dataset (strava) — only run after
-- QA testing has passed.

-- ============================================================
-- STEP 1 (QA): create weather tables in strava_qa
-- ============================================================

CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava_qa.raw_hourly_forecast` (
  route_id STRING,
  location_lat FLOAT64,
  location_lon FLOAT64,
  forecast_time TIMESTAMP,
  ingested_at TIMESTAMP,
  temp_c FLOAT64,
  precip_mm FLOAT64,
  precip_prob INT64,
  wind_kmh FLOAT64,
  gust_kmh FLOAT64,
  weather_code INT64
);

CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava_qa.route_weather_windows` (
  route_id STRING,
  slot_start TIMESTAMP,
  slot_end TIMESTAMP,
  score FLOAT64,
  precip_prob INT64,
  precip_mm FLOAT64,
  wind_kmh FLOAT64,
  gust_kmh FLOAT64,
  temp_c FLOAT64,
  flags ARRAY<STRING>
);

CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava_qa.weather_alerts` (
  alert_id STRING,
  route_id STRING,
  rule_id STRING,
  slot_start TIMESTAMP,
  score FLOAT64,
  created_at TIMESTAMP,
  notified_at TIMESTAMP
);

-- ============================================================
-- STEP 2 (PROD, only after QA passes): create weather tables in strava
-- ============================================================

CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava.raw_hourly_forecast` (
  route_id STRING,
  location_lat FLOAT64,
  location_lon FLOAT64,
  forecast_time TIMESTAMP,
  ingested_at TIMESTAMP,
  temp_c FLOAT64,
  precip_mm FLOAT64,
  precip_prob INT64,
  wind_kmh FLOAT64,
  gust_kmh FLOAT64,
  weather_code INT64
);

CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava.route_weather_windows` (
  route_id STRING,
  slot_start TIMESTAMP,
  slot_end TIMESTAMP,
  score FLOAT64,
  precip_prob INT64,
  precip_mm FLOAT64,
  wind_kmh FLOAT64,
  gust_kmh FLOAT64,
  temp_c FLOAT64,
  flags ARRAY<STRING>
);

CREATE TABLE IF NOT EXISTS `secret-compass-181513.strava.weather_alerts` (
  alert_id STRING,
  route_id STRING,
  rule_id STRING,
  slot_start TIMESTAMP,
  score FLOAT64,
  created_at TIMESTAMP,
  notified_at TIMESTAMP
);
