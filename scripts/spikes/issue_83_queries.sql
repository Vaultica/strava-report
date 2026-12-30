SELECT
  r.route_key,
  r.name,
  r.distance_km,
  r.source,
  IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS base_speed,
  ps.speed_confidence,
  r.distance_km / IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS total_hours,
  CAST((r.distance_km / IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh)) * 3600 AS INT64) + 7200 AS upper_seconds
FROM `secret-compass-181513.strava_qa.routes_features` r
LEFT JOIN `secret-compass-181513.strava_qa.route_predicted_speed` ps
  ON ps.route_key = r.route_key
WHERE r.route_key IN ('rwgps:30884395', 'rwgps:56436869', 'rwgps:40752032')
ORDER BY r.route_key;

WITH params_base AS (
  SELECT
    r.route_key,
    r.distance_km,
    IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS base_speed,
    r.distance_km / IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS total_hours
  FROM `secret-compass-181513.strava_qa.routes_features` r
  LEFT JOIN `secret-compass-181513.strava_qa.route_predicted_speed` ps
    ON ps.route_key = r.route_key
  WHERE r.route_key IN ('rwgps:30884395', 'rwgps:56436869', 'rwgps:40752032')
),
params AS (
  SELECT *, CAST(total_hours * 3600 AS INT64) + 7200 AS upper_seconds
  FROM params_base
),
bounded AS (
  SELECT
    f.route_id,
    f.ingested_at,
    f.segment_index,
    f.forecast_time,
    f.location_lat,
    f.location_lon,
    f.temp_c,
    f.precip_prob,
    f.precip_mm,
    f.wind_kmh,
    f.wind_direction,
    f.gust_kmh,
    f.weather_code,
    f.is_day
  FROM `secret-compass-181513.strava_qa.raw_hourly_forecast` f
  JOIN params p ON f.route_id = p.route_key
  WHERE f.forecast_time >= TIMESTAMP('2026-12-31 09:00:00+00')
    AND f.forecast_time <= TIMESTAMP_ADD(TIMESTAMP('2026-12-31 09:00:00+00'), INTERVAL p.upper_seconds SECOND)
    AND f.ingested_at >= TIMESTAMP('2026-12-23 21:13:45+00')
    AND f.ingested_at <= TIMESTAMP('2026-12-30 21:13:45+00')
    AND f.segment_index IS NOT NULL
),
by_segment AS (
  SELECT
    route_id,
    ingested_at,
    segment_index,
    COUNT(*) AS row_count,
    COUNT(DISTINCT forecast_time) AS forecast_time_count,
    COUNTIF(
      forecast_time IS NULL OR location_lat IS NULL OR location_lon IS NULL
      OR temp_c IS NULL OR precip_prob IS NULL OR precip_mm IS NULL
      OR wind_kmh IS NULL OR wind_direction IS NULL OR gust_kmh IS NULL
      OR weather_code IS NULL OR is_day IS NULL
    ) AS incomplete_rows
  FROM bounded
  GROUP BY route_id, ingested_at, segment_index
)
SELECT
  route_id,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', ingested_at) AS ingested_at,
  COUNT(*) AS segment_count,
  MIN(segment_index) AS min_segment_index,
  MAX(segment_index) AS max_segment_index,
  SUM(row_count) AS row_count,
  MIN(forecast_time_count) AS min_forecast_times,
  MAX(forecast_time_count) AS max_forecast_times,
  SUM(incomplete_rows) AS incomplete_rows
FROM by_segment
GROUP BY route_id, ingested_at
ORDER BY route_id, ingested_at;

WITH params_base AS (
  SELECT
    r.route_key,
    r.distance_km,
    IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS base_speed,
    r.distance_km / IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS total_hours
  FROM `secret-compass-181513.strava_qa.routes_features` r
  LEFT JOIN `secret-compass-181513.strava_qa.route_predicted_speed` ps
    ON ps.route_key = r.route_key
  WHERE r.route_key IN ('rwgps:30884395', 'rwgps:56436869', 'rwgps:40752032')
),
params AS (
  SELECT *, CAST(total_hours * 3600 AS INT64) + 7200 AS upper_seconds
  FROM params_base
),
bounded AS (
  SELECT
    f.route_id,
    f.ingested_at,
    f.segment_index,
    f.forecast_time,
    f.location_lat,
    f.location_lon,
    f.temp_c,
    f.precip_prob,
    f.precip_mm,
    f.wind_kmh,
    f.wind_direction,
    f.gust_kmh,
    f.weather_code,
    f.is_day,
    p.total_hours
  FROM `secret-compass-181513.strava_qa.raw_hourly_forecast` f
  JOIN params p ON f.route_id = p.route_key
  WHERE f.forecast_time >= TIMESTAMP('2026-12-31 09:00:00+00')
    AND f.forecast_time <= TIMESTAMP_ADD(TIMESTAMP('2026-12-31 09:00:00+00'), INTERVAL p.upper_seconds SECOND)
    AND f.ingested_at >= TIMESTAMP('2026-12-23 21:13:45+00')
    AND f.ingested_at <= TIMESTAMP('2026-12-30 21:13:45+00')
    AND f.segment_index IS NOT NULL
),
segmented AS (
  SELECT
    b.*,
    COUNT(DISTINCT segment_index) OVER (PARTITION BY route_id, ingested_at) AS num_segments,
    DENSE_RANK() OVER (PARTITION BY route_id, ingested_at ORDER BY segment_index) - 1 AS segment_order
  FROM bounded b
),
ranked AS (
  SELECT
    s.*,
    TIMESTAMP_ADD(
      TIMESTAMP('2026-12-31 09:00:00+00'),
      INTERVAL CAST(total_hours * CASE
        WHEN num_segments > 1 THEN segment_order / (num_segments - 1)
        ELSE 0
      END * 3600000000 AS INT64) MICROSECOND
    ) AS arrival_time
  FROM segmented s
),
closest AS (
  SELECT
    r.*,
    ROW_NUMBER() OVER (
      PARTITION BY route_id, ingested_at, segment_index
      ORDER BY ABS(TIMESTAMP_DIFF(forecast_time, arrival_time, MICROSECOND)), forecast_time
    ) AS rn
  FROM ranked r
)
SELECT
  route_id,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', ingested_at) AS ingested_at,
  segment_index,
  segment_order,
  num_segments,
  total_hours,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', forecast_time) AS forecast_time,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', arrival_time) AS arrival_time,
  location_lat,
  location_lon,
  temp_c,
  precip_prob,
  precip_mm,
  wind_kmh,
  wind_direction,
  gust_kmh,
  weather_code,
  is_day
FROM closest
WHERE rn = 1
ORDER BY route_id, ingested_at, segment_index;

WITH params_base AS (
  SELECT
    r.route_key,
    r.distance_km,
    IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS base_speed,
    r.distance_km / IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS total_hours
  FROM `secret-compass-181513.strava_qa.routes_features` r
  LEFT JOIN `secret-compass-181513.strava_qa.route_predicted_speed` ps
    ON ps.route_key = r.route_key
  WHERE r.route_key IN ('rwgps:30884395', 'rwgps:56436869', 'rwgps:40752032')
),
params AS (
  SELECT *, CAST(total_hours * 3600 AS INT64) + 7200 AS upper_seconds
  FROM params_base
)
SELECT
  f.route_id,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', f.ingested_at) AS ingested_at,
  f.segment_index,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', f.forecast_time) AS forecast_time,
  f.location_lat,
  f.location_lon,
  f.temp_c,
  f.precip_prob,
  f.precip_mm,
  f.wind_kmh,
  f.wind_direction,
  f.gust_kmh,
  f.weather_code,
  f.is_day
FROM `secret-compass-181513.strava_qa.raw_hourly_forecast` f
JOIN params p ON f.route_id = p.route_key
WHERE f.forecast_time >= TIMESTAMP('2026-12-31 09:00:00+00')
  AND f.forecast_time <= TIMESTAMP_ADD(TIMESTAMP('2026-12-31 09:00:00+00'), INTERVAL p.upper_seconds SECOND)
  AND f.ingested_at >= TIMESTAMP('2026-12-23 21:13:45+00')
  AND f.ingested_at <= TIMESTAMP('2026-12-30 21:13:45+00')
  AND f.segment_index IS NOT NULL
ORDER BY f.route_id, f.ingested_at, f.segment_index, f.forecast_time;

WITH params_base AS (
  SELECT
    r.route_key,
    r.distance_km,
    IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS base_speed,
    r.distance_km / IF(ps.predicted_speed_kmh IS NULL OR ps.predicted_speed_kmh = 0, 20.0, ps.predicted_speed_kmh) AS total_hours
  FROM `secret-compass-181513.strava_qa.routes_features` r
  LEFT JOIN `secret-compass-181513.strava_qa.route_predicted_speed` ps
    ON ps.route_key = r.route_key
  WHERE r.route_key IN ('rwgps:30884395', 'rwgps:56436869', 'rwgps:40752032')
),
params AS (
  SELECT *, CAST(total_hours * 3600 AS INT64) + 7200 AS upper_seconds
  FROM params_base
)
SELECT
  s.route_id,
  s.segment_index,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', s.forecast_time) AS forecast_time,
  s.location_lat,
  s.location_lon,
  s.temp_c,
  s.precip_prob,
  s.precip_mm,
  s.wind_kmh,
  s.wind_direction,
  s.gust_kmh,
  s.weather_code,
  s.is_day
FROM `secret-compass-181513.strava_qa.stg_weather__hourly` s
JOIN params p ON s.route_id = p.route_key
WHERE s.forecast_time >= TIMESTAMP('2026-12-31 09:00:00+00')
  AND s.forecast_time <= TIMESTAMP_ADD(TIMESTAMP('2026-12-31 09:00:00+00'), INTERVAL p.upper_seconds SECOND)
ORDER BY s.route_id, s.segment_index, s.forecast_time;
