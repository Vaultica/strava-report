{{ config(
    materialized='view',
    enabled=True
) }}

-- Staging: dedupe raw hourly forecasts, keep latest ingested_at per
-- (route_id, segment_index, forecast_time). Cast types and join route metadata.
-- segment_index: variable per route (0 to N), ~10km distance-based segments.
-- Multi-point sampling for time-aware route scoring (issue #50) and
-- relative wind direction analysis (issue #70).
with deduped as (
  select
    route_id,
    segment_index,
    location_lat,
    location_lon,
    forecast_time,
    temp_c,
    precip_mm,
    precip_prob,
    wind_kmh,
    wind_direction,
    gust_kmh,
    weather_code,
    is_day,
    ingested_at
  from {{ source('strava', 'raw_hourly_forecast') }}
  qualify row_number() over (
    partition by route_id, segment_index, forecast_time
    order by ingested_at desc
  ) = 1
)

select
  d.route_id,
  d.segment_index,
  d.location_lat,
  d.location_lon,
  d.forecast_time,
  d.temp_c,
  d.precip_mm,
  d.precip_prob,
  d.wind_kmh,
  d.wind_direction,
  d.gust_kmh,
  d.weather_code,
  d.is_day,
  r.name as route_name,
  r.source as route_source,
  r.distance_km,
  r.type_label as route_type,
  r.surface_class,
  r.route_geog
from deduped d
left join {{ ref('routes_features') }} r
  on r.route_key = d.route_id
