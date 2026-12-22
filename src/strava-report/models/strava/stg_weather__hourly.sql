{{ config(
    materialized='view',
    enabled=True
) }}

-- Staging: dedupe raw hourly forecasts, keep latest ingested_at per
-- (route_id, forecast_time). Cast types and join route metadata.
with deduped as (
  select
    route_id,
    location_lat,
    location_lon,
    forecast_time,
    temp_c,
    precip_mm,
    precip_prob,
    wind_kmh,
    gust_kmh,
    weather_code,
    ingested_at
  from {{ source('strava', 'raw_hourly_forecast') }}
  qualify row_number() over (
    partition by route_id, forecast_time
    order by ingested_at desc
  ) = 1
)

select
  d.route_id,
  d.location_lat,
  d.location_lon,
  d.forecast_time,
  d.temp_c,
  d.precip_mm,
  d.precip_prob,
  d.wind_kmh,
  d.gust_kmh,
  d.weather_code,
  r.name as route_name,
  r.source as route_source,
  r.distance_km,
  r.type_label as route_type,
  r.surface_class,
  r.route_geog
from deduped d
left join {{ ref('routes_features') }} r
  on r.route_key = d.route_id
