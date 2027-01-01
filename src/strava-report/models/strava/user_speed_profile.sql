{{ config(materialized='table', enabled=True) }}

-- Derive median riding speed per (distance, elevation) bucket from ride history.
-- Buckets with < 3 rides are excluded; global median is the fallback.
-- Foundation for time-aware route scoring (issue #50).

with bucketed as (
  select
    *,
    case
      when distance_km < 30 then '0-30'
      when distance_km < 50 then '30-50'
      when distance_km < 80 then '50-80'
      when distance_km < 120 then '80-120'
      else '120+'
    end as distance_bucket,
    case
      when total_elevation_gain < 300 then '0-300'
      when total_elevation_gain < 800 then '300-800'
      when total_elevation_gain < 1500 then '800-1500'
      else '1500+'
    end as elevation_bucket
  from {{ ref('activities_features') }}
  where avg_speed is not null
    and distance_km is not null
    and total_elevation_gain is not null
    -- Ride activities only (exclude runs, walks, etc.)
    and type = 'Ride'
),

bucket_stats as (
  select
    distance_bucket,
    elevation_bucket,
    count(*) as ride_count,
    approx_quantiles(avg_speed, 2)[offset(1)] as median_speed_kmh
  from bucketed
  group by distance_bucket, elevation_bucket
),

global_median as (
  select approx_quantiles(avg_speed, 2)[offset(1)] as global_median_speed_kmh
  from bucketed
)

select
  b.distance_bucket,
  b.elevation_bucket,
  b.ride_count,
  b.median_speed_kmh,
  g.global_median_speed_kmh,
  case
    when b.ride_count >= 3 then 'high'
    when b.ride_count >= 1 then 'medium'
    else 'low'
  end as confidence
from bucket_stats b
cross join global_median g
