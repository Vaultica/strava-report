{{ config(materialized='table', enabled=True) }}

-- Predict riding speed for each route based on the user's speed profile.
-- Joins routes_features to user_speed_profile on distance + elevation buckets.
-- Falls back to global median when the bucket has insufficient data.
-- Foundation for time-aware route scoring (issue #50).

with route_buckets as (
  select
    route_key,
    distance_km,
    elevation_gain,
    case
      when distance_km < 30 then '0-30'
      when distance_km < 50 then '30-50'
      when distance_km < 80 then '50-80'
      when distance_km < 120 then '80-120'
      else '120+'
    end as distance_bucket,
    case
      when elevation_gain < 300 then '0-300'
      when elevation_gain < 800 then '300-800'
      when elevation_gain < 1500 then '800-1500'
      else '1500+'
    end as elevation_bucket
  from {{ ref('routes_features') }}
  where distance_km is not null
),

joined as (
  select
    rb.route_key,
    rb.distance_km,
    rb.elevation_gain,
    rb.distance_bucket,
    rb.elevation_bucket,
    coalesce(usp.median_speed_kmh, usp.global_median_speed_kmh) as predicted_speed_kmh,
    case
      when usp.ride_count >= 3 then 'high'
      when usp.ride_count >= 1 then 'medium'
      else 'low'
    end as speed_confidence,
    coalesce(usp.ride_count, 0) as bucket_ride_count
  from route_buckets rb
  left join {{ ref('user_speed_profile') }} usp
    on rb.distance_bucket = usp.distance_bucket
    and rb.elevation_bucket = usp.elevation_bucket
)

select * from joined
