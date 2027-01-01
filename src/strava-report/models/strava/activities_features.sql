{{ config(persist_docs={'relation': True},
          materialized='incremental',
          unique_key='id',
          incremental_strategy='insert_overwrite',
          partition_by=
            {
               "field": "start_date",
               "data_type": "datetime",
               "granularity": "day"
            },
          enabled=True)
}}

with raw_source as (
  select
    id,
    name,
    round(average_speed*3.6, 1)                                                        as avg_speed,
    average_speed,
    average_heartrate,
    average_watts,
    round(distance/1000, 1)                                                            as distance_km,
    elapsed_time,
    justify_interval((make_interval(second => elapsed_time)))                          as elapsed_time_interval,

    -- FIXED TIMESTAMP PARSING HOOK:
    -- Safely casts strings (with or without 'Z') to TIMESTAMP, then shifts it directly to a DATETIME object
    case
      when ends_with(start_date_local, 'Z') then datetime(safe_cast(start_date_local as timestamp))
      else safe_cast(start_date_local as datetime)
    end as start_date,

    extract(year from case
      when ends_with(start_date_local, 'Z') then datetime(safe_cast(start_date_local as timestamp))
      else safe_cast(start_date_local as datetime)
    end) as start_year,

    extract(month from case
      when ends_with(start_date_local, 'Z') then datetime(safe_cast(start_date_local as timestamp))
      else safe_cast(start_date_local as datetime)
    end) as start_month,

    extract(dayofweek from case
      when ends_with(start_date_local, 'Z') then datetime(safe_cast(start_date_local as timestamp))
      else safe_cast(start_date_local as datetime)
    end) as start_day,

    start_date_local,
    map_polyline,
    -- start/end coordinates stored as 'lat, lng' strings by the fetcher
    safe_cast(split(trim(start_latlng), ',')[offset(0)] as float64) as start_lat,
    safe_cast(split(trim(start_latlng), ',')[offset(1)] as float64) as start_lng,
    safe_cast(split(trim(end_latlng), ',')[offset(0)] as float64) as end_lat,
    safe_cast(split(trim(end_latlng), ',')[offset(1)] as float64) as end_lng,
    round(total_elevation_gain, 0) as total_elevation_gain,
    type,
    gear_id,
    average_temp,
    moving_time,
    justify_interval((make_interval(second => moving_time)))                           as moving_time_interval,
    photo_count,
    photos_json,
    kudos_count,
    athlete_count,
    description,
    ingested_at
  from {{ source('strava', 'new_activities') }} activities

  -- Updated filter constraint
  where (
    safe_cast(start_date_local as datetime) is not null
    or safe_cast(start_date_local as timestamp) is not null
  )
)

, deduped as (
  select * from raw_source

  {% if is_incremental() %}
    where start_date >= datetime_sub(current_datetime(), interval {{ var('lookback_days', 30) }} day)
  {% endif %}

  -- The append-only pipeline re-fetches the last 30 activities every run, so
  -- each activity has one row per nightly sync with an identical
  -- start_date_local: order by ingested_at so the newest ingest deterministically
  -- wins (rows pre-dating the column have NULL, which sorts last on DESC).
  qualify row_number() over (partition by id order by ingested_at desc) = 1
)

, source_data as (
  -- ingested_at is only the dedup tiebreaker; keep it out of the model schema
  select * except (ingested_at) from deduped
)

, gear as (
  select
    id,
    bike
  from {{ ref('strava_gear') }}
  -- Deduplicate old gear_id
  qualify row_number() over (partition by id order by id) = 1 -- Assures 1 row per ID
)

select
     activities.*,
     gear.bike
from source_data as activities
-- some activities don't have a gear
left join gear
     on activities.gear_id = gear.id
