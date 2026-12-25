{{ config(
    materialized='table',
    enabled=True
) }}

-- Aggregate hourly forecasts into 3h slots and compute a 0-10 ride score.
-- Score formula (v1, to calibrate):
--   score = 10
--         - 0.06 * precip_prob            (rain chance)
--         - 2.0  * precip_mm              (actual rain)
--         - 0.10 * max(0, wind_kmh - 15)  (wind above comfort)
--         - 0.15 * max(0, gust_kmh - 30)  (gusts above comfort)
--         - temp_penalty(temp_c)          (0 inside 8-22C)
--   clamp to [0, 10]
--
-- Uses segment_index = 2 (midpoint) for backward compatibility.
-- TODO(issue #50 item 4): replace with time-aware scoring that uses all
-- 5 segments weighted by predicted arrival time.
with hourly AS (
  select
    *,
    -- Prior 24h precipitation (range-based lookback)
    sum(precip_mm) over (
      partition by route_id, segment_index
      order by unix_seconds(forecast_time)
      range between 86400 preceding and 3600 preceding
    ) as precip_24h
  from {{ ref('stg_weather__hourly') }}
  where segment_index = 2  -- midpoint; item 4 will use all segments
),

-- Assign each hour to a 3h slot (aligned to 00:00, 03:00, 06:00, ...)
slotted AS (
  select
    *,
    timestamp_sub(
      timestamp_trunc(forecast_time, hour),
      interval mod(extract(hour from forecast_time), 3) hour
    ) as slot_start,
    timestamp_add(
      timestamp_sub(
        timestamp_trunc(forecast_time, hour),
        interval mod(extract(hour from forecast_time), 3) hour
      ),
      interval 3 hour
    ) as slot_end
  from hourly
),

-- Aggregate hourly rows into 3h slots
slot_agg AS (
  select
    route_id,
    slot_start,
    slot_end,
    -- Worst-case / aggregate metrics for the slot
    max(precip_prob) as precip_prob,
    sum(precip_mm) as precip_mm,
    max(wind_kmh) as wind_kmh,
    max(gust_kmh) as gust_kmh,
    avg(temp_c) as temp_c,
    max(precip_24h) as precip_24h
  from slotted
  group by route_id, slot_start, slot_end
),

-- Compute score and flags
-- v2: narrowed comfort zone (10-20C) and stronger cold penalty for winter discrimination
scored AS (
  select
    *,
    -- Raw score before clamping
    10
      - 0.06 * precip_prob
      - 2.0 * precip_mm
      - 0.10 * greatest(0, wind_kmh - 15)
      - 0.15 * greatest(0, gust_kmh - 30)
      - case
          when temp_c < 10 then (10 - temp_c) * 0.8
          when temp_c > 20 then (temp_c - 20) * 0.4
          else 0
        end
    as raw_score
  from slot_agg
)

select
  route_id,
  slot_start,
  slot_end,
  -- Clamp score to [0, 10]
  greatest(0, least(10, raw_score)) as score,
  precip_prob,
  precip_mm,
  wind_kmh,
  gust_kmh,
  temp_c,
  -- Flags as ARRAY<STRING> (filter out NULLs)
  array(
    select flag from unnest([
      if(precip_prob < 25, 'Dry', null),
      if(precip_24h > 5, 'Wet trail risk', null),
      if(gust_kmh > 30, 'Gusty', null),
      if(temp_c < 8, 'Cold', null)
    ]) as flag
    where flag is not null
  ) as flags
from scored
