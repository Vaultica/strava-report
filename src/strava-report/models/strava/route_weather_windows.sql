{{ config(
    materialized='table',
    partition_by={
        'field': 'slot_start',
        'data_type': 'timestamp',
        'granularity': 'day',
    },
    cluster_by=['route_id'],
    enabled=True
) }}

-- Aggregate hourly forecasts into 3h slots and compute a 0-10 ride score.
-- Score formula (v1, to calibrate):
--   score = 10
--         - 0.06 * precip_prob            (rain chance)
--         - 2.0  * precip_mm              (actual rain)
--         - 0.10 * max(0, wind_kmh - 15)  (wind above comfort)
--         - 0.15 * max(0, gust_kmh - 30)  (gusts above comfort)
--         - temp_penalty(temp_c)          (0 inside 15-25C)
--         - 2.5 if slot contains dark hours (is_day=0)  (#96)
--   clamp to [0, 10]
--
-- Uses the middle segment per route (dynamic: floor(max_segment_index / 2)).
-- Segment count varies by route length (~10km segments, issue #70).
-- TODO(issue #50 item 4): replace with time-aware scoring that uses all
-- segments weighted by predicted arrival time.
with route_midpoints AS (
  SELECT
    route_id,
    CAST(FLOOR(MAX(segment_index) / 2) AS INT64) AS mid_segment_index
  FROM {{ ref('stg_weather__hourly') }}
  GROUP BY route_id
),
hourly AS (
  select
    h.*,
    -- Prior 24h precipitation (range-based lookback)
    sum(h.precip_mm) over (
      partition by h.route_id, h.segment_index
      order by unix_seconds(h.forecast_time)
      range between 86400 preceding and 3600 preceding
    ) as precip_24h
  from {{ ref('stg_weather__hourly') }} h
  inner join route_midpoints m
    on h.route_id = m.route_id
    and h.segment_index = m.mid_segment_index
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
    max(precip_24h) as precip_24h,
    -- Representative weather code for the slot: severity-weighted pick
    -- (clear < cloudy < fog < drizzle < rain/snow < thunderstorm) (#95)
    max_by(
      weather_code,
      case
        when weather_code is null then null
        when weather_code = 0 then 0
        when weather_code in (1, 2, 3) then 1
        when weather_code in (45, 48) then 2
        when weather_code between 51 and 57 then 3
        when weather_code between 61 and 67 then 4
        when weather_code between 71 and 77 then 4
        when weather_code between 80 and 82 then 4
        when weather_code in (85, 86) then 4
        when weather_code >= 95 then 5
        else 1
      end
    ) as weather_code,
    -- Night if any hour in the slot is dark (worst-wins, #95)
    min(is_day) as is_day
  from slotted
  group by route_id, slot_start, slot_end
),

-- Compute score and flags
-- v3: comfort zone 15-25C, gradual temp penalty below 15C
-- v4: darkness penalty — slots containing dark hours (is_day=0, i.e. any of
--   the slot's 3 hours is night) score -2.5, so late/dark starts stop
--   topping suggestions. Season-aware via Open-Meteo is_day (#96).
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
          when temp_c < 15 then (15 - temp_c) * 0.5
          when temp_c > 25 then (temp_c - 25) * 0.4
          else 0
        end
      - case when is_day = 0 then 2.5 else 0 end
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
  weather_code,
  is_day,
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
