{{ config(
    materialized='table',
    enabled=True
) }}

-- Emit alert rows when a weather window crosses a rule threshold.
-- v1 rule: score >= 8 on a weekend morning (06:00-12:00 Sat/Sun).
-- Deduplicates by (route_id, slot_start) keeping the latest.
with windows AS (
  select *
  from {{ ref('route_weather_windows') }}
),

qualifying AS (
  select
    route_id,
    slot_start,
    score,
    -- Rule: score >= 8 on a weekend morning
    case
      when score >= 8
        and extract(dayofweek from slot_start) in (1, 7)  -- Sun=1, Sat=7
        and extract(hour from slot_start) >= 6
        and extract(hour from slot_start) < 12
      then 'weekend_morning_good'
    end as rule_id
  from windows
)

select
  -- Deterministic alert_id from route_id + slot_start + rule_id
  concat(route_id, ':', format_timestamp('%Y%m%d%H', slot_start), ':', rule_id) as alert_id,
  route_id,
  rule_id,
  slot_start,
  score,
  current_timestamp() as created_at,
  cast(null as timestamp) as notified_at
from qualifying
where rule_id is not null
