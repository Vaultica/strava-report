{{ config(materialized='incremental',
          unique_key='route_key',
          incremental_strategy='merge',
          enabled=True)
}}

-- Strava side: deduplicate re-fetched routes, keeping the latest fetch
with strava_raw as (
  select
    coalesce(source, 'strava')            as source,
    concat('strava:', cast(id as string)) as route_key,
    cast(id as string)                    as id,
    name,
    description,
    cast(type as string)                  as type,
    round(distance/1000, 1)               as distance_km,
    round(elevation_gain, 0)              as elevation_gain,
    polyline,
    coords_json,
    start_lat,
    start_lng,
    city,
    state,
    country,
    private,
    created_at,
    updated_at
  from {{ source('strava', 'new_routes') }}

  qualify row_number() over (partition by cast(id as string) order by fetched_at desc) = 1
)

-- RideWithGPS side (empty until get_ridewithgps_routes.py has landed rows)
, rwgps_raw as (
  select
    'rwgps'                  as source,
    concat('rwgps:', id)     as route_key,
    id                       as id,
    name,
    description,
    type,
    round(distance/1000, 1)  as distance_km,
    round(elevation_gain, 0) as elevation_gain,
    polyline,
    coords_json,
    start_lat,
    start_lng,
    city,
    state,
    country,
    private,
    created_at,
    updated_at
  from {{ source('strava', 'rwgps_routes') }}

  qualify row_number() over (partition by id order by fetched_at desc) = 1
)

, source_data as (
  select * from strava_raw
  union all
  select * from rwgps_raw

  {% if is_incremental() %}
    where updated_at >= timestamp_sub(current_timestamp(), interval {{ var('routes_lookback_days', 90) }} day)
  {% endif %}
)

, enriched as (
  select
    *,
    -- Per-source deep link so the app does not hardcode platform URLs
    case source
      when 'rwgps' then concat('https://ridewithgps.com/routes/', id)
      else concat('https://www.strava.com/routes/', id)
    end as external_url,
    -- Normalised display type across platforms (strava: int, rwgps: string)
    case
      when source = 'strava' then
        case cast(type as int64)
          when 1 then 'Ride'
          when 2 then 'Run'
          else 'Route'
        end
      when source = 'rwgps' then
        case lower(coalesce(type, ''))
          when 'ride' then 'Ride'
          when 'run' then 'Run'
          when 'hike' then 'Hike'
          when '' then 'Route'
          else concat(upper(substr(type, 1, 1)), substr(type, 2))
        end
      else 'Route'
    end as type_label
  from source_data
)

, geographies as (
  select
    *,
    case
      when coords_json is not null
        and array_length(json_extract_array(coords_json)) >= 2
      then st_geogfromtext(concat(
        'LINESTRING(',
        (
          select string_agg(
            concat(
              format('%.6f', cast(json_value(point, '$[1]') as float64)),
              ' ',
              format('%.6f', cast(json_value(point, '$[0]') as float64))
            ),
            ', ' order by point_offset
          )
          from unnest(json_extract_array(coords_json)) as point with offset as point_offset
        ),
        ')'
      ))
      else null
    end as route_geog
  from enriched
)

select * from geographies
