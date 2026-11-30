{{ config(materialized='incremental',
          unique_key='id',
          incremental_strategy='merge',
          enabled=True)
}}

with raw_source as (
  select
    id,
    name,
    description,
    type,
    round(distance/1000, 1)     as distance_km,
    round(elevation_gain, 0)    as elevation_gain,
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

  -- Deduplicate re-fetched routes, keeping the latest fetch
  qualify row_number() over (partition by id order by fetched_at desc) = 1
)

, source_data as (
  select * from raw_source

  {% if is_incremental() %}
    where updated_at >= timestamp_sub(current_timestamp(), interval {{ var('routes_lookback_days', 90) }} day)
  {% endif %}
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
  from source_data
)

select * from geographies
