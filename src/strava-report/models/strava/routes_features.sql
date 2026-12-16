{{ config(persist_docs={'relation': True},
          persist_docs={'relation': True},
          materialized='incremental',
          unique_key='route_key',
          incremental_strategy='merge',
          on_schema_change='append_new_columns',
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
    sub_type,
    surface,
    case when cast(unpaved_pct as float64) >= 0
      then cast(unpaved_pct as float64) end as source_unpaved_pct,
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
    cast(null as string)     as surfaces_json,
    elevations_json,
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
    cast(null as int64)      as sub_type,
    surface,
    case when cast(unpaved_pct as float64) >= 0
      then cast(unpaved_pct as float64) end as source_unpaved_pct,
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
    cast(null as string)     as surfaces_json,
    elevations_json,
    created_at,
    updated_at
  from {{ source('strava', 'rwgps_routes') }}

  qualify row_number() over (partition by id order by fetched_at desc) = 1
)

-- Komoot side (planned tours from get_komoot_routes.py; surface/unpaved_pct
-- are distance-weighted from Komoot's own per-segment `sb#*` data at ingest)
, komoot_raw as (
  select
    'komoot'                 as source,
    concat('komoot:', id)    as route_key,
    id                       as id,
    name,
    description,
    type,
    cast(null as int64)      as sub_type,
    surface,
    case when cast(unpaved_pct as float64) >= 0
      then cast(unpaved_pct as float64) end as source_unpaved_pct,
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
    surfaces_json,
    elevations_json,
    created_at,
    updated_at
  from {{ source('strava', 'komoot_routes') }}

  qualify row_number() over (partition by id order by fetched_at desc) = 1
)

, source_data as (
  select * from strava_raw
  union all
  select * from rwgps_raw
  union all
  select * from komoot_raw

  {% if is_incremental() %}
    -- Komoot rows always re-process: their updated_at is the tour's planned
    -- date (often years old), and they're few, so the lookback would skip
    -- them and the merge would never fill in re-synced fields.
    where updated_at >= timestamp_sub(current_timestamp(), interval {{ var('routes_lookback_days', 90) }} day)
      or source = 'komoot'
  {% endif %}
)

, enriched as (
  select
    *,
    -- Per-source deep link so the app does not hardcode platform URLs
    case source
      when 'rwgps' then concat('https://ridewithgps.com/routes/', id)
      when 'komoot' then concat('https://www.komoot.com/tour/', id)
      else concat('https://www.strava.com/routes/', id)
    end as external_url,
    -- Normalised display type across platforms (strava: int, others: string)
    case
      when source = 'strava' then
        case cast(type as int64)
          when 1 then 'Ride'
          when 2 then 'Run'
          else 'Route'
        end
      when source in ('rwgps', 'komoot') then
        case lower(coalesce(type, ''))
          when 'ride' then 'Ride'
          when 'run' then 'Run'
          when 'hike' then 'Hike'
          when 'racebike' then 'Road'
          when 'mtb' then 'MTB'
          when 'touringbicycle' then 'Touring'
          when '' then 'Route'
          else concat(upper(substr(type, 1, 1)), substr(type, 2))
        end
      else 'Route'
    end as type_label
  from source_data
)

{% if var('enable_osm_surface', false) %}
, osm_surfaced as (
  select
    enriched.*,
    osm.unpaved_pct as osm_unpaved_pct,
    osm.tagged_pct  as osm_tagged_pct
  from enriched
  left join {{ ref('routes_surface') }} osm
    on osm.route_key = enriched.route_key
)
{% else %}
, osm_surfaced as (
  select
    *,
    cast(null as float64) as osm_unpaved_pct,
    cast(null as float64) as osm_tagged_pct
  from enriched
)
{% endif %}

-- Unified surface measure. Priority: source-provided surface (RideWithGPS
-- native data or Overpass-derived values landed by the pipelines), then the
-- OSM enrichment model (when enabled), then the athlete-declared Strava
-- sub_type (2 mtb, 3 gravel, 4 trail -> mostly_unpaved, 1 road -> paved),
-- else unknown. sub_type 5 ("mixed surface") is athlete-declared and proved
-- unreliable on real data, so it is ignored rather than trusted as gravel.
, surfaced as (
  select
    *,
    case
      when surface is not null then surface
      when osm_unpaved_pct is not null and osm_tagged_pct >= {{ var('osm_min_tagged_pct', 50) }} then
        case
          when osm_unpaved_pct >= {{ var('osm_unpaved_pct_threshold', 70) }} then 'mostly_unpaved'
          when osm_unpaved_pct >= {{ var('osm_gravel_pct_threshold', 30) }} then 'mixed'
          else 'paved'
        end
      when cast(sub_type as int64) in (2, 3, 4) then 'mostly_unpaved'
      when cast(sub_type as int64) = 1 then 'paved'
      else 'unknown'
    end as surface_class,
    coalesce(
      source_unpaved_pct,
      case
        when osm_tagged_pct >= {{ var('osm_min_tagged_pct', 50) }} then osm_unpaved_pct
      end
    ) as unpaved_pct,
    case
      when surface is not null then 'source'
      when osm_unpaved_pct is not null and osm_tagged_pct >= {{ var('osm_min_tagged_pct', 50) }} then 'osm'
      when cast(sub_type as int64) in (1, 2, 3, 4) then 'strava'
      else null
    end as surface_source
  from osm_surfaced
)

, geographies as (
  select
    *,
    {{ route_geog_from_coords('coords_json') }} as route_geog
  from surfaced
)

select * from geographies
