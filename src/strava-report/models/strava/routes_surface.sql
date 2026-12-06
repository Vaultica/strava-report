{{ config(materialized='table',
          enabled=var('enable_osm_surface', false))
}}

-- OSM-based surface enrichment for routes.
--
-- Matches each route's geometry against OpenStreetMap highway ways that carry
-- a `surface` tag and computes the share of matched length that is unpaved
-- (non-tarmac). The result is joined by `routes_features` to build the unified
-- `surface_class` / `unpaved_pct` measures when no source-provided value exists.
--
-- REGION NOTE: `bigquery-public-data.geo_openstreetmap` lives in the US
-- multi-region while the project datasets are in europe-west2, so this model
-- is disabled by default and cannot run until the OSM data has been replicated
-- into europe-west2 (BigQuery cross-region dataset replication) or the project
-- datasets have moved to the US multi-region. Enable with:
--
--   dbt run --full-refresh --select routes_surface routes_features \
--     --vars '{enable_osm_surface: true}'
--
-- Also note the public OSM snapshot is frozen (last updated November 2021);
-- prefer source-provided surface data, which routes_features does.
--
-- Overlap between a route and a way is measured as the length of the way
-- inside a small buffer around the route line, so ways that merely cross the
-- route contribute only their crossing length.

{% set match_tolerance_m = var('osm_match_tolerance_m', 20) %}
{% set min_tagged_pct = var('osm_min_tagged_pct', 50) %}

with strava_raw as (
  select
    concat('strava:', cast(id as string)) as route_key,
    coords_json
  from {{ source('strava', 'new_routes') }}

  qualify row_number() over (partition by cast(id as string) order by fetched_at desc) = 1
)

, rwgps_raw as (
  select
    concat('rwgps:', id) as route_key,
    coords_json
  from {{ source('strava', 'rwgps_routes') }}

  qualify row_number() over (partition by id order by fetched_at desc) = 1
)

, routes as (
  select * from strava_raw
  union all
  select * from rwgps_raw
)

, geocoded as (
  select
    route_key,
    {{ route_geog_from_coords('coords_json') }} as route_geog
  from routes
)

, osm_highways as (
  select
    geometry,
    lower((select value from unnest(all_tags) where key = 'surface')) as surface
  from {{ source('osm', 'planet_features_lines') }}
  where 'highway' in (select key from unnest(all_tags))
)

, overlaps as (
  select
    r.route_key,
    case
      when h.surface is null then cast(null as string)
      when h.surface in (
        'paved', 'asphalt', 'chipseal', 'concrete', 'concrete:lanes',
        'concrete:plates', 'paving_stones', 'sett', 'cobblestone',
        'unhewn_cobblestone', 'metal', 'wood', 'unknown'
      ) then 'paved'
      else 'unpaved'
    end as surface_kind,
    st_length(
      st_intersection(h.geometry, st_buffer(r.route_geog, {{ match_tolerance_m }}))
    ) as overlap_m
  from geocoded as r
  join osm_highways as h
    on st_dwithin(h.geometry, r.route_geog, {{ match_tolerance_m }})
)

, totals as (
  select
    route_key,
    sum(overlap_m) as matched_m,
    sum(if(surface_kind is not null, overlap_m, 0)) as tagged_m,
    sum(if(surface_kind = 'unpaved', overlap_m, 0)) as unpaved_m
  from overlaps
  group by route_key
)

select
  route_key,
  round(100 * unpaved_m / nullif(tagged_m, 0), 1) as unpaved_pct,
  round(100 * tagged_m / nullif(matched_m, 0), 1) as tagged_pct,
  round(matched_m / 1000, 2) as matched_km,
  current_timestamp() as computed_at
from totals
where tagged_m / matched_m >= {{ min_tagged_pct }} / 100
