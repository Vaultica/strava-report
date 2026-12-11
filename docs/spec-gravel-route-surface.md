# Technical Spec: Gravel Route Search (Surface Metadata & Filtering)

**Status:** Implemented
**Scope:** `src/strava-report` (data pipeline, dbt models, Flask dashboard)
**Related components:** `data_pipeline/surface_enrichment.py`, `data_pipeline/get_strava_routes.py`, `data_pipeline/get_ridewithgps_routes.py`, `models/strava/routes_features.sql`, `models/strava/routes_surface.sql`, `report/app.py`
**DB migration:** `migrations/004_route_surface.sql`

---

## 1. Overview

The Routes tab gains a **surface filter** so routes can be searched by how
much of them is unpaved (non-tarmac) — e.g. "gravel", meaning a significant
percentage of the route is off-road/unpaved.

Two enrichment paths feed one unified measure:

| Path | Where | Data | Status |
|------|-------|------|--------|
| Source fields at ingest | Pipelines | RWGPS native `surface` / `unpaved_pct`; Strava `sub_type` + Overpass-derived `surface` / `unpaved_pct` | Active |
| OSM via BigQuery | dbt `routes_surface` model | `bigquery-public-data.geo_openstreetmap` highway surface tags | **Disabled by default** (region constraint, see §5) |

## 2. Data sources

- **RideWithGPS** exposes, per route ([API reference](https://ridewithgps.com/api/v1/doc/reference/routes_and_trips)):
  - `surface`: one of `paved`, `mostly_paved`, `mixed_surfaces`, `mostly_unpaved`, `unknown`
  - `unpaved_pct`: integer percentage of unpaved points
  The pipeline normalises these onto the unified vocabulary at ingest.
- **Strava** route objects carry `sub_type` (1 = Road, 2 = MTB, 3 = Gravel,
  4 = Trail, 5 = Mixed). This is the athlete-declared route style, not a
  measurement. Strava's own OSM-derived surface breakdown is **not** exposed
  via the API, so the pipeline estimates it from OpenStreetMap directly:
  `surface_enrichment.py` samples the decoded polyline (≤200 points), fetches
  highway ways with a `surface` tag for the route bbox, and attributes each
  sample point to the nearest way within 25 m. Routes with sparse OSM coverage
  (<40% of points attributed) degrade to `NULL` values. The way source is a
  BigQuery extract of the public `geo_openstreetmap` snapshot
  (`strava_osm.osm_surface_lines`, built once by `extract_osm_surface.py`, frozen
  at the 2022-11 snapshot); Overpass mirrors are the fallback when the extract
  is missing or errors.

## 3. Unified measure (dbt `routes_features`)

All routes get three columns, derived in priority order:

1. **Source-provided** (`surface_source = 'source'`): RWGPS native data, or
   Overpass-derived values landed by the Strava pipeline.
2. **OSM enrichment** (`surface_source = 'osm'`): from the `routes_surface`
   model — share of matched OSM length that is unpaved, only trusted when
   ≥50% of the matched length carries a surface tag (`osm_tagged_pct`).
3. **Strava `sub_type`** (`surface_source = 'strava'`): 2/3/4 →
   `mostly_unpaved`, 1 → `paved`. sub_type 5 ("mixed surface") is ignored:
   it is athlete-declared and QA on the real route library showed it flags
   predominantly tarmac routes as mixed.

- `surface_class`: `paved` | `mostly_paved` | `mixed` | `mostly_unpaved` | `unknown`
- `unpaved_pct`: FLOAT 0–100, where a measured/declared value exists
- `surface_source`: provenance of the value

## 4. Dashboard

The `/routes` filter form gains a **Surface** dropdown:

| Option | Semantics |
|--------|-----------|
| Any surface | no filter |
| Gravel (30%+ unpaved) | `unpaved_pct >= 30` OR `surface_class IN ('mixed','mostly_unpaved')` |
| Mostly unpaved (70%+) | `unpaved_pct >= 70` OR `surface_class = 'mostly_unpaved'` |
| Paved | `surface_class IN ('paved','mostly_paved')` |

Route cards show a surface badge (amber when gravel-ish) and, when a
percentage is available, an "Unpaved" stat.

## 5. OSM enrichment model — region constraint

`models/strava/routes_surface.sql` joins route geographies against
`bigquery-public-data.geo_openstreetmap.planet_features_lines`. That public
dataset lives in the **US multi-region**, while the project datasets are in
**europe-west2** — BigQuery cannot join across regions, so the model is
gated behind `--vars '{enable_osm_surface: true}'` and disabled by default.
Enable it after the OSM data is replicated into europe-west2 (BigQuery
cross-region dataset replication) or the project datasets move to US:

```bash
dbt run --full-refresh --select routes_surface routes_features \
  --vars '{enable_osm_surface: true}'
```

Caveat: the public OSM snapshot is frozen (last updated November 2021) and
the full-planet scan is billable per run — prefer source-provided values,
which `routes_features` already prioritises.

## 6. Rollout

1. Run `migrations/004_route_surface.sql` (QA, then prod after QA passes).
2. Deploy the updated pipeline image; re-run the route pipelines (a
   `--replace` full pass re-enriches existing routes with surface data).
3. `dbt run --full-refresh --select routes_features`.

## 7. Testing

- `data_pipeline/test_surface_enrichment.py`: classification thresholds,
  haversine, downsampling, Overpass query shape, nearest-way matching,
  enrichment degradation paths.
- Pipeline tests assert `sub_type` / `surface` / `unpaved_pct` passthrough for
  both platforms.
- Manual: run the pipelines against `strava_qa`, verify badges and the gravel
  filter on the QA app (`ROUTES_TABLE='secret-compass-181513.strava_qa.routes_features'`).
