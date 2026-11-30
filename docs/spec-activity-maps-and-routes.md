# Technical Spec: Activity Map Previews & Routes Tab with Location Search

**Status:** Draft
**Scope:** `src/strava-report` (data pipeline, dbt models, Flask dashboard)
**Related components:** `data_pipeline/get_strava_activities.py`, `models/strava/activities_features.sql`, `report/app.py`

---

## 1. Overview

Two enhancements to the Strava report dashboard:

| # | Enhancement | Summary |
|---|-------------|---------|
| 1 | **Activity map preview** | Each activity renders as a single full-width line with an interactive map of its route on the left and data fields on the right (no collapsible rows). |
| 2 | **Routes tab with smart search** | A new "Routes" tab listing Strava saved routes, searchable by name/description **and by geographic location** (e.g. "show my routes near Box Hill"). |

Both features rely on the same underlying data source: the **Google-encoded polyline** that Strava returns for activities and routes.

---

## 2. Background & Constraints

### 2.1 Strava API facts

- Strava does **not** return rendered map images via the API. It returns a `map` object containing a `summary_polyline` (list endpoints, resource_state 2) and `polyline` (detail endpoint, resource_state 3). Both are [Google polyline encoding](https://developers.google.com/maps/documentation/utilities/polylinealgorithm) strings.
- The activity **list** endpoint (`GET /athlete/activities`, already used by the pipeline) includes `map.summary_polyline`. Extracting it requires **no extra API calls** for new activities.
- The **detail** endpoint (`GET /activities/{id}`) additionally includes the higher-resolution `map.polyline`. Backfilling history therefore costs one API call per activity (rate limit: 100 requests / 15 min, 1,000 / day — Strava default).
- Routes are available via `GET /athletes/{athlete_id}/routes` (paginated, `per_page`, default 30). Route objects include `name`, `description`, `distance`, `elevation_gain`, `type`, `map.summary_polyline`, `private`, `created_at`, `updated_at`. **Routes have no location/place-name field** — location must be derived.
- Private routes are only returned by tokens with the `read_all` scope.
- **Privacy zones:** Strava strips the start/end portions of any polyline that falls inside a configured privacy zone. Map previews may therefore have small gaps near home. Accepted limitation.

### 2.2 Rendering options considered (Feature 1)

| Option | Approach | Verdict |
|--------|----------|---------|
| **A. Client-side Leaflet (chosen)** | Decode polyline in JS, draw on Leaflet with free CartoDB dark / OSM raster tiles | No API key, no cost, matches dark theme, interactive, lazy-loadable |
| B. Google Static Maps image | `<img src=".../staticmap?size=600x300&path=enc:<polyline>">` | Requires Google Maps API key + billing; static only |
| C. Scraping Strava's own map | — | Violates Strava ToS; rejected |

### 2.3 Location search options considered (Feature 2)

| Option | Approach | Verdict |
|--------|----------|---------|
| **A. Hybrid: ingest-time reverse geocoding + query-time spatial search (chosen)** | Store decoded start point (and full route `GEOGRAPHY`) in BigQuery; reverse-geocode at ingest for instant text filtering; forward-geocode user queries at request time for spatial matching | Instant results for known locations; "passes through" matching for arbitrary queries; no new infra |
| B. Ingest-time reverse geocoding only | Filter on stored city/state/country | Cannot answer arbitrary place queries ("near Box Hill") |
| C. Query-time geocoding only | Geocode every search text | Slower UX, no instant filters, geocoder dependency on every keystroke/submit |

---

## 3. Feature 1 — Activity Map Preview (Activity List)

### 3.1 UX

The Activities table is replaced by an **activity list**: one activity per line, rendered as a horizontal card (dark theme, `bg-gray-800` card with border, consistent with existing panels):

```
┌──────────────────────────────────────────────────────────────────────────┐
│ ┌──────────────┐  Morning Ride — Sun 24 Nov        [View on Strava ↗]   │
│ │              │  Started 06:47 · Ride · Trek Emonda                    │
│ │     MAP      │  Distance 42.1 km   Moving 1:32:11   Elev 512 m        │
│ │  (route,     │  Avg Speed 27.5 km/h  Avg HR 142  Avg Watts 187        │
│ │  orange      │  Kudos 3 · 1 athlete                                   │
│ │  line)       │  "Felt strong on the climbs..."                        │
│ └──────────────┘                                                        │
└──────────────────────────────────────────────────────────────────────────┘
```

- **Left:** interactive Leaflet map (fixed ~200×140px, rounded corners) with the route drawn in Strava orange (`#fc4c02`), fit to the polyline bounds. Dark tile layer (`https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png`) to match the existing theme.
- **Right:** activity name (Strava link preserved), start time, type, bike, distance (with the existing orange progress bar), moving/elapsed time, elevation, avg speed, plus the extended stats already in `activities_features` but not shown today: average heart rate, average watts, kudos, athlete count, and description.
- Activities with no polyline render the same card with a placeholder block ("No GPS data") on the left instead of a map.
- Map initialization is **viewport-based** (IntersectionObserver): each card's Leaflet map initializes only when scrolled into view, so a page stays fast. Page size drops from 50 to 20 to bound tile requests.
- No collapsible behavior: all data fields are permanently visible, one activity per line.

### 3.2 Pipeline changes (`data_pipeline/get_strava_activities.py`)

- Add `map_polyline` to `MY_COLS` and `TABLE_SCHEMA` (`STRING`).
- In `transform_activities`, handle the nested `map` object explicitly:

```python
if col == 'map_polyline':
    val = (activity.get('map') or {}).get('summary_polyline') or None
```

- New activities pick up the polyline automatically on the next pipeline run. **No extra Strava API calls.**

### 3.3 Backfill for historical activities

- New script or extension: iterate over existing activity IDs and call the pipeline's existing `--activity-id` mode (`fetch_activities` detail endpoint) to backfill `map_polyline`, with explicit sleeps to respect the 100 req / 15 min limit.
- The detail endpoint returns the higher-resolution `map.polyline`; store whichever is available (prefer `polyline`, fall back to `summary_polyline`).
- Backfill is a one-time, rate-limit-bound job (~2h for a few hundred activities). Optional — the dashboard degrades gracefully (no map) for activities without a polyline.

### 3.4 dbt changes (`models/strava/activities_features.sql`)

- Pass `map_polyline` through `raw_source` → `source_data` → final select (it flows via `activities.*` once present in the source table).
- No dedup logic changes; the existing `qualify row_number() ... = 1` handles re-fetched activities.
- Note: the incremental `insert_overwrite` with 30-day lookback means backfilled rows older than the lookback window must be backfilled directly into `activities_features` (or the lookback var temporarily raised for the backfill run).

### 3.5 Report changes (`report/app.py`)

- Add `map_polyline`, `average_heartrate`, `average_watts`, `kudos_count`, `athlete_count`, `description` to the data query's SELECT list.
- Replace the `<table>` with a vertically stacked list of horizontal activity cards (CSS grid: fixed-width map cell + fluid data cell). No row toggles or hidden detail rows.
- Add Leaflet CSS/JS via CDN (`unpkg.com/leaflet@1.9.4`) and a ~30-line Google polyline decoder (no dependency needed for decoding; `polyline` npm libs are unnecessary).
- Initialize each card's map via IntersectionObserver; store the decoded polyline on the card element as a data attribute.
- Preserve existing behavior: table search (`filterTable`) filters activity cards on name (cards carry a `ride-name` class as today); pagination links and filters keep working. Reduce `page_size` from 50 to 20 in the index handler.
- Keep a compact header row above the list (date / name / distance / speed column labels) so the card fields stay scannable, or drop it if visual testing shows the cards are self-explanatory — decide at implementation time.

---

## 4. Feature 2 — Routes Tab with Smart Location Search

### 4.1 UX

- New **"Routes"** tab in the header alongside the existing dashboard (simple tab links: `Dashboard` / `Routes` — no SPA framework needed).
- Routes page layout:
  - **Search bar** accepting free text: route name, description keywords, **or a place name** ("Richmond Park", "Box Hill"). A radius selector (5 / 10 / 25 / 50 km) applies to location matches.
  - **Filters:** activity type (ride/run), min distance, max elevation gain.
  - **Route list:** cards or table rows with a **mini map thumbnail** (inline SVG polyline snapshot, reusing the Feature 1 decoding logic), plus name, distance, elevation gain, city/country, created date, and Strava link.
  - Route cards that matched **spatially** display a "≈ X km from <place>" badge.
- Default sort: most recently updated. Spatial results sort by distance from the searched place.

### 4.2 New pipeline: `data_pipeline/get_strava_routes.py`

Reuses the existing token/secret-manager helpers (extract `get_secret` / `save_secret_version` / `get_valid_token` into a shared `strava_auth.py` module to avoid duplication).

Steps:

1. **Fetch:** paginate `GET /athletes/{athlete_id}/routes` (athlete ID from `GET /athlete`, or a config constant) until an empty page. `per_page=100` where permitted, otherwise 30.
2. **Decode:** decode each route's `summary_polyline` with the Python `polyline` library (`requirements.txt` addition) to obtain ordered lat/lng points.
3. **Enrich (location):**
   - Start point = first decoded point (or `start_latlng` if present).
   - Reverse-geocode the start point via **Nominatim** (`https://nominatim.openstreetmap.org/reverse`, free, max 1 req/s — acceptable for one-time backfill and incremental new routes). Extract `city` / `town` / `village`, `state`, `country`, and store a combined `location_name`. Failures degrade to `NULL`.
4. **Load:** append to BigQuery table `strava.new_routes` (mirrors the `new_activities` pattern: raw landing table, `if_exists='append'`, dedup handled downstream in dbt).

### 4.3 BigQuery schema — `strava.new_routes`

| Column | Type | Source |
|--------|------|--------|
| `id` | INTEGER | route id |
| `name` | STRING | route name |
| `description` | STRING | route description |
| `type` | INTEGER | 1 = ride, 2 = run |
| `distance` | FLOAT | meters |
| `elevation_gain` | FLOAT | meters |
| `polyline` | STRING | `map.summary_polyline` |
| `start_lat` / `start_lng` | FLOAT | first decoded point |
| `route_geog` | GEOGRAPHY | `ST_MAKELINE` of decoded points (built in dbt, not in the raw load) |
| `city`, `state`, `country` | STRING | Nominatim reverse geocode |
| `created_at`, `updated_at` | TIMESTAMP | route timestamps |
| `private` | BOOLEAN | route visibility |
| `fetched_at` | TIMESTAMP | pipeline run time |

Raw landing table carries everything except `route_geog` (kept as the raw `polyline` string + a `coords_json` STRING column of decoded points; dbt builds the geography).

### 4.4 dbt model: `models/strava/routes_features.sql`

- `materialized='incremental'`, `unique_key='id'`, same partitioning/dedup pattern as `activities_features`.
- Key transformations:
  - Dedup on `id` (re-fetched routes) via `qualify row_number()`.
  - `distance_km = round(distance/1000, 1)`.
  - `route_geog = ST_GEOGFROMTEXT(ST_MAKELINE(...))` built from `coords_json` (or `ST_GEOGFROMTEXT` of a WKT LINESTRING assembled in dbt from the decoded points).
- Update `models/sources.yml` with the `new_routes` source table.

### 4.5 Location search — SQL design

Search flow in the Flask app for a text query `q` with radius `r`:

1. **Route Nominatim** (`https://nominatim.openstreetmap.org/search?q=<q>&format=json&limit=1`) → best-match `(lat, lng)` + display name. Cached in-memory (small dict or `functools.lru_cache`) to avoid repeat geocoding.
2. **Spatial query** against `routes_features`:

```sql
SELECT id, name, description, distance_km, elevation_gain, city, country, polyline,
       ST_DISTANCE(route_geog, ST_GEOGPOINT(@lat, @lng)) AS distance_m
FROM routes_features
WHERE ST_DWITHIN(route_geog, ST_GEOGPOINT(@lat, @lng), @radius_m)
   OR REGEXP_CONTAINS(LOWER(name), @pattern)
   OR REGEXP_CONTAINS(LOWER(COALESCE(description,'')), @pattern)
   OR LOWER(COALESCE(city,'')) LIKE @place_like
ORDER BY distance_m NULLS LAST
```

- The `OR REGEXP_CONTAINS(name/description)` clauses ensure **name/description matches are returned alongside spatial matches**, ranked below them (`ORDER BY` puts spatial hits first when a geocode succeeded).
- If Nominatim fails or returns nothing, fall back to pure text matching only.
- BigQuery geography functions require the dataset region to support them (all standard multi-regions do; the existing dataset location already runs `ST_*`-capable SQL — verify during implementation).

### 4.6 Report changes (`report/app.py`)

- Add `@app.route("/routes")` rendering a `ROUTES_TEMPLATE` (same Tailwind styling conventions).
- Header links become tabs: Dashboard (`/`) and Routes (`/routes`), with an active-tab indicator.
- Reuse the polyline decoder and Leaflet map component from Feature 1 (extract into a shared `{% block %}`/macro or an inline JS constant used by both templates).
- Route thumbnails: to keep the page light, render thumbnails as small SVG polylines server-side (decode → normalize points → inline `<svg><polyline>`). **Decision: inline SVG thumbnails** (zero tiles, zero JS cost, works at any zoom level of the page).

---

## 5. Rollout Plan

| Phase | Work | Dependency |
|-------|------|------------|
| 1 | Pipeline: add `map_polyline` to activity load; dbt passthrough; Flask activity cards (map left, data right) + Leaflet. **DB migration:** `migrations/001_phase1_map_polyline.sql` (QA copy + ALTER TABLE steps, see `migrations/README.md`) | None |
| 2 | Backfill historical activity polylines (rate-limit-bound, optional/parallel) | Phase 1 |
| 3 | Routes pipeline (`get_strava_routes.py`), BigQuery table, dbt `routes_features`. No DB migration: tables are created on first run/load | Shared auth module refactor |
| 4 | Routes tab UI + smart location search | Phase 3 |
| 5 | Routes backfill (one-time, Nominatim at 1 req/s) | Phase 3 |

Phases 1–2 and 3–5 are independently shippable.

## 6. Testing

- **Pipeline:** unit tests for polyline extraction from nested `map` object (mirroring `test_get_strava_activities.py` patterns); test decoding + WKT assembly for routes.
- **dbt:** schema tests on `routes_features` (not-null `id`, accepted `type` values); row-count sanity vs. `new_routes`.
- **Report:** smoke tests with a stubbed BigQuery client — activity card markup renders (map cell + data cell, one activity per line), `/routes` returns 200, spatial query parameters bound correctly (no string interpolation of user input into SQL — all location params must use `ScalarQueryParameter`).
- **Manual:** verify privacy-zone gap behavior on one affected activity; verify Nominatim rate limiting handled (sleep/backoff) during backfill.

## 7. Risks & Mitigations

| Risk | Mitigation |
|------|-----------|
| Strava API rate limits during backfill | Explicit sleeps; detail endpoint only used for backfill, never on the request path |
| Nominatim availability / rate limits | 1 req/s throttle, caching, graceful `NULL` degradation; Nominatim usage policy compliance (no bulk geocoding without throttle) |
| BQ dataset region lacking `ST_*` | Verify region early in Phase 3; geography ops are standard in all current regions |
| Page weight with many maps | Viewport-based (IntersectionObserver) Leaflet init, page size reduced to 20, SVG thumbnails on the Routes tab |
| `insert_overwrite` lookback window hides backfilled old rows | Backfill directly into `activities_features` or temporarily raise `lookback_days` var |
| Privacy zones truncate polylines | Accepted; display note in the activity card when polyline endpoint gaps are detected |

## 8. Out of Scope

- Elevation profiles / leaflet-elevation charts (future).
- Multi-user support (the app is single-athlete by design).
- Replacing the Flask templating with an SPA framework.
- Storing activity photos (`photo_count > 0`) — separate feature.
