# Technical Spec — RideWithGPS Routes Catalogue Extension

## 1. Overview

Extend the `/routes` tab so the catalogue includes routes saved in
[RideWithGPS](https://ridewithgps.com) in addition to Strava routes. The two
sources are merged into a single searchable catalogue with the same
location-aware smart search (text + geospatial) already built for Strava
routes, and each card is labelled with its source so the user always knows
where a route came from.

High-level flow:

```
RideWithGPS API v1 ──► get_ridewithgps_routes.py ──► strava.rwgps_routes (BQ raw)
                                                           │
Strava API ──► get_strava_routes.py ──► strava.new_routes ──┤
                                                           ▼
                                        dbt: routes_features (UNION ALL)
                                                           ▼
                                        Flask /routes (search + map cards)
```

### Prerequisite

This work builds directly on the routes pipeline and `/routes` tab delivered
in **PR #8** (`feat: activity map previews & routes tab with location search`).
That PR must merge first; all file paths below refer to the repo state after
PR #8.

## 2. Background — RideWithGPS API v1

### 2.1 Authentication

| Aspect | Detail |
|---|---|
| Auth model | Self-serve **API clients** (no OAuth review/approval needed for personal use) |
| Setup | Account → **Developers tab** → create API client → yields `api_key`; generate an `auth_token` on the client's edit page |
| Credentials sent as | Basic auth: `api_key` + `auth_token` (v1 also accepts `x-rwgps-api-key` / `x-rwgps-auth-token` headers) |
| Token lifetime | Does **not** rotate or expire — no refresh logic needed (unlike Strava) |
| Scope | Only routes owned by the authenticated account (routes shared by others are not visible) |

This is materially simpler than the Strava flow: one static secret pair, no
refresh/persist cycle, so we can reuse `strava_auth.get_secret` as-is and do
not need an equivalent of `get_valid_token`.

### 2.2 Relevant endpoints

| Endpoint | Purpose | Notes |
|---|---|---|
| `GET /api/v1/routes.json?page=N&per_page=M` | List the user's routes (paginated) | Metadata only (id, name, distance, elevation_gain, created/updated timestamps) — no geometry in the list response |
| `GET /api/v1/routes/{id}/polyline.json` | Per-route Google-encoded polyline | Same encoded-polyline format Strava uses → the existing `polyline` library and decoder JS work unchanged |
| `GET /api/v1/sync.json?since=` | Incremental library sync (optional, later optimisation) | Not used in v1 of this feature |

### 2.3 Constraints and caveats

- **Units**: distances and elevation are reported in **metres**. The report
  is metric-only by design, so the pipeline stores metres as-is and the app
  formats km/m from them (matching the existing Strava behaviour). Still
  worth a one-off sanity check against a known route on the first pull —
  see §8.
- **Rate limits**: undocumented. Mitigate with a ~1 req/s throttle, matching
  the Nominatim throttle already used for reverse geocoding.
- **Polyline resolution**: the `/polyline.json` geometry is the
  *display-simplified* polyline (same as Strava's `summary_polyline`). Perfectly
  fine for preview maps and `route_geog` search; not survey-grade geometry.
- **Per-route fetch cost**: because the list response lacks geometry and start
  coordinates, each route needs one `polyline.json` call. First backfill of
  N routes costs N+1 requests; steady state should only fetch routes not
  already present (or with a newer `updated_at`).

## 3. Design

### 3.1 Secrets

One new Secret Manager secret, same JSON-payload pattern as
`strava_credentials`:

```
rwgps_credentials = {"api_key": "...", "auth_token": "..."}
```

Read via the existing `strava_auth.get_secret` helper. The Cloud Run job
service account needs `roles/secretmanager.secretAccessor` on this secret
(same grant pattern as the existing Strava secrets).

### 3.2 Shared geocoding helper (small refactor)

`get_strava_routes.py` currently owns the Nominatim reverse-geocoding logic
(`reverse_geocode`, throttle, `_geo_cache`). Extract it into a new
`data_pipeline/geocoding.py` and import it from both route pipelines so the
throttle/cache behaviour lives in one place. Behaviour is unchanged for the
Strava pipeline (its existing tests keep passing with the import swapped).

### 3.3 New pipeline — `data_pipeline/get_ridewithgps_routes.py`

Mirrors `get_strava_routes.py`:

1. **Fetch credentials** from Secret Manager (`rwgps_credentials`).
2. **List routes** — paginate `GET /routes.json` (default `per_page=50`,
   `--num`/`-n` CLI arg to cap, consistent with the Strava script).
3. **Skip unchanged** — compare against rows already in the destination table
   on `(id, updated_at)`; only fetch geometry for new/changed routes.
4. **Fetch geometry** — `GET /routes/{id}/polyline.json` per route,
   ≥1.05 s between calls.
5. **Decode + geocode** — decode the polyline with the `polyline` library
   (already a dependency), take the first decoded point as
   `start_lat`/`start_lng`, reverse geocode via the shared helper
   (graceful `(NULL, NULL, NULL)` degradation on failure, as today).
6. **Transform** — pandas DataFrame normalising RWGPS fields onto the same
   17-column shape as `strava.new_routes` (see §3.4), `coords_json` as
   `[[lat, lng], ...]` rounded to 6 dp, `fetched_at = now(UTC)`.
7. **Load** — `pandas_gbq` to BigQuery, destination from env var.

Key field mapping (target column ← RWGPS):

| Target column | RWGPS source | Notes |
|---|---|---|
| `id` | `id` | RWGPS route id |
| `name`, `description` | `name`, `description` | |
| `type` | `activity_type` if present else NULL | Strava stores an int; RWGPS uses strings — see §3.4 |
| `distance`, `elevation_gain` | `distance`, `elevation_gain` | metres — verify on first pull (§8) |
| `polyline` | encoded string from `polyline.json` | |
| `coords_json` | decoded from polyline | |
| `start_lat`, `start_lng` | first decoded point | |
| `city`, `state`, `country` | reverse geocode of start point | |
| `created_at`, `updated_at` | `created_at`, `updated_at` | ISO 8601 → UTC timestamps |
| `private` | `private` if present else FALSE | |
| `fetched_at` | pipeline timestamp | |

`type` is typed STRING in the RWGPS landing table to avoid coercing RWGPS
activity-type strings into ints; the dbt layer normalises it (§3.5).

### 3.4 Landing table — `strava.rwgps_routes`

New raw table, same 17-column shape as `strava.new_routes` but:

- `id`: STRING (RWGPS ids are numeric today, but STRING keeps the door open
  and forces explicit source-qualified keys downstream)
- `type`: STRING
- `source`: literal STRING `'rwgps'` (also added to `strava.new_routes` as
  `'strava'` — one-line change in the Strava pipeline transform)

**No migration of existing tables is required**: `rwgps_routes` is a brand-new
table, and adding a constant `source` column to `strava.new_routes` is handled
in-pipeline (the column is simply written on every load; existing rows are
restamped by the dbt merge on their next refresh within the lookback window).

### 3.5 dbt — `routes_features` becomes multi-source

**`models/sources.yml`**: add a `rwgps_routes` source entry.

**`models/strava/routes_features.sql`** changes:

1. `raw_source` becomes a `UNION ALL` of the Strava and RWGPS raw tables,
   each already deduped with the existing `qualify row_number() ...` pattern
   (per source, on `fetched_at desc`).
2. New columns emitted by the model:
   - `source` (`'strava'` / `'rwgps'`)
   - `route_key` = `concat(source, ':', id)` (e.g. `strava:123456`,
     `rwgps:78901`) — collision-proof across platforms
   - `external_url` = `case source
     when 'strava' then concat('https://www.strava.com/routes/', id)
     when 'rwgps'  then concat('https://ridewithgps.com/routes/', id) end`
   - `type_label` — normalised display type (Strava int → name; RWGPS string
     → title-cased), so the app doesn't need per-source mapping logic
3. `unique_key` changes from `id` to `route_key` so the incremental `merge`
   never collides rows from different platforms.
4. `route_geog` (LINESTRING geography) construction is unchanged — both
   sources produce the same `coords_json` shape.
5. Incremental filter stays on `updated_at` with the existing
   `routes_lookback_days` var applied per source.

Because `routes_features` gains `source` / `route_key` / `external_url`
columns, its existing QA/prod table must be recreated on first run after
deploy. This is a schema **expansion** (new nullable columns + new unique key),
so a drop-and-rebuild of `routes_features` (or `CREATE OR REPLACE` from the
union of both raw tables) is the cleanest path — scripted in the migration
file alongside the QA copy steps, following the
`migrations/001_phase1_map_polyline.sql` QA-first pattern:

- `migrations/002_rwgps_routes.sql`:
  1. **STEP 1 (QA)** — copy prod `routes_features` into `strava_qa.routes_features`, then recreate the QA table with the new columns populated from `new_routes` (RWGPS side empty until the QA pipeline run lands rows in `strava_qa.rwgps_routes`).
  2. **STEP 2 (PROD)** — recreate prod `routes_features` with the new columns; run only after QA passes.

### 3.6 Flask app — `/routes`

- **Source badge** on each route card: small pill reading `Strava` or
  `RideWithGPS` (subtle colour difference, consistent with the dark/orange
  theme).
- **Per-source links**: card link uses the model's `external_url`, so
  clicking a RWGPS route opens `ridewithgps.com/routes/{id}` instead of the
  current hardcoded `strava.com/routes/{id}`.
- **Optional source filter**: an "All / Strava / RideWithGPS" dropdown next to
  the existing search controls, mapped to a `source` query param and a
  parameterised `source = @source` clause in the BigQuery query.
- The existing location smart search (text match OR
  `ST_DWITHIN(route_geog, ...)`), elevation/distance filters, pagination, and
  Leaflet map rendering work unchanged over the merged model — no per-source
  branching needed.
- Data query and template changes only; no new dependencies.

### 3.7 Job entrypoint

`entrypoint.sh` gains a fifth step after the Strava routes step:

1. Strava activities ingestion
2. `dbt run --select activities_features`
3. Strava routes ingestion
4. RideWithGPS routes ingestion *(new)*
5. `dbt run --select routes_features` *(moved after 4, since the model now unions both sources)*

The RWGPS step is wrapped so a missing `rwgps_credentials` secret logs a
clear warning and skips cleanly — i.e. the pipeline keeps working for
Strava-only users before the secret is provisioned.

### 3.8 QA / env-var pattern (reuse)

Same parameterisation already introduced for QA testing:

- Pipeline: `BQ_DESTINATION_TABLE=secret-compass-181513.strava_qa.rwgps_routes`
- App: `ROUTES_TABLE` continues to point at `routes_features`; for QA runs,
  dbt runs against the `strava_qa` dataset via the existing `qa` target in
  `profiles.yml`, and the app is pointed at
  `secret-compass-181513.strava_qa.routes_features`.

## 4. Cross-platform duplicate routes — design decision

Routes saved in both Strava and RWGPS will appear twice in the catalogue.

| Option | Description | Verdict |
|---|---|---|
| A. Badge only | Show both rows with source pills | Simple, no data loss; slight noise |
| B. Auto-dedupe | Fuzzy-match on name + rounded start point / distance and collapse | Risky: false merges, opaque behaviour, hard to un-do |
| C. Source filter | Badge + the §3.6 source dropdown so the user can view one platform at a time | Same cost as A, adds control |

**Decision: A + C (accepted)** — badges plus the source filter; no automatic
dedupe. The catalogue is personal, the row count is small, and explicit
filtering beats opaque fuzzy matching. An exact/near-duplicate highlighting
flag can be revisited later if duplication becomes annoying in practice.

## 5. Rollout

| Phase | Scope | Notes |
|---|---|---|
| 1 | Refactor: extract `geocoding.py`; add `source` column to Strava routes pipeline | No behaviour change |
| 2 | `get_ridewithgps_routes.py` + `strava.rwgps_routes` + tests; QA run via `BQ_DESTINATION_TABLE` | Verify units + field mapping on first pull (§8) |
| 3 | dbt multi-source `routes_features` (+ migration `002_rwgps_routes.sql`, QA-first) | `routes_features` rebuild |
| 4 | App: source badge, per-source links, source filter; entrypoint step 4 | |
| 5 | QA deploy → verify → prod deploy; later: `sync.json` incremental sync, skip-re-geocode optimisation | |

## 6. Testing

- **Pipeline unit tests** (`test_get_ridewithgps_routes.py`), mirroring the
  Strava routes tests: pagination, polyline decode (canonical Google example),
  start-point extraction, geocode success/failure/none, transform + timestamp
  coercion, skip-unchanged logic, main flow, and credential-missing → clean
  skip.
- **Existing tests unchanged**: Strava routes tests keep passing with the
  `geocoding.py` extraction (imports swapped); full suite run locally.
- **dbt**: `dbt run --target qa` against `strava_qa` after loading a few
  synthetic + real RWGPS rows; assert `route_key` uniqueness across sources
  and correct `external_url` per source.
- **App**: template render checks for the badge, source filter, and
  per-source links; manual QA deploy pointing at `strava_qa.routes_features`.
- **First real pull checks**: distance/elevation in metres (compare one route
  against the RWGPS web UI); polyline renders correctly on the map;
  reverse-geocoded location fields populated.

## 7. Risks & mitigations

| Risk | Mitigation |
|---|---|
| Undocumented RWGPS rate limits | ~1 req/s throttle; skip-unchanged logic keeps steady-state request count near zero |
| Distance/elevation unit mismatch | Metric-only report; metres stored as-is. One-off sanity check against a known route on first pull |
| Display-simplified polylines | Accepted for previews/search; documented (same limitation as Strava summary polylines) |
| `routes_features` rebuild invalidates existing table | QA-first migration (§3.5); rebuild is cheap (small row count) |
| RWGPS secret missing in QA/prod | Pipeline step skips with a warning instead of failing the job |
| Cross-platform duplicates | Badge + source filter; no auto-dedupe (§4) |

## 8. Out of scope

- Writing routes back to either platform (create/update/delete).
- RWGPS trips/activities ingestion (activities remain Strava-only).
- Webhook-driven sync (the `sync.json` polling optimisation covers it later).
- Fuzzy duplicate detection/merging.
- OAuth multi-user support (single personal account, Basic auth token).
