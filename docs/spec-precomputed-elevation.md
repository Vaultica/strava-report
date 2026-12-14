# Technical Spec: Precomputed Route Elevation (no runtime elevation fetch)

**Status:** Proposed — not yet built
**Scope:** `src/strava-report` (all three route pipelines, dbt models, Flask dashboard)
**Related components:** `data_pipeline/get_komoot_routes.py`, `get_strava_routes.py`, `get_ridewithgps_routes.py`, `models/strava/routes_features.sql`, `report/app.py` (elevation profile, PR #23/#25 rendering)
**Recommended build:** together with the POI feature (`spec-route-pois.md`) — shared backfill/release mechanics, one QA cycle (see §8)

---

## 1. Problem

The map modal's elevation profile currently fetches ~150 samples from
**Open-Meteo at runtime** (client-side, ≤2 requests per modal open). This has
three problems:

1. **Rate limits** (free tier, per IP, verified from open-meteo.com/en/terms):
   600 calls/min, 5,000/hour, **10,000/day**, ~300,000/month. No uptime
   guarantee; non-commercial only; IPs can be blocked without notice. Fine for
   one user browsing; breaks under testing bursts (already happened once) and
   is a **blocker for multi-tenant** (Phase 1) where many users share the
   egress IP.
2. **Latency**: profile appears after 1–2 network round trips with a spinner.
3. **Data quality**: DEM interpolation (~90 m grid) is noisier than the
   native altitude data our sources already provide.

## 2. Design: land elevation at ingest, render from payload

Elevation samples become stored data with a per-source priority:

| Priority | Source | How | Cost |
|---|---|---|---|
| 1 | **Komoot native `alt`** | Already in every tour coordinate response and currently **discarded** when encoding the polyline. Persist at ingest | **Zero calls** |
| 2 | **Strava altitude stream** | `GET /routes/{id}/streams` returns an official altitude stream; fetch alongside the polyline in `get_strava_routes.py` | ~1 call/route, ingest only, existing auth |
| 3 | **RWGPS native** (to verify) | Check route detail for an elevation payload (`elevation_serialized` or similar) | ingest only |
| 4 | **Open-Meteo backfill** | Same sampling as today (≤150–200 pts, ≤2 requests), but **at ingest** with 1.1 s pacing and the pipeline's existing retry/budget patterns | one-time per route, ~40/hr worst case |
| 5 | Runtime Open-Meteo | **Fallback only** for rows with no stored elevation (keeps today's behaviour as degradation) | unchanged |

## 3. Data model

- Landing tables gain `elevations_json STRING` (`new_routes`, `rwgps_routes`,
  `komoot_routes`): a JSON array of ~150–200 integer/float metres sampled
  evenly along the route (same sampling contract the modal uses today:
  ~150 points, 100-per-request batches if fetched).
- `routes_features` passes it through; non-elevation sources cast NULL.
- **Schema-change note:** new columns on the incremental `merge` model require
  a one-time `dbt run --full-refresh --select routes_features` (the
  `on_schema_change='append_new_columns'` config proved ineffective under
  dbt-bigquery 1.5.0 — see the #23 release lesson).
- Landing ALTER migration (single file shared with the POI migration if built
  together): `ALTER TABLE ... ADD COLUMN IF NOT EXISTS elevations_json STRING`
  for the three landing tables, QA step + prod step.
- Size: ~1–2 KB/route → trivial for a few hundred routes.

## 4. Pipeline changes

- `get_komoot_routes.py`: keep `alt` per coordinate through sampling; write
  `elevations_json` from Komoot data (priority 1). No new API calls.
- `get_strava_routes.py`: fetch the altitude stream when the route is fetched
  anyway; sample to the standard grid; write `elevations_json` (priority 2).
- `get_ridewithgps_routes.py`: verify native availability; otherwise fall
  through to backfill (priority 3/4).
- Backfill (one-time, existing rows): paced script — for each row with NULL
  `elevations_json`, decode `coords_json`, sample, call Open-Meteo (~2 calls),
  update the row. ~564 routes ≈ 10–15 min at 1.1 s pacing. Can reuse the
  incremental pattern already in the pipelines.
- Unknown/missing altitude in Komoot coords (rare) → fall through to backfill
  for that route.

## 5. App changes

- `routes()` SELECT adds `elevations_json`; rows carry it (small payload
  increase, ~1–2 KB per route).
- `loadElevationProfile()` first checks the payload: if `elevations_json`
  exists, render immediately (no spinner, no fetch). Only when absent does it
  do today's Open-Meteo fetch (fallback path, incl. the `no-store`/`Retry-After`
  hardening from PR #25).
- Grade/tooltip/gridlines/surface-stroke rendering in PR #25 are unaffected —
  only the data source swaps underneath.
- Bonus: for Komoot routes, stored native altitude + stored surfaces means the
  whole modal is served from our own data.

## 6. Cost & reliability summary

| Aspect | Today (runtime fetch) | Proposed (precomputed) |
|---|---|---|
| Rate-limit exposure | Every modal open, per user IP | Backfill only, paced; ~0 in steady state |
| Multi-tenant ready | No | Yes |
| Profile latency | 1–2 round trips + spinner | Instant |
| Data quality | DEM interpolation | Native where available |
| External dependency | Open-Meteo, every view | Open-Meteo, once per backfillled route |

## 7. Rollout plan

1. Verify RWGPS elevation availability in the API docs (1 spike task).
2. Migration: ALTER landing tables (QA step, prod step).
3. Pipeline changes + tests (sample-grid contract, Komoot `alt` persistence,
   Strava stream sampling, backfill pacing).
4. Backfill QA rows → `dbt run --full-refresh --select routes_features --target qa`
   → app QA (profile instant, values sane vs today's DEM values).
5. Prod backfill (paced) → prod full-refresh → deploy.
6. Keep the runtime fallback code indefinitely (covers future routes that
   somehow land without elevation).

## 8. Build together with POIs?

Yes — recommended. Shared: one migration file (landing ALTERs + `pois` table),
one paced backfill-style batch run, one dbt full-refresh, one app deploy, one
QA cycle. Sequencing: merge PR #25 (profile visuals) first; the combined PR
then swaps the profile's data source and adds the POI overlay on top.

## 9. Open questions

- RWGPS: confirm native elevation endpoint/field (spike).
- Should `elevations_json` store full-resolution or the ~150-sample grid?
  (Recommend the grid — smaller, matches the chart, keeps tooltip math
  identical.)
- Komoot recorded vs planned tours: recorded tours also carry `alt`? (Only
  planned tours are synced today; if recorded sync is added later, the same
  path applies.)
