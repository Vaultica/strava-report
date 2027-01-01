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
| 3 | **RWGPS native `track_points[].e`** | Route detail (`GET /routes/{id}.json`, already fetched) carries per-point elevation — **confirmed by the §10 spike**; sample at ingest | zero new calls |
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
- `get_ridewithgps_routes.py`: sample `track_points[].e` from the route
  detail already fetched (priority 3, confirmed by §10 — no new API calls);
  when the array is absent or all-null (routes imported without elevation),
  fall through to backfill (priority 4).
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

1. ~~Verify RWGPS elevation availability in the API docs (1 spike task).~~
   **Done** — native `track_points[].e` confirmed (§10).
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

- RWGPS: confirm native elevation endpoint/field — **resolved**: native
  `track_points[].e` confirmed on our routes (§10 Result).
- Should `elevations_json` store full-resolution or the ~150-sample grid?
  (Recommend the grid — smaller, matches the chart, keeps tooltip math
  identical.)
- Komoot recorded vs planned tours: recorded tours also carry `alt`? (Only
  planned tours are synced today; if recorded sync is added later, the same
  path applies.)

---

## 10. Appendix: RWGPS elevation spike runbook

**Purpose:** resolve the §9 open question — confirm that the RWGPS route
detail endpoint (`GET /api/v1/routes/{id}.json`, already called by
`fetch_route_detail()` in `get_ridewithgps_routes.py`) carries per-point
elevation on *our* routes, and decide between priority 3 (native) and
priority 4 (Open-Meteo backfill) for the RWGPS source.

**Prior evidence (docs/community, not yet verified on our account):** the
detail response is reported to include a `track_points` array with per-point
elevation:

```
track_points[]: { x: lng, y: lat, e: elevation (m), d: cumulative distance (m), S, R }
```

Independent integrations (gpx-rider, ride-optimizer) parse `track_points.e`
from this exact endpoint, one reporting "8786 points in the sample, no
missing elevations". The spike is therefore confirmatory, not exploratory.

### Prerequisites (all already in place — zero new setup)

1. **Credentials:** the existing `rwgps_credentials` Secret Manager secret
   (`api_key` + `auth_token`) — the same secret the pipeline uses. No new
   secrets, no new auth.
2. **Test route IDs:** 2–3 routes from the QA landing table, ideally one
   flat and one hilly so values can be sanity-checked against
   `elevation_gain`:

   ```bash
   bq query --use_legacy_sql=false \
     'SELECT id, name, distance, elevation_gain
      FROM `secret-compass-181513.strava_qa.rwgps_routes`
      ORDER BY elevation_gain DESC LIMIT 5'
   ```

3. **The probe:** a ~30-line throwaway script. Per the repo's standing
   pattern it lives in `/tmp` and is **never committed** (it references a
   local credentials file). Use the file-based credential pattern (avoids
   the zsh special-character mangling seen with inline env vars), and write
   the script to a file rather than piping a heredoc into `python3 -`
   (stdin gotcha: heredoc-piped scripts cannot read further stdin).

### Probe (copy-paste)

```bash
# 1. Pull credentials to a temp file
gcloud secrets versions access latest --secret=rwgps_credentials \
  --project=secret-compass-181513 > /tmp/rwgps_creds.json

# 2. Write the probe to /tmp
cat > /tmp/spike_rwgps_elevation.py <<'PY'
import json, sys, requests

creds = json.load(open(sys.argv[1]))
auth = (creds['api_key'], creds['auth_token'])

for rid in sys.argv[2:]:
    r = requests.get(f'https://ridewithgps.com/api/v1/routes/{rid}.json',
                     auth=auth, timeout=30)
    r.raise_for_status()
    route = r.json().get('route') or r.json()
    tps = route.get('track_points') or []
    e_vals = [tp['e'] for tp in tps if tp.get('e') is not None]
    elev_keys = [k for k in route if 'elev' in k.lower()]
    print(f"\nroute {rid}: {route.get('name')!r}")
    print(f"  elevation-ish keys at top level: {elev_keys}")
    print(f"  track_points: {len(tps)}, with non-null e: {len(e_vals)}")
    if e_vals:
        print(f"  elev min/max: {min(e_vals):.0f}/{max(e_vals):.0f} m  "
              f"(route elevation_gain field: {route.get('elevation_gain')})")
PY

# 3. Run against the picked route IDs
python3 /tmp/spike_rwgps_elevation.py /tmp/rwgps_creds.json <id1> <id2> <id3>

# 4. Clean up the credentials file immediately
rm /tmp/rwgps_creds.json
```

### Interpreting the result

| Probe output | Verdict | Consequence for the build |
|---|---|---|
| `track_points: N, with non-null e: N` on all sampled routes | **Priority 3 confirmed** | RWGPS routes get native elevation at ingest; Open-Meteo shrinks to an edge-case-only path; `get_ridewithgps_routes.py` gains one small sampling function |
| `e` present on some routes, null on others | **Partial** | Same build, but the backfill script only targets the null rows |
| `track_points` absent or all-null `e` | **Spike fails** | All RWGPS routes go through the paced Open-Meteo backfill (~344 routes × ~2 calls ≈ 700 calls ≈ 6–7 min at 1.1 s pacing — the design already absorbs this) |

**Extra check while reading the output:** whether `e` looks like true native
altitude vs DEM-filled values — min/max against the route's stated
`elevation_gain` is the quick tell (e.g. a flat route reporting
min 0 m / max 0 m would be suspicious).

**After the spike:** fold the verdict into this spec (resolve the §9 RWGPS
question, and drop priority 4 to edge-case-only or bulk depending on the
outcome) before starting the combined POI + elevation build (§8).

### Result (2026-12-14) — Verdict: **Partial, priority 3 confirmed**

Probed 7 routes from `strava_qa.rwgps_routes` (mix of hilly/flat):

- Native per-point elevation is **present and plausible on every route that
  has elevation data** (min/max consistent with terrain and stated
  `elevation_gain`; not DEM-flat).
- The only all-null cases were 3 "West Coast & Dordogne" routes — the same
  routes whose `elevation_gain` is 0 in the landing table, i.e. **routes
  imported without elevation**, not an API limitation. All-null `e`
  correlates 1:1 with `elevation_gain = 0`.
- Consequence: Open-Meteo backfill (priority 4) drops from ~700 calls to
  **edge-case-only** — today just those ~3 routes (~6 calls).

**Build note (refinement of the spike's suggested pre-check):** since the
route detail is already in hand at ingest, prefer checking the actual
sampled `e` values (native if any non-null, else backfill) rather than
routing on `elevation_gain = 0` — a genuinely flat route with true 0 gain
should still keep its (correct) native samples, and the heuristic is
unnecessary when the data is already fetched.
