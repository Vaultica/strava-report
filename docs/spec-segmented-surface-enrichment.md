# Technical Spec: Segmented Surface Enrichment (per-cell matching for long routes)

**Status:** Proposed
**Scope:** `src/strava-report/data_pipeline/surface_enrichment.py`
**Related components:** `data_pipeline/get_strava_routes.py`, `data_pipeline/get_ridewithgps_routes.py`, `strava_osm.osm_surface_lines` (BigQuery extract)
**Motivating evidence:** 57 of 138 Strava routes have `surface IS NULL` (2026-12-20). Almost all are 100–630 km road/gravel rides (Paris-Brest, University Challenge 600, Kent/Surrey audaxes) plus rural-France routes; none are hikes.

---

## 1. Problem

`enrich_route_surface()` currently:

1. Downsamples the route polyline to ≤200 sample points (`MAX_SAMPLE_POINTS`).
2. Computes the route's **full bounding box** and loads OSM surface ways for
   **every 1° cell the bbox touches** (`_fetch_ways` → `_cache_cell_ways`).
3. Matches all sample points against that one giant way set.

This fails for long routes in two ways:

- **Bounding-box scale.** A 600 km diagonal route (e.g. Paris–Brest) touches
  ~10–30 cells. The combined way set is hundreds of MB to GBs in Python; the
  BigQuery lookup and the Overpass fallback both strain or fail, and the
  enrichment degrades to `(None, None)`.
- **Coverage rejection.** With all-or-nothing matching, sparse OSM `surface`
  tagging in one part of the bbox can drag the attributed share below
  `MIN_ATTRIBUTED_SHARE` (0.4) even when the majority of the route is well
  covered.

Short routes are unaffected; the gap is concentrated in exactly the audax /
long-ride routes the app exists to serve.

## 2. Proposed change

Replace the "one bbox, one way set" match with **per-cell segment matching**.
The sample-point loop stays; only the way sourcing changes.

### 2.1 Algorithm

1. Downsample to ≤200 points (unchanged).
2. **Group sample points by their 1° cell** (`_cell_id` of each point).
3. For each cell with points, in order:
   - Load that cell's ways via the existing per-cell cache
     (`_cache_cell_ways`, LRU-capped at `MAX_CACHED_CELLS = 2`).
   - Match the sample points assigned to this cell using
     `_nearest_way_index` (unchanged, 25 m tolerance).
   - **Border handling:** a point lying within `MATCH_TOLERANCE_M` of a cell
     border can only match ways across that border. For those points only,
     transiently load the adjacent cell's ways (not cached), match, discard.
     At most a handful of the ≤200 points are near borders, so this is at
     most one extra cell load per border, one at a time.
4. Aggregate exactly as today: `attributed` / `unpaved` counts over all
   sample points, `unpaved_pct = 100 * unpaved / attributed`,
   `surface_class_from_pct()` for the class, degrade to `(None, None)` when
   `attributed < len(sample) * MIN_ATTRIBUTED_SHARE`.

### 2.2 Memory profile

Peak = one cached cell (~350 MB parsed for a dense urban cell) + one transient
border cell (~350 MB) + the per-cell vertex grid (~250 MB) + base. ≈ 1.2–1.5 GB
worst case on the 2 Gi `strava-routes-job` — flat regardless of route length,
because cells are loaded and matched one at a time and nothing scales with the
number of cells a route crosses.

### 2.3 What is removed

- `_fetch_ways(bbox)` and `_bbox_cells()` as the match driver — the full-bbox
  fetch path is no longer used for the BigQuery extract. Keep `_fetch_ways`
  only as the Overpass fallback for short routes, or drop the fallback for
  routes whose bbox spans > N cells (Overpass cannot serve those reliably
  today anyway; they currently fail).
- The `MAX_CACHED_CELLS` eviction stays as-is (it already bounds memory; with
  per-cell matching the cap of 2 is comfortably sufficient).

### 2.4 Overpass fallback

Keep the existing mirror fallback, but scope it per cell: if the BigQuery
extract fails for a cell, query Overpass for that cell's bbox only. This
replaces today's behaviour where one cell failure poisons the whole route.

## 3. Expected outcomes

| Route class | Today | After |
|---|---|---|
| Short UK rides (<100 km) | Enriched | Enriched (unchanged values) |
| Long UK audax (100–630 km) | `NULL` (bbox too large) | Enriched; attribution concentrated where surface tags exist |
| Rural France (Nice cols, Le Barcarès) | Often `NULL` | Improved but **not guaranteed** — the 2022-11 extract has thin `surface` tagging in rural France; routes may still fall under the 40% attribution floor |

Honest limitation: segmentation fixes the *mechanics* (bbox scale, memory,
all-or-nothing rejection). It cannot conjure surface tags that the frozen OSM
snapshot lacks. If rural-France coverage matters, the follow-up is refreshing
the extract (`extract_osm_surface.py`) against a newer snapshot — out of scope
here.

## 4. Tests

- Multi-cell synthetic route (points spanning 3 cells) → each point matched
  against its own cell's ways; assert ways from non-adjacent cells are never
  consulted.
- Border point within 25 m of a cell boundary → matched via the transient
  adjacent-cell load.
- Dense-cell memory: assert cache size never exceeds `MAX_CACHED_CELLS`
  during a multi-cell enrichment.
- Existing behaviour preserved: single-cell routes, degradation paths,
  `MIN_ATTRIBUTED_SHARE` rejection, `surface_class_from_pct` mapping.

## 5. Rollout

1. PR implements the refactor + tests in `surface_enrichment.py`; no schema,
   dbt, or app changes (output contract is unchanged).
2. Deploy `strava-routes-job` via `scripts/deploy.sh routes`.
3. Backfill: run the job once with `--args=routes,--max-enrich=100` —
   NULL-surface routes are re-enriched automatically because the reuse path
   only covers `surface IS NOT NULL` rows.
4. Verify: pending count drops (expect ~57 → single digits); audit a few
   long routes in the app (map modal surface badge, gravel filter).
