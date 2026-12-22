# Technical Spec: Route POIs on the Map Modal (eat / sleep / water / stations)

**Status:** Proposed — not yet built
**Scope:** `src/strava-report` (one-off OSM extraction, Flask dashboard)
**Related components:** `report/app.py` (map modal), `data_pipeline/extract_osm_surface.py` (pattern to mirror), `strava_osm` dataset (new `pois` table)
**Depends on:** nothing; unblocks the deferred OSM surface replication (see §7)

---

## 1. Overview

The `/routes` map modal gains an optional **POI overlay**: points useful to a
cyclist near the displayed route, toggled by category chips above the map.

Main categories (user priorities):

| Chip | OSM tags | Purpose |
|------|----------|---------|
| ☕ Eat / coffee | `amenity=restaurant`, `amenity=cafe`, `amenity=fast_food` | food stops |
| 🛏 Sleep | `tourism=hotel`, `hostel`, `guest_house`, `alpine_hut`, `camp_site`, `caravan_site` | overnight |
| 💧 Water | `amenity=drinking_water` | refills |
| 🚉 Train | `railway=station` | bail-outs / links |

POIs are shown only for the **route's own corridor** — within ~500 m of the
route line — so dense city areas return relevant results instead of every POI
in the bounding box.

## 2. Data source decision: BigQuery OSM extract, NOT Overpass

Overpass was used for surface enrichment at ingest and proved **unreliable**
(connection refusals, 429 bans, mirror rotation needed — see the gravel
feature history). POIs must not depend on it at runtime.

The public `bigquery-public-data.geo_openstreetmap` dataset lives in the **US
multi-region** while our datasets are in `europe-west2`, so route geometry
cannot be joined against it directly. For *surface lines* this was blocked
because the full `planet_features_lines` table is tens of TB. **POIs are
different**: only a small point subset is needed (a few million nodes, roughly
1–2 GB), so a one-time extraction + regional replication is cheap and removes
Overpass entirely.

## 3. One-time extraction (build step)

New script `data_pipeline/extract_osm_pois.py`, mirroring the existing
`extract_osm_surface.py` pattern and the `location='US'` trick proven in
`debug_route_surface_bq.py`:

1. **Dry run first** to measure the exact `planet_nodes` scan cost before
   committing (expect ~$1–3 one-time at $6.25/TB on-demand; the table is large
   but we pay for bytes scanned, not storage).
2. Query (US location):
   ```sql
   SELECT id, tags, latitude, longitude
   FROM `bigquery-public-data.geo_openstreetmap.planet_nodes`
   WHERE tags IS NOT NULL AND (
         tags['amenity'] IN ('restaurant','cafe','fast_food','drinking_water')
      OR tags['tourism'] IN ('hotel','hostel','guest_house','alpine_hut','camp_site','caravan_site')
      OR tags['railway'] = 'station')
   ```
   Optional cost lever: pre-filter by lat/lng window around regions actually
   ridden (e.g. UK + France) if the full scan is expensive.
3. Flatten tags to rows: `osm_id (STRING), category (STRING), name (STRING),
   lat (FLOAT64), lng (FLOAT64)`.
4. Export to GCS → load into `secret-compass-181513.strava_osm.pois`
   (`europe-west2`). Build a `geography` point column at load time.

Note: the public snapshot is frozen (Nov 2021/2022 era). Acceptable for
restaurants/hotels/stations; re-run the extract to refresh (monthly/
quarterly/on demand — OSM POIs move slowly).

## 4. Runtime (Flask)

- New endpoint `GET /routes/<route_key>/pois?categories=food,sleep,water,train`:
  ```sql
  SELECT category, name, lat, lng
  FROM `strava_osm.pois`
  WHERE ST_DWITHIN(poi_geog, @route_geog, 500)
  ```
  using the route's geography built from `coords_json` via the existing
  `route_geog_from_coords` macro. Sub-second; no cache table needed.
- Corridor refinement: 500 m is a straight-line buffer around the full route
  geometry (a 200 km route's buffer may include villages ~500 m from a
  straight segment — that is the intended behaviour; tighten if noisy).
- Fails soft: empty result → "No POIs nearby"; query error → chips show an
  "unavailable" state, map otherwise unaffected.

## 5. UI (map modal only)

- Four toggle chips above the modal map, default **off** (map stays clean):
  `☕ Eat · 🛏 Sleep · 💧 Water · 🚉 Train`
- One fetch on first toggle (all categories in one response), markers split
  into per-category `L.layerGroup`s toggled client-side.
- Markers: small emoji `L.divIcon` (category-coloured ring for contrast);
  click → Leaflet popup with name (from OSM `name` tag; unnamed POIs get the
  category label).
- Chevrons, surface segment styling and the elevation tooltip are unaffected;
  POI layer lives in its own layer group and is cleared with the modal.

## 6. Cost & reliability summary

| Aspect | Assessment |
|---|---|
| Data | Free, open (ODbL attribution) |
| One-time extraction | ~$1–3 BigQuery scan (dry-run confirms before commit) |
| Storage | ~1–2 GB in `strava_osm.pois`, pennies/month |
| Runtime query | Negligible (tiny table, point lookup per modal open) |
| External dependencies at runtime | **None** — pure BigQuery, same reliability as the rest of the app |
| Freshness | Static snapshot; refresh by re-running the extract |

## 7. Synergy: unblocks the OSM surface replication

The same extraction/replication pipeline can carry **surface-tagged highway
lines** into `europe-west2`, which is exactly what the disabled
`routes_surface` dbt model (`enable_osm_surface` var) has been waiting for.
Building the GCS/export/load plumbing here unblocks whole-library measured
surface classification later — recommend doing both extractions in one pass.

## 8. Rollout plan

1. Dry-run scan cost check → approve.
2. Extract + load `strava_osm.pois` (QA against a known route, e.g. count
   stations along a known UK corridor).
3. Flask endpoint + modal chips behind no flag (feature is additive; empty
   table degrades to "No POIs nearby").
4. QA via `strava_qa` app pointing at prod `strava_osm.pois` (POI data is
   source-free, no QA copy needed).
5. Deploy app; verify on live app.

## 9. Open questions

- Extra categories worth adding while we're here? (bike shops, ATMs,
  supermarkets)
- Corridor width: 500 m default — widen for resupply-planning use?
- Should the POI fetch respect the client-side "show 20 more" windowing
  (fetch on modal open only — current design — is fine for single-route
  modals).
