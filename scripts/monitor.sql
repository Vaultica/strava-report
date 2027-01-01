-- ============================================================================
-- monitor.sql — progress / completeness / quality checks for the route pipeline
--
-- Run these in the BigQuery console against PROD.
--   Project: secret-compass-181513   Dataset: strava   (override if ROUTES_DATASET differs)
--
-- Landing tables are APPEND-ONLY and unchanged routes are SKIPPED (not rewritten),
-- so a route's fetched_at stays old forever. Do NOT use fetched_at recency as a
-- health signal. The real signals are: backlog size (latest row has no surface),
-- completeness (distinct ids landed), and enrichment quality (NULL rates).
--
-- "Latest row per route" pattern used throughout:
--   ROW_NUMBER() OVER (PARTITION BY id ORDER BY fetched_at DESC) = 1
-- ============================================================================


-- ----------------------------------------------------------------------------
-- 1) FLEET OVERVIEW — backlog for all three sources in ONE result.
--    Run this each time you check. "backlog_no_surface" should fall toward 0.
-- ----------------------------------------------------------------------------
WITH
strava_latest AS (
  SELECT id, surface,
    ROW_NUMBER() OVER (PARTITION BY id ORDER BY fetched_at DESC) AS rn
  FROM `secret-compass-181513.strava.new_routes`
),
rwgps_latest AS (
  SELECT id, surface,
    ROW_NUMBER() OVER (PARTITION BY id ORDER BY fetched_at DESC) AS rn
  FROM `secret-compass-181513.strava.rwgps_routes`
),
komoot_latest AS (
  SELECT id, surface,
    ROW_NUMBER() OVER (PARTITION BY id ORDER BY fetched_at DESC) AS rn
  FROM `secret-compass-181513.strava.komoot_routes`
)
SELECT 'strava' AS source, COUNT(*) AS routes,
       COUNTIF(surface IS NULL) AS backlog_no_surface,
       COUNTIF(surface IS NOT NULL) AS enriched
FROM strava_latest WHERE rn = 1
UNION ALL
SELECT 'rwgps', COUNT(*), COUNTIF(surface IS NULL), COUNTIF(surface IS NOT NULL)
FROM rwgps_latest WHERE rn = 1
UNION ALL
SELECT 'komoot', COUNT(*), COUNTIF(surface IS NULL), COUNTIF(surface IS NOT NULL)
FROM komoot_latest WHERE rn = 1
ORDER BY source;


-- ----------------------------------------------------------------------------
-- 2) PER-RUN ACTIVITY — is the backlog draining?
--    Each run stamps its rows with one fetched_at. Watch `deferred` shrink and
--    `rows_written` settle to only genuine new/edited routes.
--    Swap the table name for rwgps_routes / komoot_routes as needed.
-- ----------------------------------------------------------------------------
SELECT
  fetched_at AS run_at,
  COUNT(*) AS rows_written,
  COUNTIF(surface IS NOT NULL) AS enriched,
  COUNTIF(surface IS NULL) AS deferred
FROM `secret-compass-181513.strava.new_routes`
GROUP BY fetched_at
ORDER BY fetched_at DESC
LIMIT 15;


-- ----------------------------------------------------------------------------
-- 3) BACKLOG DETAIL — which routes still have no surface (latest row).
--    COUNT version = the headline number; SELECT version lists the routes.
-- ----------------------------------------------------------------------------
WITH latest AS (
  SELECT id, name, surface, fetched_at,
    ROW_NUMBER() OVER (PARTITION BY id ORDER BY fetched_at DESC) AS rn
  FROM `secret-compass-181513.strava.new_routes`
)
SELECT COUNT(*) AS routes_still_missing_surface
FROM latest WHERE rn = 1 AND surface IS NULL;

-- List the actual pending routes (same CTE):
-- WITH latest AS ( ... same as above ... )
-- SELECT id, name, fetched_at FROM latest WHERE rn = 1 AND surface IS NULL
-- ORDER BY fetched_at;


-- ----------------------------------------------------------------------------
-- 4) COMPLETENESS — did every route get landed?
--    Compare distinct_routes_landed to the source count
--    (e.g. Strava 138, RideWithGPS 346). Lower = some routes never fetched.
-- ----------------------------------------------------------------------------
SELECT 'strava' AS source, COUNT(DISTINCT id) AS distinct_routes_landed
FROM `secret-compass-181513.strava.new_routes`
UNION ALL
SELECT 'rwgps', COUNT(DISTINCT id) FROM `secret-compass-181513.strava.rwgps_routes`
UNION ALL
SELECT 'komoot', COUNT(DISTINCT id) FROM `secret-compass-181513.strava.komoot_routes`;


-- ----------------------------------------------------------------------------
-- 5) QUALITY SNAPSHOT — enrichment outcome rates (latest row per route).
--    Good: no_surface near 0, no_geocode/no_geometry low.
--    A high no_surface that is NOT shrinking = enrichment failing (OSM/Overpass
--    coverage), not merely backlogged.
-- ----------------------------------------------------------------------------
WITH latest AS (
  SELECT surface, unpaved_pct, city, coords_json, elevations_json,
    ROW_NUMBER() OVER (PARTITION BY id ORDER BY fetched_at DESC) AS rn
  FROM `secret-compass-181513.strava.new_routes`
)
SELECT
  COUNT(*) AS routes,
  COUNTIF(surface IS NULL)     AS no_surface,
  COUNTIF(city IS NULL)        AS no_geocode,
  COUNTIF(coords_json IS NULL) AS no_geometry,
  COUNTIF(elevations_json IS NULL) AS no_elevation,
  ROUND(AVG(unpaved_pct), 1)   AS avg_unpaved_pct
FROM latest WHERE rn = 1;


-- ----------------------------------------------------------------------------
-- 6) SURFACE MIX — distribution of the enrichment class (latest row per route).
--    Robust to whatever values exist (incl. NULL). Sanity-check the mix looks
--    plausible for your riding (lots of 'paved' is expected if mostly road).
-- ----------------------------------------------------------------------------
WITH latest AS (
  SELECT surface, unpaved_pct,
    ROW_NUMBER() OVER (PARTITION BY id ORDER BY fetched_at DESC) AS rn
  FROM `secret-compass-181513.strava.new_routes`
)
SELECT surface, COUNT(*) AS n, ROUND(AVG(unpaved_pct), 1) AS avg_unpaved
FROM latest WHERE rn = 1
GROUP BY surface
ORDER BY n DESC;


-- ----------------------------------------------------------------------------
-- 7) SPOT-CHECK A SINGLE ROUTE — e.g. Col d'Eze (id 5212959).
--    distance is stored in METRES. ~43 km = the cap fix worked;
--    still ~49.8 km = updated_at never bumped (needs --replace or detail read).
-- ----------------------------------------------------------------------------
SELECT id, name, ROUND(distance / 1000, 1) AS km,
       updated_at, fetched_at, surface, city, country
FROM `secret-compass-181513.strava.new_routes`
WHERE id = 5212959
ORDER BY fetched_at DESC;
