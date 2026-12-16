-- One-off: table descriptions for the strava dataset (metadata only, no data change).
--
-- The dbt models (activities_features, routes_features, all_activities_features,
-- routes_surface) are NOT set here: their descriptions live in
-- models/strava/schema.yml and are pushed to BigQuery by persist_docs on every
-- dbt build, so a one-off ALTER here would be wiped by the next rebuild.
--
-- Deploy with:
--   bq query --use_legacy_sql=false --project_id=secret-compass-181513 \
--     < src/strava-report/migrations/007_table_descriptions.sql
--
-- Idempotent: re-running just rewrites the same descriptions.

-- Raw landing tables (written by data_pipeline/*, read by dbt sources)

ALTER TABLE `secret-compass-181513.strava.new_activities`
  SET OPTIONS (description =
    'Raw Strava activities landing table. Appended nightly by data_pipeline/get_strava_activities.py (activities fetched since the last run). Source for the dbt activities_features model - the only activity data the dashboard serves.');

ALTER TABLE `secret-compass-181513.strava.new_routes`
  SET OPTIONS (description =
    'Raw Strava saved routes landing table, appended by data_pipeline/get_strava_routes.py (stored enrichment is reused for previously fetched routes). Source for the dbt routes_features model.');

ALTER TABLE `secret-compass-181513.strava.rwgps_routes`
  SET OPTIONS (description =
    'Raw RideWithGPS routes landing table, rewritten each run by data_pipeline/get_ridewithgps_routes.py. Source for the dbt routes_features model.');

ALTER TABLE `secret-compass-181513.strava.komoot_routes`
  SET OPTIONS (description =
    'Raw Komoot planned tours landing table, rewritten each run by data_pipeline/get_komoot_routes.py, including per-segment surface tags. Source for the dbt routes_features model.');

ALTER TABLE `secret-compass-181513.strava.strava_gear`
  SET OPTIONS (description =
    'Bike gear lookup seeded from data/strava_gear.csv via dbt seed (run manually - the pipeline entrypoint only runs dbt run). Joined by activities_features to resolve bike names. Re-run this description after a dbt seed rebuild.');

-- Dead / temporary tables.
-- These statements error if the table was already dropped - skip them in that
-- case (a missing table here is confirmation it is safe to delete the line).

-- ALTER TABLE `secret-compass-181513.strava.all_activities`
--   SET OPTIONS (description =
--     'DEAD: legacy one-off full-history export of Strava activities, superseded by the new_activities + activities_features pair. Only referenced by the disabled all_activities_features view. Verify nothing reads it, then archive or drop.');

-- ALTER TABLE `secret-compass-181513.strava.all_activities_features`
--   SET OPTIONS (description =
--     'DEAD: dbt view defined with enabled=False, so it is never built. If a stale view of this name exists it holds the old full-history activity projection. Kept only as a reference; safe to drop.');

-- ALTER TABLE `secret-compass-181513.strava.routes_surface`
--   SET OPTIONS (description =
--     'TEMPORARY: OSM-based surface enrichment for routes, built only with dbt --vars {enable_osm_surface: true} (off by default: public OSM data is US-located while these datasets are europe-west2, and its snapshot is frozen). If it exists it is stale; prefer source-provided surface data in routes_features.');

-- Serving tables. Also pushed by dbt (persist_docs in each model's config
-- block), but set here too so a plain ALTER pass is self-sufficient; the next
-- dbt run re-applies the same text from config.
ALTER TABLE `secret-compass-181513.strava.activities_features`
  SET OPTIONS (description =
    'Serving table for the dashboard Activities page: one row per activity, cleaned and enriched from the new_activities landing table (bike name via strava_gear, map polyline, photos JSON, derived km/h speeds). Incremental dbt model (insert_overwrite) partitioned by start_date; written only by dbt.');

ALTER TABLE `secret-compass-181513.strava.routes_features`
  SET OPTIONS (description =
    'Serving table for the Routes page: unified Strava, RideWithGPS and Komoot routes with distance, elevation, geometry (route_geog), surface class and unpaved share. Incremental dbt model (merge on route_key); written only by dbt.');
