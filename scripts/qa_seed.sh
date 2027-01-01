#!/bin/bash
# Snapshot prod route tables into strava_qa and mint scenario variants.
# Usage: scripts/qa_seed.sh
set -euo pipefail

PROJECT=secret-compass-181513

# 1. Snapshot: copy prod tables to QA (free, no API calls)
bq cp --project_id="$PROJECT" -f strava.new_routes      strava_qa.new_routes
bq cp --project_id="$PROJECT" -f strava.rwgps_routes    strava_qa.rwgps_routes
bq cp --project_id="$PROJECT" -f strava.komoot_routes   strava_qa.komoot_routes
bq cp --project_id="$PROJECT" -f strava.new_activities  strava_qa.new_activities

# 2. Mint scenario variants against strava_qa.new_routes
bq query --project_id="$PROJECT" --use_legacy_sql=false "
-- Scenario A: bump one route's updated_at (simulate an edit)
UPDATE \`secret-compass-181513.strava_qa.new_routes\`
SET updated_at = TIMESTAMP_ADD(updated_at, INTERVAL 1 DAY)
WHERE id = (SELECT id FROM \`secret-compass-181513.strava_qa.new_routes\`
            WHERE surface IS NOT NULL LIMIT 1);

-- Scenario B: null out one route's surface (simulate deferred)
UPDATE \`secret-compass-181513.strava_qa.new_routes\`
SET surface = NULL, unpaved_pct = NULL
WHERE id = (SELECT id FROM \`secret-compass-181513.strava_qa.new_routes\`
            WHERE surface IS NOT NULL LIMIT 1 OFFSET 1);

-- Scenario C: insert a synthetic new route
INSERT INTO \`secret-compass-181513.strava_qa.new_routes\`
(id, name, description, type, sub_type, surface, unpaved_pct, distance,
 elevation_gain, polyline, coords_json, elevations_json, start_lat, start_lng,
 city, state, country, created_at, updated_at, private, fetched_at, source)
VALUES (
  999999999999999999, 'QA Synthetic Route', 'Test route for pipeline', 1, 1,
  NULL, NULL, 10000.0, 500.0, 'test_polyline',
  '[[38.5,-120.2],[40.7,-120.95]]', NULL, 38.5, -120.2,
  'Test City', 'Test State', 'Test Country',
  CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), FALSE, CURRENT_TIMESTAMP(), 'strava'
);
"

echo "QA seeded. Scenario variants minted in strava_qa.new_routes."
