#!/usr/bin/env python3
"""One-time backfill of `elevations_json` for landing rows without it.

Priority: Strava altitude streams (native, existing auth) for `strava` rows;
paced Open-Meteo elevation calls for everything else (Komoot tours missing
`alt`, RWGPS routes imported without elevation). Pacing honours Open-Meteo's
free-tier limits (~600 calls/min, but keep well under it).

Usage:
  python backfill_elevations.py --target qa [--limit N] [--dry-run]
"""

import argparse
import json
import time

import requests
from google.cloud import bigquery

from elevation import sampled_indexes
from strava_auth import PROJECT_ID, get_valid_token

ELEVATION_API = 'https://api.opentopodata.org/v1/eudem25m'  # Open-Meteo free tier 429s us; EU-DEM 25m, keyless
OPEN_METEO_PAUSE_S = 1.1  # Open Topo Data free tier: max 1 call/sec, 1000 calls/day
BATCH_SIZE = 100  # both providers accept up to 100 coordinates per call
TABLES = ['new_routes', 'rwgps_routes', 'komoot_routes']


def parse_arguments():
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument('--target', choices=['qa', 'prod'], default='qa')
  parser.add_argument('--limit', type=int, default=None,
                      help='Max routes to backfill (default: all missing)')
  parser.add_argument('--dry-run', action='store_true',
                      help='Count and preview only; no updates')
  return parser.parse_args()


def dataset(target):
  return 'strava_qa' if target == 'qa' else 'strava'


def missing_rows(client, ds, limit):
  query = f"""
      SELECT table_name, id, coords_json, elevations_json
      FROM (
        SELECT table_name, id, coords_json, elevations_json, fetched_at,
               -- Latest fetch per id across the whole table (pre-filter), so
               -- stale history duplicates are skipped but current rows heal.
               max(fetched_at) OVER (PARTITION BY table_name, id) AS latest_fetched
        FROM (
          SELECT 'new_routes' AS table_name, CAST(id AS STRING) AS id, coords_json,
                 elevations_json, fetched_at
            FROM `{PROJECT_ID}.{ds}.new_routes`
          UNION ALL
          SELECT 'rwgps_routes', id, coords_json, elevations_json, fetched_at
            FROM `{PROJECT_ID}.{ds}.rwgps_routes`
          UNION ALL
          SELECT 'komoot_routes', id, coords_json, elevations_json, fetched_at
            FROM `{PROJECT_ID}.{ds}.komoot_routes`
        )
      )
      WHERE elevations_json IS NULL AND coords_json IS NOT NULL
        AND fetched_at = latest_fetched
      {'LIMIT @limit' if limit else ''}
  """
  params = ([bigquery.ScalarQueryParameter('limit', 'INT64', limit)] if limit else [])
  job_config = bigquery.QueryJobConfig(query_parameters=params)
  return list(client.query(query, job_config=job_config).result())


def sampled_coords(coords_json):
  """Contract positions over the stored geometry: [lat, lng] pairs."""
  points = json.loads(coords_json)
  return [points[i] for i in sampled_indexes(len(points))]


def strava_elevations(coords_json, token, route_id):
  """Native altitude stream, sampled at the geometry's contract fractions."""
  try:
    response = requests.get(
        f'https://www.strava.com/api/v3/routes/{route_id}/streams',
        headers={'Authorization': f'Bearer {token}'},
        timeout=30,
    )
    response.raise_for_status()
    stream = next(
        (s.get('data') for s in response.json() if s.get('type') == 'altitude'),
        None,
    )
    if not stream or len(stream) < 2:
      return None
    points = json.loads(coords_json)
    n = len(points)
    fractions = [i / (n - 1) for i in sampled_indexes(n)]
    m = len(stream)
    return json.dumps([
        round(float(stream[min(m - 1, round(f * (m - 1)))]), 1)
        for f in fractions
    ])
  except Exception as exc:
    print(f'  Strava stream failed for {route_id}: {exc}')
    return None


def open_meteo_elevations(coords):
  """Paced Open Topo Data lookup for the sampled coordinates, in 100-coord batches."""
  elevations = []
  for i in range(0, len(coords), BATCH_SIZE):
    chunk = coords[i:i + BATCH_SIZE]
    params = {
        'locations': '|'.join(f'{lat:.5f},{lng:.5f}' for lat, lng in chunk),
    }
    response = None
    for attempt in range(6):
      response = requests.get(ELEVATION_API, params=params, timeout=30)
      if response.status_code not in (429, 503):
        break
      wait = min(10 * (attempt + 1), 60)
      print(f'  Open Topo Data {response.status_code}; waiting {wait}s', flush=True)
      time.sleep(wait)
    response.raise_for_status()
    elevations.extend(r.get('elevation') for r in response.json().get('results') or [])
    time.sleep(OPEN_METEO_PAUSE_S)
  return json.dumps([round(float(e), 1) for e in elevations if e is not None]) if elevations else None


def update_row(client, ds, table, route_id, elevations_json):
  client.query(f"""
      UPDATE `{PROJECT_ID}.{ds}.{table}`
      SET elevations_json = @elev
      WHERE CAST(id AS STRING) = @id
  """, job_config=bigquery.QueryJobConfig(query_parameters=[
      bigquery.ScalarQueryParameter('elev', 'STRING', elevations_json),
      bigquery.ScalarQueryParameter('id', 'STRING', str(route_id)),
  ])).result()


def main():
  args = parse_arguments()
  ds = dataset(args.target)
  client = bigquery.Client(project=PROJECT_ID)
  rows = missing_rows(client, ds, args.limit)
  print(f'{len(rows)} rows missing elevations_json in {ds}.')

  token = None
  done = 0
  for row in rows:
    table, route_id = row['table_name'], row['id']
    elevations_json = None
    try:
      if table == 'new_routes':
        if token is None:
          token = get_valid_token()
        elevations_json = strava_elevations(row['coords_json'], token, route_id)
      if elevations_json is None:
        elevations_json = open_meteo_elevations(sampled_coords(row['coords_json']))
    except Exception as exc:
      print(f'  [{table}] {route_id}: FAILED ({exc}); skipped', flush=True)
      continue
    if args.dry_run:
      print(f'  [{table}] {route_id}: would store {len(elevations_json)} bytes')
    elif elevations_json:
      update_row(client, ds, table, route_id, elevations_json)
      print(f'  [{table}] {route_id}: stored', flush=True)
    done += 1

  print(f'Done: {done}/{len(rows)} rows backfilled.')


if __name__ == '__main__':
  main()
