#!/usr/bin/env python3
"""Fetch saved routes from RideWithGPS and load them into BigQuery.

Complements get_strava_routes.py: lands rows in the same 17-column shape
plus a `source` column, so dbt can union both platforms into routes_features.
"""

import argparse
import json
import os
import time

import pandas as pd
import pandas_gbq as gbq
import polyline
import requests

from elevation import sample_by_fraction, sampled_indexes
from geocoding import reverse_geocode
from strava_auth import PROJECT_ID, get_secret
from surface_enrichment import enrich_route_surface

# --- CONFIGURATION & CONSTANTS ---
DATASET = os.environ.get('ROUTES_DATASET', 'strava')
DESTINATION_TABLE = f'{DATASET}.rwgps_routes'

RWGPS_API_BASE = 'https://ridewithgps.com/api/v1'
ROUTES_PER_PAGE = 50
FETCH_MIN_INTERVAL_S = 1.05
SECRET_NAME = 'rwgps_credentials'

# Normalise RWGPS surface labels onto the unified vocabulary used by dbt and
# the dashboard: paved / mostly_paved / mixed / mostly_unpaved (unknown -> None).
RWGPS_SURFACE_CLASS_MAP = {
    'paved': 'paved',
    'mostly_paved': 'mostly_paved',
    'mixed_surfaces': 'mixed',
    'mostly_unpaved': 'mostly_unpaved',
}

MY_COLS = [
    'id',
    'name',
    'description',
    'type',
    'surface',
    'unpaved_pct',
    'distance',
    'elevation_gain',
    'polyline',
    'coords_json',
    'elevations_json',
    'start_lat',
    'start_lng',
    'city',
    'state',
    'country',
    'created_at',
    'updated_at',
    'private',
    'fetched_at',
    'source',
]

TABLE_SCHEMA = [
    {'name': 'id', 'type': 'STRING'},
    {'name': 'name', 'type': 'STRING'},
    {'name': 'description', 'type': 'STRING'},
    {'name': 'type', 'type': 'STRING'},
    {'name': 'surface', 'type': 'STRING'},
    {'name': 'unpaved_pct', 'type': 'FLOAT'},
    {'name': 'distance', 'type': 'FLOAT'},
    {'name': 'elevation_gain', 'type': 'FLOAT'},
    {'name': 'polyline', 'type': 'STRING'},
    {'name': 'coords_json', 'type': 'STRING'},
    {'name': 'elevations_json', 'type': 'STRING'},
    {'name': 'start_lat', 'type': 'FLOAT'},
    {'name': 'start_lng', 'type': 'FLOAT'},
    {'name': 'city', 'type': 'STRING'},
    {'name': 'state', 'type': 'STRING'},
    {'name': 'country', 'type': 'STRING'},
    {'name': 'created_at', 'type': 'TIMESTAMP'},
    {'name': 'updated_at', 'type': 'TIMESTAMP'},
    {'name': 'private', 'type': 'BOOLEAN'},
    {'name': 'fetched_at', 'type': 'TIMESTAMP'},
    {'name': 'source', 'type': 'STRING'},
]


def parse_arguments():
  """Parse command-line arguments."""
  parser = argparse.ArgumentParser(
      description='Fetch RideWithGPS routes and load into BigQuery.'
  )
  parser.add_argument(
      '-n',
      '--num-routes',
      type=int,
      default=None,
      help='Maximum number of routes to fetch (default: all)',
  )
  parser.add_argument(
      '--replace',
      action='store_true',
      help='Re-fetch and re-enrich every route, ignoring prior results',
  )
  parser.add_argument(
      '--max-enrich',
      type=int,
      default=20,
      help='Maximum OSM surface enrichments per run (default: %(default)s)',
  )
  args, _ = parser.parse_known_args()
  return args


def get_credentials():
  """Load the RideWithGPS API credentials from environment variables or Secret Manager."""
  api_key = os.environ.get('RWGPS_API_KEY')
  auth_token = os.environ.get('RWGPS_AUTH_TOKEN') or os.environ.get('RWGPS_API_SECRET')
  if api_key and auth_token:
    return {'api_key': api_key, 'auth_token': auth_token}

  creds = get_secret(SECRET_NAME)
  if not creds.get('api_key') or not creds.get('auth_token'):
    raise ValueError(
        f'{SECRET_NAME} secret must contain api_key and auth_token'
    )
  return creds


def fetch_routes_summary(credentials, num_routes=None):
  """Paginate through the account's saved routes (metadata only) until exhaustion."""
  routes = []
  page = 1
  auth = (credentials['api_key'], credentials['auth_token'])
  while True:
    try:
      response = requests_get_json(
          f'{RWGPS_API_BASE}/routes.json',
          auth=auth,
          params={'page': page, 'per_page': ROUTES_PER_PAGE},
      )
    except Exception as e:
      print(f'Error fetching RWGPS routes page {page}: {e}')
      break

    page_data = (
        response.get('results')
        or response.get('routes')
        or []
    )
    if not page_data:
      print(f'Reached end of RWGPS routes at page {page - 1}. Total fetched: {len(routes)}')
      break

    routes.extend(page_data)
    print(f'Fetched RWGPS routes page {page} ({len(page_data)} routes). Total so far: {len(routes)}')

    if num_routes and len(routes) >= num_routes:
      routes = routes[:num_routes]
      break

    page += 1
    time.sleep(FETCH_MIN_INTERVAL_S)

  return routes


def fetch_route_detail(credentials, route_id):
  """Fetch the detailed route record.

  The routes.json collection response omits surface metadata; `surface` and
  `unpaved_pct` are only served by the per-route detail endpoint.
  """
  auth = (credentials['api_key'], credentials['auth_token'])
  try:
    response = requests_get_json(
        f'{RWGPS_API_BASE}/routes/{route_id}.json', auth=auth
    )
  except Exception as exc:
    print(f'Error fetching RWGPS route detail {route_id}: {exc}')
    return {}
  if isinstance(response, dict):
    return response.get('route') or response
  return {}


def fetch_route_polyline(credentials, route_id):
  """Fetch the Google-encoded display polyline for a single route."""
  auth = (credentials['api_key'], credentials['auth_token'])
  response = requests_get_json(
      f'{RWGPS_API_BASE}/routes/{route_id}/polyline.json', auth=auth
  )
  if isinstance(response, str):
    return response
  if isinstance(response, dict):
    val = response.get('data') or response.get('polyline')
    if isinstance(val, str):
      return val
    if isinstance(val, dict):
      sub_val = val.get('data') or val.get('polyline')
      if isinstance(sub_val, str):
        return sub_val
    for v in response.values():
      if isinstance(v, str) and len(v) > 10:
        return v
  return None


def requests_get_json(url, auth=None, params=None):
  """GET a RideWithGPS endpoint and return the parsed JSON body."""
  response = requests.get(url, auth=auth, params=params, timeout=30)
  response.raise_for_status()
  return response.json()


def decode_route_points(polyline_str):
  """Decode a Google-encoded polyline into a list of (lat, lng) tuples."""
  if not polyline_str or not isinstance(polyline_str, str):
    return []
  try:
    return polyline.decode(polyline_str)
  except Exception:
    return []


def fetch_existing_routes(table=DESTINATION_TABLE, project_id=PROJECT_ID):
  """Return {id: {updated_at, coords_json, surface, unpaved_pct}} for landed rows.

  Lets unchanged routes skip the RWGPS API entirely, and lets stored-NULL
  routes be re-enriched from their stored coordinates instead of re-fetching
  the polyline. coords_json is only returned for unenriched rows (the only
  consumers), keeping the read's memory bounded as the table grows.
  Degrades to {} so a BigQuery hiccup never blocks ingest.
  """
  try:
    existing = gbq.read_gbq(
        f"""SELECT id, updated_at, surface, unpaved_pct,
                   IF(surface IS NULL AND unpaved_pct IS NULL, coords_json, NULL)
                       AS coords_json
            FROM {table}""",
        project_id=project_id,
    )
    return {str(row['id']): row.to_dict() for _, row in existing.iterrows()}
  except Exception as exc:
    print(f'Could not read existing rows from {table}: {exc}')
    return {}


def transform_routes(routes_raw, selected_columns, max_enrich=None):
  """Transform raw RWGPS route JSON into a DataFrame matching the schema.

  RWGPS-provided surface wins when present; otherwise `max_enrich` bounds
  the number of fresh OSM surface enrichments per run and routes past the
  cap land with NULL surface fields, retried on a later run. None means
  unlimited (used by --replace).
  """
  fetched_at = pd.Timestamp.now('UTC')
  data = []
  enriched = 0
  deferred = 0
  budget = max_enrich
  total = len(routes_raw)
  for i, route in enumerate(routes_raw):
    polyline_str = route.get('polyline') or None
    points = decode_route_points(polyline_str)
    if not points and route.get('_coords') is not None:
      # Stored geometry from BigQuery for unchanged-but-unenriched routes.
      points = [tuple(p) for p in json.loads(route['_coords'])]
    start_lat = points[0][0] if points else None
    start_lng = points[0][1] if points else None
    coords_json = (
        json.dumps([[round(lat, 6), round(lng, 6)] for lat, lng in points])
        if points
        else None
    )
    city, state, country = reverse_geocode(start_lat, start_lng)

    elevations_json = None
    track_e = route.get('_track_e') or []
    if points and len(track_e) >= 2:
      # Native per-point elevation from the already-fetched route detail
      # (§10 spike); None when the route was imported without elevation.
      n = len(points)
      fractions = [i / (n - 1) for i in sampled_indexes(n)]
      elevations_json = sample_by_fraction(track_e, fractions)

    raw_type = route.get('activity_type') or route.get('type')
    if isinstance(raw_type, dict):
      raw_type = raw_type.get('name')

    surface = RWGPS_SURFACE_CLASS_MAP.get(route.get('surface'))
    unpaved_pct = route.get('unpaved_pct')
    if unpaved_pct is not None and float(unpaved_pct) < 0:
      unpaved_pct = None
    if surface is None and unpaved_pct is None:
      if budget is None or budget > 0:
        surface, unpaved_pct = enrich_route_surface(points)
        if budget is not None:
          budget -= 1
        enriched += 1
      else:
        deferred += 1

    if (i + 1) % 10 == 0 or i + 1 == total:
      print(
          f'Route {i + 1}/{total} processed '
          f'({enriched} enriched, {deferred} deferred).',
          flush=True,
      )

    row = {
        'id': str(route.get('id')),
        'name': route.get('name'),
        'description': route.get('description'),
        'type': str(raw_type) if raw_type is not None else None,
        'surface': surface,
        'unpaved_pct': (
            float(unpaved_pct) if unpaved_pct is not None else None
        ),
        'distance': float(route['distance']) if route.get('distance') is not None else None,
        'elevation_gain': (
            float(route['elevation_gain'])
            if route.get('elevation_gain') is not None
            else None
        ),
        'polyline': polyline_str,
        'coords_json': coords_json,
        'elevations_json': elevations_json,
        'start_lat': start_lat,
        'start_lng': start_lng,
        'city': city,
        'state': state,
        'country': country,
        'created_at': pd.to_datetime(
            route.get('created_at'), utc=True, errors='coerce'
        ),
        'updated_at': pd.to_datetime(
            route.get('updated_at'), utc=True, errors='coerce'
        ),
        'private': bool(route.get('private', False)),
        'fetched_at': fetched_at,
        'source': 'rwgps',
    }
    data.append([row[col] for col in selected_columns])

  print(
      f'Enrichment: {enriched} routes enriched fresh, '
      f'{deferred} deferred to a later run.'
  )
  return pd.DataFrame(data, columns=selected_columns)


def load_to_bigquery(
    df, project_id=PROJECT_ID, table=DESTINATION_TABLE, schema=TABLE_SCHEMA,
    replace=False
):
  """Append DataFrame records to the target BigQuery table, or replace it."""
  print(f'Loading {len(df)} RideWithGPS routes to BigQuery ({table})...')
  gbq.to_gbq(
      df,
      destination_table=table,
      project_id=project_id,
      table_schema=schema,
      if_exists='replace' if replace else 'append',
  )
  print(f'Successfully loaded {len(df)} RideWithGPS routes to BigQuery.')


def main():
  args = parse_arguments()

  try:
    credentials = get_credentials()
  except Exception as exc:
    print(f'RideWithGPS credentials unavailable, skipping: {exc}')
    return

  summaries = fetch_routes_summary(credentials, num_routes=args.num_routes)
  if not summaries:
    print('No RideWithGPS routes returned.')
    return

  existing = fetch_existing_routes()
  routes_raw = []
  reused = 0
  total = len(summaries)
  for i, summary in enumerate(summaries):
    route_id = str(summary.get('id'))
    prior = existing.get(route_id)
    # Compare as timestamps: BigQuery returns pandas Timestamps while the
    # API returns ISO strings, and a raw == comparison never matches.
    unchanged = (
        prior is not None
        and pd.to_datetime(prior.get('updated_at'), utc=True, errors='coerce')
            == pd.to_datetime(summary.get('updated_at'), utc=True, errors='coerce')
    )
    if unchanged and not args.replace:
      if pd.notna(prior.get('surface')) or pd.notna(prior.get('unpaved_pct')):
        reused += 1
        continue
      # Unchanged but never enriched: reuse the stored geometry instead of
      # re-downloading the polyline so the OSM enrichment can heal it.
      if pd.notna(prior.get('coords_json')):
        summary['_coords'] = prior['coords_json']
        routes_raw.append(summary)
        continue
    summary['polyline'] = fetch_route_polyline(credentials, route_id)
    detail = fetch_route_detail(credentials, route_id)
    summary['_track_e'] = [
        tp.get('e') for tp in (detail.get('track_points') or []) if isinstance(tp, dict)
    ]
    for field in ('surface', 'unpaved_pct'):
      if summary.get(field) is None and detail.get(field) is not None:
        summary[field] = detail[field]
    routes_raw.append(summary)
    time.sleep(FETCH_MIN_INTERVAL_S)

  if reused:
    print(f'{reused}/{total} routes unchanged with surface data; skipped.')
  if not routes_raw:
    print('All RideWithGPS routes are already up to date.')
    return

  df = transform_routes(
      routes_raw, MY_COLS,
      max_enrich=None if args.replace else args.max_enrich,
  )
  load_to_bigquery(df, replace=args.replace)


if __name__ == '__main__':
  main()
