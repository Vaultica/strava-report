#!/usr/bin/env python3

import argparse
import json
import os

import pandas as pd
import pandas_gbq as gbq
import polyline
import requests
from google.cloud import bigquery

from elevation import sample_by_fraction, sampled_indexes
from geocoding import reverse_geocode
from strava_auth import PROJECT_ID, get_valid_token
from surface_enrichment import enrich_route_surface

# --- CONFIGURATION & CONSTANTS ---
DATASET = os.environ.get('ROUTES_DATASET', 'strava')
DESTINATION_TABLE = f'{DATASET}.new_routes'

STRAVA_API_BASE = 'https://www.strava.com/api/v3'
ROUTES_PER_PAGE = 30
STRAVA_TIMEOUT_S = 30

MY_COLS = [
    'id',
    'name',
    'description',
    'type',
    'sub_type',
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
    {'name': 'id', 'type': 'INTEGER'},
    {'name': 'name', 'type': 'STRING'},
    {'name': 'description', 'type': 'STRING'},
    {'name': 'type', 'type': 'INTEGER'},
    {'name': 'sub_type', 'type': 'INTEGER'},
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
      description='Fetch Strava routes and load into BigQuery.'
  )
  parser.add_argument(
      '--replace',
      action='store_true',
      help='Replace the destination table instead of appending',
  )
  parser.add_argument(
      '--max-enrich',
      type=int,
      default=20,
      help=(
          'Maximum routes to freshly enrich per run (Overpass calls); the '
          'unknown backlog drains at this rate. --replace ignores the cap.'
      ),
  )
  return parser.parse_args()


def fetch_athlete_id(token):
  """Fetch the authenticated athlete's ID."""
  response = requests.get(
      f'{STRAVA_API_BASE}/athlete',
      headers={'Authorization': f'Bearer {token}'},
      timeout=STRAVA_TIMEOUT_S,
  )
  response.raise_for_status()
  return response.json()['id']


def fetch_routes(token, athlete_id):
  """Paginate through all of the athlete's saved routes until exhaustion.

  The list endpoint exposes no sort/filter parameter, so a fetch cap would
  silently drop whichever routes fall past it; paginate to the empty page.
  """
  routes = []
  page = 1
  headers = {'Authorization': f'Bearer {token}'}
  while True:
    response = requests.get(
        f'{STRAVA_API_BASE}/athletes/{athlete_id}/routes',
        headers=headers,
        params={'page': page, 'per_page': ROUTES_PER_PAGE},
        timeout=STRAVA_TIMEOUT_S,
    )
    response.raise_for_status()
    page_data = response.json()
    if not page_data:
      break
    routes.extend(page_data)
    page += 1
  return routes


def decode_route_points(polyline_str):
  """Decode a Google-encoded polyline into a list of (lat, lng) tuples."""
  if not polyline_str:
    return []
  return polyline.decode(polyline_str)


def fetch_existing_enrichment(table=DESTINATION_TABLE):
  """Map route id -> prior enrichment for routes already classified.

  Strava routes are immutable until edited, and edits bump `updated_at`, so a
  matching (id, updated_at) pair means the stored surface fields, geocode and
  elevations are still valid. Skips Overpass/stream queries for unchanged
  routes on every run.
  """
  query = f"""
      SELECT id, updated_at, surface, unpaved_pct, city, state, country
      FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY fetched_at DESC) as rn
        FROM `{PROJECT_ID}.{table}`
      )
      WHERE rn = 1 AND surface IS NOT NULL
  """
  try:
    client = bigquery.Client(project=PROJECT_ID)
    return {row['id']: dict(row) for row in client.query(query).result()}
  except Exception as exc:  # degrade to full enrichment, never block ingest
    print(f'Could not read existing enrichment from {table} ({exc}).')
    return {}


def fetch_altitude_stream(token, route_id):
  """Official altitude stream for a route, aligned to its full geometry."""
  try:
    response = requests.get(
        f'{STRAVA_API_BASE}/routes/{route_id}/streams',
        headers={'Authorization': f'Bearer {token}'},
        timeout=STRAVA_TIMEOUT_S,
    )
    response.raise_for_status()
    for stream in response.json():
      if stream.get('type') == 'altitude':
        return stream.get('data') or []
  except Exception as exc:
    print(f'Altitude stream fetch failed for route {route_id}: {exc}')
  return []


def transform_routes(routes_raw, selected_columns, token, known_enrichment=None, max_enrich=None):
  """Transform raw route JSON into a cleaned DataFrame matching schema.

  `max_enrich` bounds the number of fresh (non-reused) Overpass enrichments
  per run; unknown routes past the cap land with NULL surface fields and are
  retried on a later run. None means unlimited (used by --replace).
  """
  known_enrichment = known_enrichment or {}
  fetched_at = pd.Timestamp.now('UTC')
  data = []
  reused = 0
  enriched = 0
  deferred = 0
  budget = max_enrich
  total = len(routes_raw)
  for i, route in enumerate(routes_raw):
    polyline_str = (route.get('map') or {}).get('summary_polyline') or None
    points = decode_route_points(polyline_str)
    start_lat = points[0][0] if points else None
    start_lng = points[0][1] if points else None
    coords_json = (
        json.dumps([[round(lat, 6), round(lng, 6)] for lat, lng in points])
        if points
        else None
    )
    updated_at = pd.to_datetime(route.get('updated_at'), utc=True, errors='coerce')
    prior = known_enrichment.get(route.get('id'))
    if prior and prior['updated_at'] == updated_at:
      # Unchanged route: skip entirely. The tables are append-only and dbt
      # keeps the latest fetched_at row per id, so the stored row already
      # carries its surface/geocode/elevations. Not rewriting it keeps this
      # script's memory flat instead of growing with the route table.
      reused += 1
      continue
    else:
      city, state, country = reverse_geocode(start_lat, start_lng)
      surface, unpaved_pct = None, None
      elevations_json = None
      if points:
        stream = fetch_altitude_stream(token, route.get('id'))
        if stream:
          n = len(points)
          fractions = [i / (n - 1) for i in sampled_indexes(n)]
          elevations_json = sample_by_fraction(stream, fractions)
      if budget is None or budget > 0:
        surface, unpaved_pct = enrich_route_surface(points)
        enriched += 1
        if budget is not None:
          budget -= 1
      else:
        deferred += 1
    if (i + 1) % 10 == 0 or i + 1 == total:
      print(
          f'Route {i + 1}/{total} processed '
          f'({reused} reused, {enriched} enriched, {deferred} deferred).',
          flush=True,
      )

    row = {
        'id': route.get('id'),
        'name': route.get('name'),
        'description': route.get('description'),
        'type': route.get('type'),
        'sub_type': route.get('sub_type'),
        'surface': surface,
        'unpaved_pct': unpaved_pct,
        'distance': route.get('distance'),
        'elevation_gain': route.get('elevation_gain'),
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
        'updated_at': updated_at,
        'private': bool(route.get('private', False)),
        'fetched_at': fetched_at,
        'source': 'strava',
    }
    data.append([row[col] for col in selected_columns])

  print(
      f'Enrichment: {reused} routes reused from {DESTINATION_TABLE}, '
      f'{enriched} enriched fresh, {deferred} deferred to a later run.'
  )
  return pd.DataFrame(data, columns=selected_columns)


def load_to_bigquery(
    df, project_id=PROJECT_ID, table=DESTINATION_TABLE, schema=TABLE_SCHEMA, if_exists='append'
):
  """Load DataFrame records to the target BigQuery table."""
  print(f'Loading {len(df)} routes to BigQuery ({table}) with if_exists={if_exists}...')
  gbq.to_gbq(
      df,
      destination_table=table,
      project_id=project_id,
      table_schema=schema,
      if_exists=if_exists,
  )
  print(f'Successfully loaded {len(df)} routes to BigQuery.')


def main():
  args = parse_arguments()
  token = get_valid_token()
  athlete_id = fetch_athlete_id(token)
  routes_raw = fetch_routes(token, athlete_id)

  if not routes_raw:
    print('No routes returned.')
    return

  known = {} if args.replace else fetch_existing_enrichment()
  max_enrich = None if args.replace else args.max_enrich
  df = transform_routes(
      routes_raw, MY_COLS, token, known_enrichment=known, max_enrich=max_enrich
  )
  if_exists = 'replace' if args.replace else 'append'
  load_to_bigquery(df, if_exists=if_exists)


if __name__ == '__main__':
  main()
