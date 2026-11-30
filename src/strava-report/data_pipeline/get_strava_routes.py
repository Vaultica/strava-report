#!/usr/bin/env python3

import argparse
import json
import os
import time

import pandas as pd
import pandas_gbq as gbq
import polyline
import requests

from strava_auth import PROJECT_ID, get_valid_token

# --- CONFIGURATION & CONSTANTS ---
DESTINATION_TABLE = os.environ.get('BQ_DESTINATION_TABLE', 'strava.new_routes')

STRAVA_API_BASE = 'https://www.strava.com/api/v3'
ROUTES_PER_PAGE = 30

NOMINATIM_REVERSE_URL = 'https://nominatim.openstreetmap.org/reverse'
NOMINATIM_HEADERS = {'User-Agent': 'strava-report-pipeline/1.0'}
REVERSE_GEOCODE_MIN_INTERVAL_S = 1.1

MY_COLS = [
    'id',
    'name',
    'description',
    'type',
    'distance',
    'elevation_gain',
    'polyline',
    'coords_json',
    'start_lat',
    'start_lng',
    'city',
    'state',
    'country',
    'created_at',
    'updated_at',
    'private',
    'fetched_at',
]

TABLE_SCHEMA = [
    {'name': 'id', 'type': 'INTEGER'},
    {'name': 'name', 'type': 'STRING'},
    {'name': 'description', 'type': 'STRING'},
    {'name': 'type', 'type': 'INTEGER'},
    {'name': 'distance', 'type': 'FLOAT'},
    {'name': 'elevation_gain', 'type': 'FLOAT'},
    {'name': 'polyline', 'type': 'STRING'},
    {'name': 'coords_json', 'type': 'STRING'},
    {'name': 'start_lat', 'type': 'FLOAT'},
    {'name': 'start_lng', 'type': 'FLOAT'},
    {'name': 'city', 'type': 'STRING'},
    {'name': 'state', 'type': 'STRING'},
    {'name': 'country', 'type': 'STRING'},
    {'name': 'created_at', 'type': 'TIMESTAMP'},
    {'name': 'updated_at', 'type': 'TIMESTAMP'},
    {'name': 'private', 'type': 'BOOLEAN'},
    {'name': 'fetched_at', 'type': 'TIMESTAMP'},
]

_geo_cache = {}
_last_geocode_ts = 0.0


def parse_arguments():
  """Parse command-line arguments."""
  parser = argparse.ArgumentParser(
      description='Fetch Strava routes and load into BigQuery.'
  )
  parser.add_argument(
      '-n',
      '--num-routes',
      type=int,
      default=100,
      help='Maximum number of routes to fetch (default: 100)',
  )
  return parser.parse_args()


def fetch_athlete_id(token):
  """Fetch the authenticated athlete's ID."""
  response = requests.get(
      f'{STRAVA_API_BASE}/athlete', headers={'Authorization': f'Bearer {token}'}
  )
  response.raise_for_status()
  return response.json()['id']


def fetch_routes(token, athlete_id, num_routes=100):
  """Paginate through the athlete's saved routes."""
  routes = []
  page = 1
  headers = {'Authorization': f'Bearer {token}'}
  while len(routes) < num_routes:
    remaining = num_routes - len(routes)
    per_page = min(ROUTES_PER_PAGE, remaining)
    response = requests.get(
        f'{STRAVA_API_BASE}/athletes/{athlete_id}/routes',
        headers=headers,
        params={'page': page, 'per_page': per_page},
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


def reverse_geocode(lat, lng):
  """Reverse-geocode a coordinate via Nominatim (throttled to ~1 req/s)."""
  global _last_geocode_ts
  if lat is None or lng is None:
    return None, None, None

  key = (round(lat, 4), round(lng, 4))
  if key in _geo_cache:
    return _geo_cache[key]

  elapsed = time.time() - _last_geocode_ts
  if elapsed < REVERSE_GEOCODE_MIN_INTERVAL_S:
    time.sleep(REVERSE_GEOCODE_MIN_INTERVAL_S - elapsed)

  try:
    response = requests.get(
        NOMINATIM_REVERSE_URL,
        params={
            'lat': lat,
            'lon': lng,
            'format': 'jsonv2',
            'zoom': 10,
            'addressdetails': 1,
        },
        headers=NOMINATIM_HEADERS,
        timeout=10,
    )
    response.raise_for_status()
    address = response.json().get('address', {})
    result = (
        address.get('city') or address.get('town') or address.get('village'),
        address.get('state'),
        address.get('country'),
    )
  except (requests.RequestException, ValueError):
    result = (None, None, None)

  _last_geocode_ts = time.time()
  _geo_cache[key] = result
  return result


def transform_routes(routes_raw, selected_columns):
  """Transform raw route JSON into a cleaned DataFrame matching schema."""
  fetched_at = pd.Timestamp.now('UTC')
  data = []
  for route in routes_raw:
    polyline_str = (route.get('map') or {}).get('summary_polyline') or None
    points = decode_route_points(polyline_str)
    start_lat = points[0][0] if points else None
    start_lng = points[0][1] if points else None
    coords_json = (
        json.dumps([[round(lat, 6), round(lng, 6)] for lat, lng in points])
        if points
        else None
    )
    city, state, country = reverse_geocode(start_lat, start_lng)

    row = {
        'id': route.get('id'),
        'name': route.get('name'),
        'description': route.get('description'),
        'type': route.get('type'),
        'distance': route.get('distance'),
        'elevation_gain': route.get('elevation_gain'),
        'polyline': polyline_str,
        'coords_json': coords_json,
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
    }
    data.append([row[col] for col in selected_columns])

  return pd.DataFrame(data, columns=selected_columns)


def load_to_bigquery(
    df, project_id=PROJECT_ID, table=DESTINATION_TABLE, schema=TABLE_SCHEMA
):
  """Append DataFrame records to the target BigQuery table."""
  print(f'Loading {len(df)} routes to BigQuery ({table})...')
  gbq.to_gbq(
      df,
      destination_table=table,
      project_id=project_id,
      table_schema=schema,
      if_exists='append',
  )
  print(f'Successfully loaded {len(df)} routes to BigQuery.')


def main():
  args = parse_arguments()
  token = get_valid_token()
  athlete_id = fetch_athlete_id(token)
  routes_raw = fetch_routes(token, athlete_id, num_routes=args.num_routes)

  if not routes_raw:
    print('No routes returned.')
    return

  df = transform_routes(routes_raw, MY_COLS)
  load_to_bigquery(df)


if __name__ == '__main__':
  main()
