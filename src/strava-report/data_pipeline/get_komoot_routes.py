#!/usr/bin/env python3
"""Fetch planned tours from Komoot and load them into BigQuery.

Third route source alongside Strava and RideWithGPS. Komoot has no official
public API; this uses the unofficial v007 endpoint (api.komoot.de) with HTTP
Basic auth (account email + password). Credentials come from environment
variables or the `komoot_credentials` Secret Manager secret
(email / password / user_id) — never committed to the repository.

Per-tour detail responses embed coordinates (with altitude), per-segment
surfaces (`sb#*`) and way types (`wt#*`). The surface segments are converted
into the unified `surface` / `unpaved_pct` vocabulary with a distance-weighted
calculation over the coordinate index ranges, so dbt can treat Komoot rows
exactly like RWGPS rows.
"""

import argparse
import json
import os
import time

import pandas as pd
import pandas_gbq as gbq
import polyline
import requests

from elevation import sample_native
from geocoding import reverse_geocode
from strava_auth import PROJECT_ID, get_secret
from surface_enrichment import haversine_m, surface_class_from_pct

# --- CONFIGURATION & CONSTANTS ---
DATASET = os.environ.get('ROUTES_DATASET', 'strava')
DESTINATION_TABLE = f'{DATASET}.komoot_routes'

KOMOOT_API_BASE = 'https://api.komoot.de/v007'
TOURS_PER_PAGE = 100
FETCH_MIN_INTERVAL_S = 1.05
SECRET_NAME = 'komoot_credentials'

# Komoot surface values (element prefix `sb#`). User decision: cobblestone and
# paving_stones count as unpaved — they matter for a gravel bike. Concrete
# variants count as paved. Anything unrecognised falls into the unknown bucket
# and dilutes the percentage rather than being guessed.
KOMOOT_PAVED_SURFACES = frozenset({
    'asphalt',
    'paved',
    'concrete',
    'concrete:lanes',
    'concrete:plates',
    'chipseal',
})
KOMOOT_UNPAVED_SURFACES = frozenset({
    'gravel',
    'fine_gravel',
    'gravel:fine',
    'unpaved',
    'ground',
    'dirt',
    'sand',
    'cobblestone',
    'sett',
    'unhewn_cobblestone',
    'paving_stones',
    'pebblestone',
    'grass',
    'mud',
    'wood',
    'woodchips',
    'rock',
    'rocks',
})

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
    'surfaces_json',
    'way_types_json',
    'elevations_json',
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
    {'name': 'surfaces_json', 'type': 'STRING'},
    {'name': 'way_types_json', 'type': 'STRING'},
    {'name': 'elevations_json', 'type': 'STRING'},
]


def parse_arguments():
  """Parse command-line arguments."""
  parser = argparse.ArgumentParser(
      description='Fetch planned Komoot tours and load into BigQuery.'
  )
  parser.add_argument(
      '-n',
      '--num-tours',
      type=int,
      default=None,
      help='Maximum number of tours to fetch (default: all)',
  )
  parser.add_argument(
      '--replace',
      action='store_true',
      help='Replace the landing table instead of appending',
  )
  args, _ = parser.parse_known_args()
  return args


def get_credentials():
  """Load Komoot credentials from env vars or Secret Manager."""
  email = os.environ.get('KOMOOT_EMAIL')
  password = os.environ.get('KOMOOT_PASSWORD')
  user_id = os.environ.get('KOMOOT_USER_ID')
  if email and password and user_id:
    return {'email': email, 'password': password, 'user_id': str(user_id)}

  creds = get_secret(SECRET_NAME)
  if not creds.get('email') or not creds.get('password') or not creds.get('user_id'):
    raise ValueError(
        f'{SECRET_NAME} secret must contain email, password and user_id'
    )
  creds['user_id'] = str(creds['user_id'])
  return creds


def requests_get_json(url, auth=None, params=None):
  """GET a Komoot endpoint and return the parsed JSON body."""
  response = requests.get(url, auth=auth, params=params, timeout=30)
  response.raise_for_status()
  return response.json()


def fetch_planned_tours(credentials, num_tours=None):
  """Paginate through the account's planned tours (HAL list) until exhaustion."""
  tours = []
  page = 1
  auth = (credentials['email'], credentials['password'])
  while True:
    try:
      response = requests_get_json(
          f"{KOMOOT_API_BASE}/users/{credentials['user_id']}/tours/",
          auth=auth,
          # shortcut: the list endpoint's own type=tour_planned filter silently
          # drops most planned tours (returns 12 of 82); filter client-side
          # instead. When the last ~30 collection-stage tours are needed,
          # upgrade to the collections API.
          params={'limit': TOURS_PER_PAGE, 'page': page},
      )
    except Exception as e:
      print(f'Error fetching Komoot tours page {page}: {e}')
      break

    page_data = (
        response.get('_embedded', {}).get('tours')
        or response.get('tours')
        or []
    )
    page_data = [t for t in page_data if t.get('type') == 'tour_planned']
    if not page_data:
      print(f'Reached end of Komoot tours at page {page - 1}. Total fetched: {len(tours)}')
      break

    tours.extend(page_data)
    print(f'Fetched Komoot tours page {page} ({len(page_data)} tours). Total so far: {len(tours)}')

    if num_tours and len(tours) >= num_tours:
      tours = tours[:num_tours]
      break

    page += 1
    time.sleep(FETCH_MIN_INTERVAL_S)

  return tours


def fetch_tour_detail(credentials, tour_id):
  """Fetch the full tour record with embedded coordinates/surfaces/way types.

  Region-locked tours answer 403; they are skipped with a log line, like the
  enrichment degradation path elsewhere in this project.
  """
  auth = (credentials['email'], credentials['password'])
  try:
    return requests_get_json(
        f'{KOMOOT_API_BASE}/tours/{tour_id}',
        auth=auth,
        params={'_embedded': 'coordinates,way_types,surfaces'},
    )
  except requests.HTTPError as exc:
    status = exc.response.status_code if exc.response is not None else None
    if status == 403:
      print(f'Skipping locked Komoot tour {tour_id} (403 region lock).')
      return {}
    print(f'Error fetching Komoot tour detail {tour_id}: {exc}')
    return {}
  except Exception as exc:
    print(f'Error fetching Komoot tour detail {tour_id}: {exc}')
    return {}


def tour_coordinates(detail):
  """Extract [(lat, lng), ...] from the embedded coordinates payload."""
  items = (
      detail.get('_embedded', {}).get('coordinates', {}).get('items')
      or detail.get('coordinates', {}).get('items')
      or []
  )
  points = []
  for item in items:
    if isinstance(item, dict) and item.get('lat') is not None and item.get('lng') is not None:
      points.append((float(item['lat']), float(item['lng'])))
  return points


def tour_altitudes(detail):
  """Per-point native altitude aligned with tour_coordinates(), or None."""
  items = (
      detail.get('_embedded', {}).get('coordinates', {}).get('items')
      or detail.get('coordinates', {}).get('items')
      or []
  )
  # Same item filter as tour_coordinates() so the arrays stay index-aligned.
  alts = [
      item.get('alt') for item in items
      if isinstance(item, dict) and item.get('lat') is not None and item.get('lng') is not None
  ]
  if not alts or any(alt is None for alt in alts):
    return None
  return alts


def segment_length_m(points, frm, to):
  """Haversine length of the coordinate chain covering indexes [frm, to).

  `to` is exclusive per the Komoot segments contract; both ends are clamped
  to the available coordinates so malformed segments cannot crash a run.
  """
  n = len(points)
  start = max(0, int(frm))
  end = min(n - 1, int(to))
  length = 0.0
  for i in range(start, end):
    length += haversine_m(points[i], points[i + 1])
  return length


def classify_surface_from_segments(points, segments):
  """Distance-weighted (surface_class, unpaved_pct) from Komoot `sb#*` segments.

  Returns (None, None) when there is nothing measurable (no coordinates, no
  segments, or zero-length geometry) so dbt keeps the row unknown.
  """
  if not points or not segments:
    return (None, None)

  paved_m = 0.0
  unpaved_m = 0.0
  unknown_m = 0.0
  for segment in segments:
    if not isinstance(segment, dict):
      continue
    element = str(segment.get('element', ''))
    value = element.split('#', 1)[1] if '#' in element else element
    length = segment_length_m(points, segment.get('from', 0), segment.get('to', 0))
    if value in KOMOOT_PAVED_SURFACES:
      paved_m += length
    elif value in KOMOOT_UNPAVED_SURFACES:
      unpaved_m += length
    else:
      unknown_m += length

  total_m = paved_m + unpaved_m + unknown_m
  if total_m <= 0:
    return (None, None)

  unpaved_pct = round(100.0 * unpaved_m / total_m, 1)
  return (surface_class_from_pct(unpaved_pct), unpaved_pct)


def encode_polyline(points):
  """Google-encode a list of (lat, lng) tuples for the map preview."""
  if not points:
    return None
  try:
    return polyline.encode([(float(lat), float(lng)) for lat, lng in points], precision=5)
  except Exception as exc:
    print(f'Error encoding polyline: {exc}')
    return None


def transform_tours(details, selected_columns):
  """Transform raw Komoot tour JSON into a DataFrame matching the schema."""
  fetched_at = pd.Timestamp.now('UTC')
  data = []
  total = len(details)
  classified = 0
  for i, detail in enumerate(details):
    points = tour_coordinates(detail)
    start_lat = points[0][0] if points else detail.get('start_lat')
    start_lng = points[0][1] if points else detail.get('start_lng')
    coords_json = (
        json.dumps([[round(lat, 6), round(lng, 6)] for lat, lng in points])
        if points
        else None
    )
    polyline_str = encode_polyline(points)

    surfaces = (
        detail.get('_embedded', {}).get('surfaces', {}).get('items')
        or detail.get('surfaces', {}).get('items')
        or []
    )
    way_types = (
        detail.get('_embedded', {}).get('way_types', {}).get('items')
        or detail.get('way_types', {}).get('items')
        or []
    )
    surface, unpaved_pct = classify_surface_from_segments(points, surfaces)
    if surface is not None:
      classified += 1

    city, state, country = reverse_geocode(start_lat, start_lng)
    tour_date = pd.to_datetime(detail.get('date'), utc=True, errors='coerce')

    if (i + 1) % 10 == 0 or i + 1 == total:
      print(
          f'Tour {i + 1}/{total} processed ({classified} with surface data).',
          flush=True,
      )

    row = {
        'id': str(detail.get('id')),
        'name': detail.get('name'),
        'description': detail.get('description'),
        'type': detail.get('sport'),
        'surface': surface,
        'unpaved_pct': (
            float(unpaved_pct) if unpaved_pct is not None else None
        ),
        'distance': float(detail['distance']) if detail.get('distance') is not None else None,
        'elevation_gain': (
            float(detail['elevation_up'])
            if detail.get('elevation_up') is not None
            else None
        ),
        'polyline': polyline_str,
        'coords_json': coords_json,
        'start_lat': float(start_lat) if start_lat is not None else None,
        'start_lng': float(start_lng) if start_lng is not None else None,
        'city': city,
        'state': state,
        'country': country,
        'created_at': tour_date,
        'updated_at': tour_date,
        'private': True,
        'fetched_at': fetched_at,
        'source': 'komoot',
        'surfaces_json': json.dumps(surfaces) if surfaces else None,
        'way_types_json': json.dumps(way_types) if way_types else None,
        'elevations_json': sample_native(tour_altitudes(detail) or []),
    }
    data.append([row[col] for col in selected_columns])

  print(f'Surface classification: {classified}/{total} tours measured from Komoot segments.')
  return pd.DataFrame(data, columns=selected_columns)


def load_to_bigquery(
    df, project_id=PROJECT_ID, table=DESTINATION_TABLE, schema=TABLE_SCHEMA,
    replace=False
):
  """Append DataFrame records to the target BigQuery table, or replace it."""
  print(f'Loading {len(df)} Komoot tours to BigQuery ({table})...')
  gbq.to_gbq(
      df,
      destination_table=table,
      project_id=project_id,
      table_schema=schema,
      if_exists='replace' if replace else 'append',
  )
  print(f'Successfully loaded {len(df)} Komoot tours to BigQuery.')


def main():
  args = parse_arguments()

  try:
    credentials = get_credentials()
  except Exception as exc:
    print(f'Komoot credentials unavailable, skipping: {exc}')
    return

  tours = fetch_planned_tours(credentials, num_tours=args.num_tours)
  if not tours:
    print('No planned Komoot tours returned.')
    return

  # Planned tours carry no reliable "last edited" timestamp in the list
  # response, so every run re-fetches the details (~1s per tour, polite pace)
  # and appends; dbt keeps only the latest fetch per tour id.
  details = []
  total = len(tours)
  for i, tour in enumerate(tours):
    tour_id = tour.get('id')
    detail = fetch_tour_detail(credentials, tour_id)
    if not detail:
      continue
    if not tour_coordinates(detail):
      print(f'Skipping tour {tour_id} (no coordinates available).')
      continue
    # Prefer the richer detail record, but keep any list-only fields.
    merged = dict(tour)
    merged.update(detail)
    details.append(merged)
    if (i + 1) % 10 == 0 or i + 1 == total:
      print(f'Details {i + 1}/{total} fetched.', flush=True)
    time.sleep(FETCH_MIN_INTERVAL_S)

  if not details:
    print('No Komoot tour details could be fetched.')
    return

  df = transform_tours(details, MY_COLS)
  load_to_bigquery(df, replace=args.replace)


if __name__ == '__main__':
  main()
