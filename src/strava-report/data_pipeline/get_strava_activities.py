#!/usr/bin/env python3

import argparse
import json
import math
import os

import pandas as pd
import pandas_gbq as gbq
import requests

from strava_auth import PROJECT_ID, get_secret, get_valid_token, save_secret_version

# --- CONFIGURATION & CONSTANTS ---
DESTINATION_TABLE = os.environ.get('BQ_DESTINATION_TABLE', 'strava.new_activities')

MY_COLS = [
    'id',
    'name',
    'average_speed',
    'average_heartrate',
    'average_watts',
    'distance',
    'elapsed_time',
    'total_elevation_gain',
    'type',
    'start_date_local',
    'kudos_count',
    'gear_id',
    'average_temp',
    'moving_time',
    'photo_count',
    'photos_json',
    'athlete_count',
    'comment_count',
    'description',
    'location_country',
    'timezone',
    'start_latlng',
    'map_polyline',
    'upload_id',
]

TABLE_SCHEMA = [
    {'name': 'id', 'type': 'INTEGER'},
    {'name': 'name', 'type': 'STRING'},
    {'name': 'average_speed', 'type': 'FLOAT'},
    {'name': 'average_heartrate', 'type': 'FLOAT'},
    {'name': 'average_watts', 'type': 'FLOAT'},
    {'name': 'distance', 'type': 'FLOAT'},
    {'name': 'elapsed_time', 'type': 'INTEGER'},
    {'name': 'total_elevation_gain', 'type': 'FLOAT'},
    {'name': 'type', 'type': 'STRING'},
    {'name': 'start_date_local', 'type': 'STRING'},
    {'name': 'kudos_count', 'type': 'INTEGER'},
    {'name': 'gear_id', 'type': 'STRING'},
    {'name': 'average_temp', 'type': 'FLOAT'},
    {'name': 'moving_time', 'type': 'INTEGER'},
    {'name': 'photo_count', 'type': 'INTEGER'},
    {'name': 'photos_json', 'type': 'STRING'},
    {'name': 'athlete_count', 'type': 'INTEGER'},
    {'name': 'comment_count', 'type': 'INTEGER'},
    {'name': 'description', 'type': 'STRING'},
    {'name': 'location_country', 'type': 'STRING'},
    {'name': 'timezone', 'type': 'STRING'},
    {'name': 'start_latlng', 'type': 'STRING'},
    {'name': 'map_polyline', 'type': 'STRING'},
    {'name': 'upload_id', 'type': 'INTEGER'},
]


def parse_arguments():
  """Parse command-line arguments."""
  parser = argparse.ArgumentParser(
      description='Fetch Strava activities and load into BigQuery.'
  )
  parser.add_argument(
      '-n',
      '--num-activities',
      type=int,
      default=30,
      help='Number of recent activities to fetch (default: 30)',
  )
  parser.add_argument(
      '-a',
      '--activity-id',
      type=int,
      default=None,
      help='Specific activity ID to fetch (overrides --num-activities)',
  )
  parser.add_argument(
      '--replace',
      action='store_true',
      help='Replace the destination table instead of appending',
  )
  return parser.parse_args()


def fetch_activities(token, num_activities=30, activity_id=None):
  """Extract activity data directly from the Strava REST API."""
  headers = {'Authorization': f'Bearer {token}'}

  if activity_id:
    print(f'Fetching single activity {activity_id}...')
    url = f'https://www.strava.com/api/v3/activities/{activity_id}'
    response = requests.get(url, headers=headers)
    response.raise_for_status()
    return [response.json()]

  print(f'Fetching the last {num_activities} activities...')
  activities = []
  page_size = 200
  pages_needed = math.ceil(num_activities / page_size)

  for page in range(1, pages_needed + 1):
    remaining = num_activities - len(activities)
    current_per_page = min(page_size, remaining)

    url = 'https://www.strava.com/api/v3/athlete/activities'
    params = {'page': page, 'per_page': current_per_page}
    response = requests.get(url, headers=headers, params=params)
    response.raise_for_status()

    page_data = response.json()
    if not page_data:
      break
    activities.extend(page_data)

  return activities


def fetch_activity_photos(token, activity_id):
  """Fetch photo URLs for a specific activity from Strava API."""
  if not token:
    return None
  headers = {'Authorization': f'Bearer {token}'}
  url = f'https://www.strava.com/api/v3/activities/{activity_id}/photos'
  try:
    response = requests.get(url, headers=headers, params={'size': 600})
    if response.status_code == 200:
      photos_data = response.json()
      urls = []
      for p in photos_data:
        p_urls = p.get('urls') or {}
        img_url = p_urls.get('600') or p_urls.get('100') or p.get('url')
        if img_url:
          urls.append(img_url)
      return json.dumps(urls) if urls else None
  except Exception as e:
    print(f'Warning: failed to fetch photos for activity {activity_id}: {e}')
  return None


def transform_activities(activities_raw, selected_columns, token=None):
  """Transform raw JSON response into a cleaned DataFrame matching schema."""
  data = []
  for activity in activities_raw:
    row = []
    activity_id = activity.get('id')
    photo_count = activity.get('photo_count', 0)
    for col in selected_columns:
      if col == 'map_polyline':
        map_obj = activity.get('map') or {}
        val = map_obj.get('polyline') or map_obj.get('summary_polyline') or None
      elif col == 'photos_json':
        if token:
          val = fetch_activity_photos(token, activity_id)
        else:
          val = None
      else:
        val = activity.get(col, None)
        if col == 'start_latlng' and isinstance(val, list):
          val = ', '.join(map(str, val)) if val else None
      row.append(val)
    data.append(row)

  return pd.DataFrame(data, columns=selected_columns)


def load_to_bigquery(
    df, project_id=PROJECT_ID, table=DESTINATION_TABLE, schema=TABLE_SCHEMA, if_exists='append'
):
  """Load DataFrame records to the target BigQuery table."""
  print(f'Loading {len(df)} activities to BigQuery ({table}) with if_exists={if_exists}...')
  gbq.to_gbq(
      df,
      destination_table=table,
      project_id=project_id,
      table_schema=schema,
      if_exists=if_exists,
  )
  print(f'Successfully loaded {len(df)} activities to BigQuery.')


def main():
  args = parse_arguments()
  token = get_valid_token()
  raw_activities = fetch_activities(
      token, num_activities=args.num_activities, activity_id=args.activity_id
  )

  if not raw_activities:
    print('No activities returned.')
    return

  df = transform_activities(raw_activities, MY_COLS, token=token)
  if_exists = 'replace' if args.replace else 'append'
  load_to_bigquery(df, if_exists=if_exists)


if __name__ == '__main__':
  main()
