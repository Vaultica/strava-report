#!/usr/bin/env python3

import argparse
import json
import math
import os
import time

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
  parser.add_argument(
      '--page',
      type=int,
      default=None,
      help='Specific page number to fetch (default: None, uses num_activities)',
  )
  parser.add_argument(
      '--per-page',
      type=int,
      default=50,
      help='Number of activities per page when using --page (default: 50)',
  )
  return parser.parse_args()


def fetch_activities(token, num_activities=None, activity_id=None, page=None, per_page=100):
  """Extract all historical activity data from the Strava REST API with automatic pagination and rate-limit handling."""
  headers = {'Authorization': f'Bearer {token}'}

  if activity_id:
    print(f'Fetching single activity {activity_id}...')
    url = f'https://www.strava.com/api/v3/activities/{activity_id}'
    response = requests.get(url, headers=headers)
    response.raise_for_status()
    return [response.json()]

  if page is not None:
    print(f'Fetching activities page {page} (per_page={per_page})...')
    url = 'https://www.strava.com/api/v3/athlete/activities'
    params = {'page': page, 'per_page': per_page}
    response = requests.get(url, headers=headers, params=params)
    response.raise_for_status()
    return response.json()

  print('Fetching all historical activities with automatic pagination...')
  activities = []
  current_page = 1
  fetch_per_page = 100

  while True:
    url = 'https://www.strava.com/api/v3/athlete/activities'
    params = {'page': current_page, 'per_page': fetch_per_page}
    
    try:
      response = requests.get(url, headers=headers, params=params)
      if response.status_code == 429:
        print('Rate limit hit (429). Sleeping for 60 seconds before retrying...')
        time.sleep(60)
        continue
      response.raise_for_status()
    except Exception as e:
      print(f'Error fetching page {current_page}: {e}')
      break

    page_data = response.json()
    if not page_data:
      print(f'Reached end of activities at page {current_page - 1}. Total fetched: {len(activities)}')
      break

    activities.extend(page_data)
    print(f'Fetched page {current_page} ({len(page_data)} activities). Total so far: {len(activities)}')
    
    # Optional cap if num_activities specified
    if num_activities and len(activities) >= num_activities:
      print(f'Reached requested cap of {num_activities} activities.')
      activities = activities[:num_activities]
      break

    current_page += 1
    time.sleep(1.5)  # Polite sleep between pages to avoid rate limits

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
      token,
      num_activities=args.num_activities,
      activity_id=args.activity_id,
      page=args.page,
      per_page=args.per_page,
  )

  if not raw_activities:
    print('No activities returned.')
    return

  df = transform_activities(raw_activities, MY_COLS, token=token)
  if_exists = 'replace' if args.replace else 'append'
  load_to_bigquery(df, if_exists=if_exists)


if __name__ == '__main__':
  main()
