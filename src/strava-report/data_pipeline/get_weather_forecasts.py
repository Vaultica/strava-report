#!/usr/bin/env python3
"""Fetch weather forecasts from Open-Meteo for all routes and land into BigQuery.

For each route, determines a representative location (midpoint if >50km,
else start point), batches routes by location cell (~0.1 degree grid),
fetches hourly forecast from Open-Meteo, and appends to raw_hourly_forecast.
"""

import argparse
import json
import os
from collections import defaultdict
from datetime import datetime, timezone

import pandas as pd
import pandas_gbq as gbq
import requests
from google.cloud import bigquery

# --- CONFIGURATION ---
PROJECT_ID = 'secret-compass-181513'
DATASET = os.environ.get('ROUTES_DATASET', 'strava')
ROUTES_TABLE = f'{PROJECT_ID}.{DATASET}.routes_features'
DESTINATION_TABLE = f'{PROJECT_ID}.{DATASET}.raw_hourly_forecast'

OPEN_METEO_BASE = 'https://api.open-meteo.com/v1/forecast'
MIDPOINT_THRESHOLD_KM = 50.0
CELL_PRECISION = 1  # ~0.1 degree grid (~11km)
TIMEOUT_S = 30

HOURLY_FIELDS = (
    'temperature_2m,precipitation,precipitation_probability,'
    'wind_speed_10m,wind_gusts_10m,weather_code'
)

TABLE_SCHEMA = [
    {'name': 'route_id', 'type': 'STRING'},
    {'name': 'location_lat', 'type': 'FLOAT'},
    {'name': 'location_lon', 'type': 'FLOAT'},
    {'name': 'forecast_time', 'type': 'TIMESTAMP'},
    {'name': 'ingested_at', 'type': 'TIMESTAMP'},
    {'name': 'temp_c', 'type': 'FLOAT'},
    {'name': 'precip_mm', 'type': 'FLOAT'},
    {'name': 'precip_prob', 'type': 'INTEGER'},
    {'name': 'wind_kmh', 'type': 'FLOAT'},
    {'name': 'gust_kmh', 'type': 'FLOAT'},
    {'name': 'weather_code', 'type': 'INTEGER'},
]


def parse_arguments():
    parser = argparse.ArgumentParser(
        description='Fetch Open-Meteo forecasts for routes into BigQuery.'
    )
    parser.add_argument(
        '--replace',
        action='store_true',
        help='Replace the destination table instead of appending',
    )
    parser.add_argument(
        '--max-routes',
        type=int,
        default=0,
        help='Maximum routes to process (0 = all)',
    )
    return parser.parse_args()


def get_routes():
    """Fetch routes with their coordinates from BigQuery."""
    query = f"""
    SELECT
        route_key,
        id,
        name,
        source,
        distance_km,
        start_lat,
        start_lng,
        coords_json
    FROM `{ROUTES_TABLE}`
    WHERE coords_json IS NOT NULL
       OR (start_lat IS NOT NULL AND start_lng IS NOT NULL)
    """
    return gbq.read_gbq(query, project_id=PROJECT_ID)


def compute_midpoint(coords_json):
    """Compute midpoint from coords_json (array of [lat, lon] pairs)."""
    if not coords_json:
        return None
    try:
        coords = json.loads(coords_json)
        if len(coords) < 2:
            return None
        mid_idx = len(coords) // 2
        lat, lon = coords[mid_idx]
        return float(lat), float(lon)
    except (json.JSONDecodeError, IndexError, TypeError):
        return None


def get_route_location(row):
    """Determine the weather sampling location for a route."""
    distance_km = row.get('distance_km') or 0
    
    if distance_km > MIDPOINT_THRESHOLD_KM:
        midpoint = compute_midpoint(row.get('coords_json'))
        if midpoint:
            return midpoint
    
    # Fallback to start point
    start_lat = row.get('start_lat')
    start_lng = row.get('start_lng')
    if start_lat is not None and start_lng is not None:
        return float(start_lat), float(start_lng)
    
    return None


def location_cell(lat, lon):
    """Round to a grid cell for batching."""
    return (
        round(lat, CELL_PRECISION),
        round(lon, CELL_PRECISION),
    )


def fetch_open_meteo(lat, lon):
    """Fetch hourly forecast from Open-Meteo for a single location."""
    params = {
        'latitude': lat,
        'longitude': lon,
        'hourly': HOURLY_FIELDS,
        'forecast_days': 7,
        'timezone': 'auto',
    }
    response = requests.get(OPEN_METEO_BASE, params=params, timeout=TIMEOUT_S)
    response.raise_for_status()
    return response.json()


def build_rows(route_ids, lat, lon, forecast_data, ingested_at):
    """Build BigQuery rows from Open-Meteo response."""
    hourly = forecast_data.get('hourly', {})
    times = hourly.get('time', [])
    temps = hourly.get('temperature_2m', [])
    precip = hourly.get('precipitation', [])
    precip_prob = hourly.get('precipitation_probability', [])
    wind = hourly.get('wind_speed_10m', [])
    gusts = hourly.get('wind_gusts_10m', [])
    codes = hourly.get('weather_code', [])
    
    rows = []
    for i, time_str in enumerate(times):
        # Open-Meteo returns local time; convert to UTC timestamp
        forecast_time = datetime.fromisoformat(time_str).replace(
            tzinfo=timezone.utc
        )
        for route_id in route_ids:
            rows.append({
                'route_id': route_id,
                'location_lat': lat,
                'location_lon': lon,
                'forecast_time': forecast_time.isoformat(),
                'ingested_at': ingested_at.isoformat(),
                'temp_c': temps[i] if i < len(temps) else None,
                'precip_mm': precip[i] if i < len(precip) else None,
                'precip_prob': precip_prob[i] if i < len(precip_prob) else None,
                'wind_kmh': wind[i] if i < len(wind) else None,
                'gust_kmh': gusts[i] if i < len(gusts) else None,
                'weather_code': codes[i] if i < len(codes) else None,
            })
    return rows


def load_to_bigquery(rows, replace=False):
    """Load rows into BigQuery."""
    if not rows:
        print('No rows to load.')
        return
    
    df = pd.DataFrame(rows)
    client = bigquery.Client(project=PROJECT_ID)
    
    job_config = bigquery.LoadJobConfig(
        schema=TABLE_SCHEMA,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
            if replace else bigquery.WriteDisposition.WRITE_APPEND
        ),
    )
    
    job = client.load_table_from_dataframe(
        df, DESTINATION_TABLE, job_config=job_config
    )
    job.result()
    print(f'Loaded {len(rows)} rows into {DESTINATION_TABLE}')


def main():
    args = parse_arguments()
    
    print(f'Fetching routes from {ROUTES_TABLE}...')
    routes_df = get_routes()
    print(f'Found {len(routes_df)} routes with location data.')
    
    if args.max_routes > 0:
        routes_df = routes_df.head(args.max_routes)
        print(f'Limiting to {args.max_routes} routes.')
    
    # Group routes by location cell
    cell_routes = defaultdict(list)
    cell_coords = {}
    
    for _, row in routes_df.iterrows():
        location = get_route_location(row)
        if not location:
            continue
        lat, lon = location
        cell = location_cell(lat, lon)
        cell_routes[cell].append(row['route_key'])
        cell_coords[cell] = (lat, lon)
    
    print(f'Grouped into {len(cell_routes)} unique location cells.')
    
    # Fetch weather for each cell
    all_rows = []
    ingested_at = datetime.now(timezone.utc)
    
    for i, (cell, route_ids) in enumerate(cell_routes.items(), 1):
        lat, lon = cell_coords[cell]
        print(f'[{i}/{len(cell_routes)}] Fetching {lat:.4f},{lon:.4f} '
              f'({len(route_ids)} routes)...')
        
        try:
            forecast = fetch_open_meteo(lat, lon)
            rows = build_rows(route_ids, lat, lon, forecast, ingested_at)
            all_rows.extend(rows)
        except requests.RequestException as e:
            print(f'  ERROR: {e}')
            continue
    
    print(f'Total rows to load: {len(all_rows)}')
    load_to_bigquery(all_rows, replace=args.replace)


if __name__ == '__main__':
    main()
