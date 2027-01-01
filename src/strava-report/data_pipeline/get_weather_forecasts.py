#!/usr/bin/env python3
"""Fetch weather forecasts from Open-Meteo for all routes and land into BigQuery.

For each route, splits into ~10km segments by accumulated distance along
coords_json, samples the midpoint of each segment, batches by location cell
(~0.1 degree grid), fetches hourly forecast from Open-Meteo, and appends
to raw_hourly_forecast with a variable segment_index (0 to N per route).

Segment count varies by route length. Foundation for time-aware route
scoring (issue #50) and relative wind direction analysis (issue #70).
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
CELL_PRECISION = 1  # ~0.1 degree grid (~11km)
TIMEOUT_S = 30
SEGMENT_KM = 10.0  # Distance-based segmentation: one segment per ~10km

HOURLY_FIELDS = (
    'temperature_2m,precipitation,precipitation_probability,'
    'wind_speed_10m,wind_direction_10m,wind_gusts_10m,weather_code,is_day'
)

TABLE_SCHEMA = [
    {'name': 'route_id', 'type': 'STRING'},
    {'name': 'segment_index', 'type': 'INTEGER'},
    {'name': 'location_lat', 'type': 'FLOAT'},
    {'name': 'location_lon', 'type': 'FLOAT'},
    {'name': 'forecast_time', 'type': 'TIMESTAMP'},
    {'name': 'ingested_at', 'type': 'TIMESTAMP'},
    {'name': 'temp_c', 'type': 'FLOAT'},
    {'name': 'precip_mm', 'type': 'FLOAT'},
    {'name': 'precip_prob', 'type': 'INTEGER'},
    {'name': 'wind_kmh', 'type': 'FLOAT'},
    {'name': 'wind_direction', 'type': 'FLOAT'},
    {'name': 'gust_kmh', 'type': 'FLOAT'},
    {'name': 'weather_code', 'type': 'INTEGER'},
    {'name': 'is_day', 'type': 'INTEGER'},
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


def haversine_km(lat1, lon1, lat2, lon2):
    """Distance between two lat/lon points in km."""
    import math
    r = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (math.sin(dlat / 2) ** 2 +
         math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) *
         math.sin(dlon / 2) ** 2)
    return r * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def get_route_segment_points(row, segment_km=10.0):
    """Split route into segments of ~segment_km each by accumulated distance.

    Returns a list of (lat, lon) tuples — the midpoint of each segment,
    used as the weather sampling point. Segment count varies by route length:
    a 25km route gets 3 segments, a 100km route gets 10.

    Falls back to the start point as a single segment if coords_json
    is missing or too short.
    """
    coords_json = row.get('coords_json')
    if coords_json:
        try:
            coords = json.loads(coords_json)
            if len(coords) >= 2:
                coords = [(float(c[0]), float(c[1])) for c in coords]
                # Walk the route, accumulating distance, cutting at segment_km
                segments = []
                seg_start_idx = 0
                accumulated = 0.0
                for i in range(1, len(coords)):
                    d = haversine_km(*coords[i - 1], *coords[i])
                    accumulated += d
                    if accumulated >= segment_km:
                        # Midpoint of this segment for weather sampling
                        mid_idx = (seg_start_idx + i) // 2
                        segments.append(coords[mid_idx])
                        seg_start_idx = i
                        accumulated = 0.0
                # Last partial segment (if any distance remains)
                if seg_start_idx < len(coords) - 1:
                    mid_idx = (seg_start_idx + len(coords) - 1) // 2
                    segments.append(coords[mid_idx])
                if segments:
                    return segments
        except (json.JSONDecodeError, IndexError, TypeError, ValueError):
            pass

    # Fallback: use start point as a single segment
    start_lat = row.get('start_lat')
    start_lng = row.get('start_lng')
    if start_lat is not None and start_lng is not None:
        return [(float(start_lat), float(start_lng))]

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
        'timezone': 'UTC',
    }
    response = requests.get(OPEN_METEO_BASE, params=params, timeout=TIMEOUT_S)
    response.raise_for_status()
    return response.json()


def build_rows(segments, lat, lon, forecast_data, ingested_at):
    """Build BigQuery rows from Open-Meteo response.

    segments: list of dicts with route_id and segment_index.
    """
    hourly = forecast_data.get('hourly', {})
    times = hourly.get('time', [])
    temps = hourly.get('temperature_2m', [])
    precip = hourly.get('precipitation', [])
    precip_prob = hourly.get('precipitation_probability', [])
    wind = hourly.get('wind_speed_10m', [])
    wind_dir = hourly.get('wind_direction_10m', [])
    gusts = hourly.get('wind_gusts_10m', [])
    codes = hourly.get('weather_code', [])
    is_day = hourly.get('is_day', [])

    rows = []
    for i, time_str in enumerate(times):
        # Open-Meteo returns UTC time (timezone='UTC'); label as UTC timestamp
        forecast_time = datetime.fromisoformat(time_str).replace(
            tzinfo=timezone.utc
        )
        for seg in segments:
            rows.append({
                'route_id': seg['route_id'],
                'segment_index': seg['segment_index'],
                'location_lat': lat,
                'location_lon': lon,
                'forecast_time': forecast_time,
                'ingested_at': ingested_at,
                'temp_c': temps[i] if i < len(temps) else None,
                'precip_mm': precip[i] if i < len(precip) else None,
                'precip_prob': precip_prob[i] if i < len(precip_prob) else None,
                'wind_kmh': wind[i] if i < len(wind) else None,
                'wind_direction': wind_dir[i] if i < len(wind_dir) else None,
                'gust_kmh': gusts[i] if i < len(gusts) else None,
                'weather_code': codes[i] if i < len(codes) else None,
                'is_day': is_day[i] if i < len(is_day) else None,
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

    # Group (route, segment) pairs by location cell for batching.
    # Each route contributes one point per ~SEGMENT_KM km, each in its own cell.
    cell_segments = defaultdict(list)
    cell_coords = {}

    for _, row in routes_df.iterrows():
        points = get_route_segment_points(row, segment_km=SEGMENT_KM)
        if not points:
            continue
        route_id = row['route_key']
        for seg_idx, (lat, lon) in enumerate(points):
            cell = location_cell(lat, lon)
            cell_segments[cell].append({
                'route_id': route_id,
                'segment_index': seg_idx,
            })
            cell_coords[cell] = (lat, lon)

    print(f'Grouped into {len(cell_segments)} unique location cells '
          f'({sum(len(v) for v in cell_segments.values())} route-segments).')

    # Fetch weather for each cell
    all_rows = []
    ingested_at = datetime.now(timezone.utc)

    for i, (cell, segments) in enumerate(cell_segments.items(), 1):
        lat, lon = cell_coords[cell]
        print(f'[{i}/{len(cell_segments)}] Fetching {lat:.4f},{lon:.4f} '
              f'({len(segments)} route-segments)...')

        try:
            forecast = fetch_open_meteo(lat, lon)
            rows = build_rows(segments, lat, lon, forecast, ingested_at)
            all_rows.extend(rows)
        except requests.RequestException as e:
            print(f'  ERROR: {e}')
            continue

    print(f'Total rows to load: {len(all_rows)}')
    load_to_bigquery(all_rows, replace=args.replace)


if __name__ == '__main__':
    main()
