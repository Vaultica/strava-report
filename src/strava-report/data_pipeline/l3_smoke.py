#!/usr/bin/env python3
"""L3 live smoke: stratified sample of routes with real Overpass/Nominatim calls.

Picks ~12 routes from strava_qa covering surface classes x sources,
runs live enrichment, reports results. Bounds API calls.
"""

import json
import os
import sys

import pandas as pd
from google.cloud import bigquery

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from geocoding import reverse_geocode
from surface_enrichment import enrich_route_surface

PROJECT_ID = 'secret-compass-181513'
DATASET = 'strava_qa'


def pick_sample():
  """Stratified sample: surface class x source, with/without coords, + rural."""
  client = bigquery.Client(project=PROJECT_ID)
  query = f"""
    SELECT source, id, surface, unpaved_pct, coords_json, start_lat, start_lng,
           city, country, fetched_at
    FROM (
      SELECT 'strava' as source, CAST(id AS STRING) as id, surface, unpaved_pct,
             coords_json, start_lat, start_lng, city, country, fetched_at
      FROM `{PROJECT_ID}.{DATASET}.new_routes`
      UNION ALL
      SELECT 'rwgps' as source, CAST(id AS STRING) as id, surface, unpaved_pct,
             coords_json, start_lat, start_lng, city, country, fetched_at
      FROM `{PROJECT_ID}.{DATASET}.rwgps_routes`
    )
    QUALIFY ROW_NUMBER() OVER (PARTITION BY source, id ORDER BY fetched_at DESC) = 1
  """
  df = client.query(query).to_dataframe()
  # Stratify: pick 1 per (source, surface) combination
  samples = []
  for (src, surf), group in df.groupby(['source', 'surface'], dropna=False):
    if len(group) > 0:
      samples.append(group.iloc[0].to_dict())
  # Also add NULL-surface and rural routes
  null_rows = df[df['surface'].isna()].head(2)
  samples.extend(null_rows.to_dict('records'))
  rural = df[df['country'] == 'France'].head(2)
  samples.extend(rural.to_dict('records'))

  return pd.DataFrame(samples).drop_duplicates(subset=['source', 'id'])


def main():
  sample = pick_sample()
  print(f'Sampling {len(sample)} routes for L3 smoke test...\n')

  results = []
  for _, row in sample.iterrows():
    rid = row['id']
    src = row['source']
    coords = row.get('coords_json')
    points = []
    if coords and not pd.isna(coords):
      points = [tuple(p) for p in json.loads(coords)]

    print(f'--- {src} route {rid} (surface={row.get("surface")}, pts={len(points)}) ---')

    # Location
    lat, lng = row.get('start_lat'), row.get('start_lng')
    city = None
    if pd.notna(lat) and pd.notna(lng):
      city, state, country = reverse_geocode(lat, lng)
      print(f'  geocode: {city}, {state}, {country}')
    else:
      print('  geocode: skipped (no coords)')

    # Surface
    new_surface = None
    if points:
      new_surface, unpaved = enrich_route_surface(points)
      print(f'  surface: {new_surface} (unpaved_pct={unpaved})')
    else:
      print('  surface: skipped (no coords)')

    results.append({
        'id': rid, 'source': src,
        'old_surface': row.get('surface'),
        'new_surface': new_surface,
        'city': city,
    })
    print()

  df_results = pd.DataFrame(results)
  print('=== Summary ===')
  print(df_results.to_string(index=False))
  non_null = df_results['new_surface'].notna().sum()
  print(f'\n{non_null}/{len(df_results)} routes got a non-null surface class.')


if __name__ == '__main__':
  main()
