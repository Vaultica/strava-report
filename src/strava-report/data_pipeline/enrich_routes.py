#!/usr/bin/env python3
"""Re-enrich routes from BigQuery-stored geometry, without calling the source APIs.

Reads the latest row per route, re-runs the chosen enrichment (location
reverse-geocode and/or surface Overpass) on the stored coordinates, and appends
only the rows whose values actually changed, stamped with a fresh fetched_at so
dbt's latest-fetch dedup makes them canonical. Because it never re-fetches
geometry, it cannot miss routes and spends no source API quota.

Surface re-enrichment is refused for komoot (its surface is native segment
data, not Overpass) and is fill-NULL-only for rwgps (never clobbers the
native-first surface). Only strava surface is fully recomputed.
"""

import argparse
import json
import os

import pandas as pd
import pandas_gbq as gbq
from google.cloud import bigquery

from geocoding import reverse_geocode
from strava_auth import PROJECT_ID
from surface_enrichment import enrich_route_surface

DATASET = os.environ.get('ROUTES_DATASET', 'strava')
SOURCE_TABLES = {
    'strava': f'{DATASET}.new_routes',
    'rwgps': f'{DATASET}.rwgps_routes',
    'komoot': f'{DATASET}.komoot_routes',
}
# Sources whose surface may be recomputed from geometry via Overpass.
SURFACE_SUPPORTED = {'strava', 'rwgps'}
# Sources whose existing surface may be overwritten (strava has no native surface).
# Others are fill-NULL-only so native surface is never clobbered.
SURFACE_OVERWRITE_OK = {'strava'}


def parse_arguments():
  parser = argparse.ArgumentParser(
      description='Re-enrich routes from BigQuery-stored geometry.'
  )
  parser.add_argument(
      '--source',
      default='all',
      help='Comma-separated sources (strava,rwgps,komoot) or all (default).',
  )
  parser.add_argument(
      '--type',
      default='both',
      choices=['location', 'surface', 'both'],
      help='Which enrichment to re-run (default: both).',
  )
  parser.add_argument(
      '--max-enrich',
      type=int,
      default=20,
      help='Cap on fresh Overpass surface calls per run (default: 20).',
  )
  return parser.parse_args()


def selected_sources(source_arg):
  if source_arg == 'all':
    return list(SOURCE_TABLES)
  sources = [s.strip() for s in source_arg.split(',') if s.strip()]
  for s in sources:
    if s not in SOURCE_TABLES:
      raise SystemExit(
          f"Unknown source: {s} (expected {', '.join(SOURCE_TABLES)} or all)"
      )
  return sources


def fetch_latest_rows(table, do_surface, do_location):
  """Latest row per route id that needs enrichment, with only needed columns.

  Filters to rows where surface IS NULL (for surface enrichment) or location
  fields are NULL (for location enrichment), after deduplicating by fetched_at.
  Only selects columns needed for enrichment to avoid reading large JSON fields.
  """
  columns = (
      'id, coords_json, surface, unpaved_pct, fetched_at, '
      'start_lat, start_lng, city, state, country'
  )
  filters = []
  if do_surface:
    filters.append('surface IS NULL')
  if do_location:
    filters.append('(city IS NULL OR state IS NULL OR country IS NULL)')
  # OR the filters: a row needs enrichment if EITHER surface OR location is missing
  where_clause = ' OR '.join(f'({f})' for f in filters) if filters else '1=1'
  query = f"""
      SELECT {columns} FROM (
        SELECT id, coords_json, surface, unpaved_pct, fetched_at,
               start_lat, start_lng, city, state, country,
               ROW_NUMBER() OVER (PARTITION BY id ORDER BY fetched_at DESC) as rn
        FROM `{PROJECT_ID}.{table}`
      )
      WHERE rn = 1 AND {where_clause}
  """
  return gbq.read_gbq(query, project_id=PROJECT_ID)


def append_rows(df, table):
  if df.empty:
    print(f'{table}: no changed rows to append.')
    return
  client = bigquery.Client(project=PROJECT_ID)
  schema = [
      {'name': f.name, 'type': f.field_type}
      for f in client.get_table(f'{PROJECT_ID}.{table}').schema
  ]
  gbq.to_gbq(df, table, project_id=PROJECT_ID, if_exists='append', table_schema=schema)
  print(f'{table}: appended {len(df)} re-enriched rows.')


def _norm(value):
  """Normalise a scalar for change comparison (NULL/NaN -> None, floats -> 1dp)."""
  if value is None or pd.isna(value):
    return None
  if isinstance(value, float):
    return round(value, 1)
  return value


def enrich_dataframe(df, do_location, do_surface, max_enrich, overwrite_surface):
  """Re-run the chosen enrichment on stored geometry; return (changed_rows, stats)."""
  fetched_at = pd.Timestamp.now('UTC')
  budget = max_enrich
  changed_idx = []
  surfaces_run = 0
  total = len(df)
  for i, (idx, row) in enumerate(df.iterrows()):
    changed = False
    if do_location:
      new_loc = reverse_geocode(row.get('start_lat'), row.get('start_lng'))
      old_loc = (row.get('city'), row.get('state'), row.get('country'))
      if tuple(_norm(v) for v in new_loc) != tuple(_norm(v) for v in old_loc):
        df.at[idx, 'city'], df.at[idx, 'state'], df.at[idx, 'country'] = new_loc
        changed = True
    if do_surface:
      has_surface = not pd.isna(row.get('surface'))
      if has_surface and not overwrite_surface:
        pass  # native-aware: never clobber an existing surface
      elif budget is not None and budget <= 0:
        pass  # deferred past the per-run cap
      else:
        coords = row.get('coords_json')
        points = []
        if coords is not None and not pd.isna(coords):
          points = [tuple(p) for p in json.loads(coords)]
        if points:
          new_surface, new_unpaved = enrich_route_surface(points)
          surfaces_run += 1
          if budget is not None:
            budget -= 1
          if (_norm(new_surface) != _norm(row.get('surface'))
              or _norm(new_unpaved) != _norm(row.get('unpaved_pct'))):
            df.at[idx, 'surface'] = new_surface
            df.at[idx, 'unpaved_pct'] = new_unpaved
            changed = True
    if changed:
      df.at[idx, 'fetched_at'] = fetched_at
      changed_idx.append(idx)
    if (i + 1) % 10 == 0 or i + 1 == total:
      print(f'  Row {i + 1}/{total} processed '
            f'({surfaces_run} surfaces run, {len(changed_idx)} changed).',
            flush=True)
  out = df.loc[changed_idx] if changed_idx else df.iloc[0:0]
  return out, {'surfaces_run': surfaces_run, 'changed': len(changed_idx)}


def enrich_source(source, do_location, do_surface, max_enrich):
  if do_surface and source not in SURFACE_SUPPORTED:
    raise SystemExit(
        f"'surface' re-enrichment is not supported for '{source}' (its surface is "
        f"native source data, not Overpass). To refresh it, run: sync --source {source}"
    )
  table = SOURCE_TABLES[source]
  print(f'{table}: fetching rows needing enrichment...', flush=True)
  df = fetch_latest_rows(table, do_surface, do_location)
  print(f'{table}: {len(df)} rows need enrichment.', flush=True)
  if df.empty:
    print(f'{table}: no rows found.')
    return
  out, stats = enrich_dataframe(
      df,
      do_location,
      do_surface,
      max_enrich,
      overwrite_surface=source in SURFACE_OVERWRITE_OK,
  )
  append_rows(out, table)
  print(
      f'{source}: {stats["changed"]} rows changed, '
      f'{stats["surfaces_run"]} surface enrichments run.'
  )


def main():
  args = parse_arguments()
  do_location = args.type in ('location', 'both')
  do_surface = args.type in ('surface', 'both')
  for source in selected_sources(args.source):
    enrich_source(source, do_location, do_surface, args.max_enrich)


if __name__ == '__main__':
  main()
