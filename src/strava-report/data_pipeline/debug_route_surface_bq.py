#!/usr/bin/env python3
"""Assess route surface classification using the BigQuery OSM public dataset.

Runs the same length-weighted logic as the `routes_surface` dbt model against
`bigquery-public-data.geo_openstreetmap.planet_features_lines`, without
touching Overpass. Useful when Overpass is unreachable and for measuring the
whole route library in one query.

Examples:

  python debug_route_surface_bq.py --all
  python debug_route_surface_bq.py 3219649971884733918
  python debug_route_surface_bq.py --all --limit 100 --out /tmp/surface.csv

The query scans the full public OSM table (it has no spatial pruning), so a
dry-run cost estimate is shown and confirmed before executing. The snapshot is
frozen (~2021), which is acceptable for surface tags.
"""

import argparse
import csv
import json

from google.cloud import bigquery

import surface_enrichment as se


DEFAULT_TABLE = 'secret-compass-181513.strava_qa.new_routes'
OSM_LINES_TABLE = 'bigquery-public-data.geo_openstreetmap.planet_features_lines'
MATCH_BUFFER_M = 20
MIN_COVERED_SHARE = 0.5
COST_PER_TB_USD = 6.25


def parse_arguments():
  parser = argparse.ArgumentParser(
      description='Classify routes from BigQuery OSM data (no Overpass).'
  )
  parser.add_argument(
      'route_id', nargs='?', default=None,
      help='Single route id to inspect in detail (omit with --all)',
  )
  parser.add_argument(
      '--all', action='store_true',
      help='Classify every route in the table in one query',
  )
  parser.add_argument(
      '--limit', type=int, default=None,
      help='Restrict --all to the first N routes',
  )
  parser.add_argument(
      '--table', default=DEFAULT_TABLE,
      help=f'Landing table to read coords from (default: {DEFAULT_TABLE})',
  )
  parser.add_argument('--out', default=None, help='Optional CSV output path')
  parser.add_argument(
      '--yes', action='store_true', help='Skip the dry-run cost confirmation'
  )
  return parser.parse_args()


def load_routes(table, route_id=None, limit=None):
  query = f"""
    SELECT CAST(id AS STRING) AS id, name, coords_json
    FROM `{table}`
    WHERE coords_json IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY CAST(id AS STRING) ORDER BY fetched_at DESC) = 1
  """
  if route_id:
    query += " AND CAST(id AS STRING) = @route_id"
  if limit:
    query += f" LIMIT {int(limit)}"
  job_config = bigquery.QueryJobConfig(query_parameters=[
      bigquery.ScalarQueryParameter('route_id', 'STRING', route_id or '')
  ])
  rows = list(bigquery.Client().query(query, job_config=job_config).result())
  routes = []
  for row in rows:
    points = [tuple(pt) for pt in json.loads(row.coords_json)]
    if len(points) < 2:
      continue
    linestring = ', '.join(f'{lng} {lat}' for lat, lng in points)
    routes.append({
        'id': row.id,
        'name': row.name,
        'coords': points,
        'wkt': f'LINESTRING({linestring})',
    })
  return routes


def paved_surface_sql():
  values = ', '.join(f"'{value}'" for value in sorted(se._PAVED_SURFACES))
  return f'({values})'


def build_query(routes):
  return """
    WITH routes AS (
      SELECT
        CAST(JSON_VALUE(r, '$.id') AS STRING) AS id,
        JSON_VALUE(r, '$.name') AS name,
        ST_GEOGFROMTEXT(JSON_VALUE(r, '$.wkt')) AS geog
      FROM UNNEST(JSON_EXTRACT_ARRAY(@routes_json)) AS r
    )
    , ways AS (
      SELECT
        (SELECT value FROM UNNEST(all_tags) WHERE key = 'surface') AS surface,
        geometry
      FROM `{osm_lines}`
      WHERE EXISTS (SELECT 1 FROM UNNEST(all_tags) WHERE key = 'highway')
        AND EXISTS (SELECT 1 FROM UNNEST(all_tags) WHERE key = 'surface')
    )
    , overlap AS (
      SELECT
        r.id,
        w.surface,
        ST_LENGTH(ST_INTERSECTION(w.geometry, ST_BUFFER(r.geog, {buffer}))) AS m
      FROM routes r
      JOIN ways w ON ST_DWITHIN(w.geometry, r.geog, {buffer})
    )
    SELECT
      id,
      any_value(r.name) AS name,
      SUM(o.m) AS matched_m,
      SUM(IF(o.surface IN {paved}, 0, o.m)) AS unpaved_m,
      ARRAY_AGG(STRUCT(o.surface, ROUND(o.m) AS meters) ORDER BY o.m DESC)
        AS surface_breakdown
    FROM overlap o
    JOIN routes r USING (id)
    GROUP BY id
    ORDER BY unpaved_m / NULLIF(SUM(o.m), 0) DESC
  """.format(
      osm_lines=OSM_LINES_TABLE,
      buffer=MATCH_BUFFER_M,
      paved=paved_surface_sql(),
  )


def classify(matched_m, unpaved_m, route_length_m):
  covered_share = matched_m / route_length_m if route_length_m else 0
  if matched_m <= 0 or covered_share < MIN_COVERED_SHARE:
    return None, None, covered_share
  unpaved_pct = round(100 * unpaved_m / matched_m, 1)
  return se.surface_class_from_pct(unpaved_pct), unpaved_pct, covered_share


def print_summary(results):
  print(f'\n{"id":>22}  {"class":<22} {"unpaved%":>9} {"covered%":>9}  name')
  for result in results:
    label = result['surface_class'] or 'insufficient coverage'
    unpaved = result['unpaved_pct']
    print(
        f'{result["id"]:>22}  {label:<22} '
        f'{unpaved if unpaved is not None else "-":>9} '
        f'{result["covered_share"] * 100:>8.0f}%  {result["name"]}'
    )


def main():
  args = parse_arguments()
  if not args.all and not args.route_id:
    raise SystemExit('Pass a route id, or use --all for the whole table')

  routes = load_routes(args.table, args.route_id, args.limit)
  if not routes:
    raise SystemExit('No routes with geometry found')
  print(f'Loaded {len(routes)} routes from {args.table}')

  query = build_query(routes)
  client = bigquery.Client()
  dry_run = client.query(
      query,
      job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False),
      location='US',
  )
  print(f'Dry run: {dry_run.total_bytes_processed / 1e9:.1f} GB scanned '
        f'(~${dry_run.total_bytes_processed / 1e12 * COST_PER_TB_USD:.2f} '
        f'at ${COST_PER_TB_USD}/TB on-demand)')

  if not args.yes:
    answer = input(
        f'Run the query? It scans the full OSM table once for all '
        f'{len(routes)} routes [y/N] '
    )
    if answer.strip().lower() != 'y':
      raise SystemExit('Aborted')

  job_config = bigquery.QueryJobConfig(query_parameters=[
      bigquery.ScalarQueryParameter('routes_json', 'STRING', json.dumps(
          [{'id': r['id'], 'name': r['name'], 'wkt': r['wkt']} for r in routes]
      ))
  ])
  rows = list(
      client.query(query, job_config=job_config, location='US').result()
  )

  results = []
  for row in rows:
    route = next(r for r in routes if r['id'] == row.id)
    length_m = sum(
        se.haversine_m(a, b) for a, b in zip(route['coords'], route['coords'][1:])
    )
    surface_class, unpaved_pct, covered = classify(
        row.matched_m, row.unpaved_m, length_m
    )
    results.append({
        'id': row.id,
        'name': row.name,
        'surface_class': surface_class,
        'unpaved_pct': unpaved_pct,
        'covered_share': round(covered, 3),
        'matched_km': round(row.matched_m / 1000, 1),
        'surface_breakdown': [
            {'surface': s['surface'], 'meters': float(s['meters'])}
            for s in row.surface_breakdown
        ],
    })

  print_summary(results)

  if args.out:
    with open(args.out, 'w', newline='') as handle:
      writer = csv.DictWriter(
          handle,
          fieldnames=['id', 'name', 'surface_class', 'unpaved_pct',
                      'covered_share', 'matched_km', 'surface_breakdown'],
      )
      writer.writeheader()
      for result in results:
        writer.writerow({
            **result,
            'surface_breakdown': json.dumps(result['surface_breakdown']),
        })
    print(f'\nWrote {len(results)} rows to {args.out}')

  gravel = [
      r for r in results if r['surface_class'] in ('mixed', 'mostly_unpaved')
  ]
  print(f'\n{len(gravel)}/{len(results)} routes classify as gravel '
        '(unpaved >= 30%) from OSM measured data')


if __name__ == '__main__':
  main()
