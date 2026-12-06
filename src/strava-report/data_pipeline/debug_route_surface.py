#!/usr/bin/env python3
"""Explain how the OSM surface enrichment classified a route.

Fetches the route geometry from BigQuery, replays the exact enrichment steps
used at ingest time, and prints a per-point breakdown of which OSM way each
sample point was matched to. Use it to audit routes whose surface_class looks
wrong, e.g.:

  python debug_route_surface.py 123456
  python debug_route_surface.py 123456 --table secret-compass-181513.strava_qa.new_routes
  python debug_route_surface.py 123456 --verbose
"""

import argparse
import json
from collections import Counter

import requests
from google.cloud import bigquery

import surface_enrichment as se


DEFAULT_TABLE = 'secret-compass-181513.strava_qa.new_routes'


def parse_arguments():
  parser = argparse.ArgumentParser(
      description='Replay OSM surface enrichment for one route with debug output.'
  )
  parser.add_argument('route_id', help='Route id from the routes table')
  parser.add_argument(
      '--table',
      default=DEFAULT_TABLE,
      help=f'Landing table to read coords from (default: {DEFAULT_TABLE})',
  )
  parser.add_argument(
      '--verbose',
      action='store_true',
      help='Print every sample point match instead of a summary only',
  )
  return parser.parse_args()


def load_route_points(table, route_id):
  client = bigquery.Client()
  query = (
      'SELECT name, coords_json FROM `{}` '
      "WHERE CAST(id AS STRING) = @route_id "
      'ORDER BY fetched_at DESC LIMIT 1'
  ).format(table)
  job_config = bigquery.QueryJobConfig(
      query_parameters=[bigquery.ScalarQueryParameter('route_id', 'STRING', route_id)]
  )
  rows = list(client.query(query, job_config=job_config).result())
  if not rows:
    raise SystemExit(f'Route {route_id} not found in {table}')
  row = rows[0]
  if not row.coords_json:
    raise SystemExit(f'Route {route_id} ({row.name}) has no coords_json')
  return row.name, [tuple(pt) for pt in json.loads(row.coords_json)]


def main():
  args = parse_arguments()
  name, points = load_route_points(args.table, args.route_id)
  print(f'Route {args.route_id}: {name} ({len(points)} geometry points)')

  sample = se._downsample(points)
  print(f'Sampling {len(sample)} points for enrichment')

  try:
    ways = se._parse_ways(se._query_overpass(se._bbox(sample)))
  except requests.RequestException as exc:
    raise SystemExit(
        f'Overpass request failed after {se.OVERPASS_RETRIES} attempts across '
        f'{len(se.OVERPASS_URLS)} mirrors: {exc}\n'
        'The enrichment degrades to no surface data in this state. '
        'Set OVERPASS_URL to a comma-separated list of reachable mirrors, '
        'e.g. https://overpass.kumi.systems/api/interpreter'
    )
  print(f'Overpass returned {len(ways)} tagged highway ways in the route bbox')
  if not ways:
    print('No tagged ways -> enrichment degrades to (None, None), class stays unknown')
    return

  tag_counts = Counter(surface for surface, _ in ways)
  print('\nSurface tags present in bbox (way count):')
  for surface, count in tag_counts.most_common():
    kind = se.surface_kind(surface)
    print(f'  {surface:<24} {count:>4}  ({kind or "unknown"})')

  grid = se._build_vertex_grid(ways)
  matched = []
  unpaved_points = []
  for idx, (lat, lng) in enumerate(sample):
    way_idx = se._nearest_way_index(lat, lng, grid, se.MATCH_TOLERANCE_M)
    if way_idx is None:
      matched.append(None)
      continue
    surface = ways[way_idx][0]
    matched.append(surface)
    if se.surface_kind(surface) == 'unpaved':
      unpaved_points.append((idx, lat, lng, surface))

  attributed = sum(1 for m in matched if m is not None)
  unpaved_count = len(unpaved_points)
  matched_tags = Counter(m for m in matched if m is not None)

  print(f'\nMatched {attributed}/{len(sample)} sample points '
        f'(needs >= {se.MIN_ATTRIBUTED_SHARE:.0%} to classify)')
  print('Surface tags the route points actually matched to:')
  for surface, count in matched_tags.most_common():
    kind = se.surface_kind(surface)
    print(f'  {surface:<24} {count:>4}  ({kind or "unknown"})')

  if attributed < len(sample) * se.MIN_ATTRIBUTED_SHARE:
    print('Below attribution threshold -> (None, None), class stays unknown')
    return

  unpaved_pct = round(100 * unpaved_count / attributed, 1)
  print(f'\nUnpaved share: {unpaved_count}/{attributed} = {unpaved_pct}%')
  print(f'Final classification: {se.surface_class_from_pct(unpaved_pct)}')

  if unpaved_points:
    print(f'\n{len(unpaved_points)} sample points matched to unpaved ways:')
    for idx, lat, lng, surface in unpaved_points[:40]:
      print(f'  point {idx:>3}  ({lat:.5f}, {lng:.5f})  surface={surface}')
    if len(unpaved_points) > 40:
      print(f'  ... and {len(unpaved_points) - 40} more')

  if args.verbose:
    print('\nAll sample points:')
    for idx, (lat, lng) in enumerate(sample):
      print(f'  point {idx:>3}  ({lat:.5f}, {lng:.5f})  '
            f'surface={matched[idx] or "no match within 25m"}')


if __name__ == '__main__':
  main()
