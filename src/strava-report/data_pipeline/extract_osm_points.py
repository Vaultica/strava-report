#!/usr/bin/env python3
"""One-time extract of named OSM points into a clustered project table,
shared by the map POI overlay (PR #24) and the route-description
generator (#77).

Source is the frozen bigquery-public-data.geo_openstreetmap snapshot
(table planet_features_points). Like extract_osm_surface.py, the extract
lands in the US multi-region dataset strava_osm because the public dataset
only exists there; consumers pass route geometry as a query parameter
(see debug_route_surface_bq.py), so no cross-region replication is needed.

Run once from a machine with BigQuery write access:
    python extract_osm_points.py          # dry-run cost, then confirm
    python extract_osm_points.py --yes    # skip confirmation
"""

import argparse

from google.cloud import bigquery

from strava_auth import PROJECT_ID

# US multi-region: must match bigquery-public-data, not europe-west2.
EXTRACT_LOCATION = 'US'
DEFAULT_TABLE = 'strava_osm.osm_points'
# south, west, north, east — generous Europe rectangle
DEFAULT_BBOX = (34.0, -25.0, 72.0, 45.0)
COST_PER_TB_USD = 6.25

SOURCE_TABLE = ('bigquery-public-data.geo_openstreetmap.'
                'planet_features_points')

# (category, tag key, values) — first matching rule wins, in order.
# Superset of the PR #24 map chips (food/sleep/water/train) and the #77
# description features (town/col/lake/viewpoint/park).
CATEGORY_RULES = [
    ('food', 'amenity', ('restaurant', 'cafe', 'fast_food')),
    ('sleep', 'tourism', ('hotel', 'hostel', 'guest_house', 'alpine_hut',
                          'camp_site', 'caravan_site')),
    ('water', 'amenity', ('drinking_water',)),
    ('train', 'railway', ('station',)),
    ('town', 'place', ('city', 'town', 'village')),
    ('col', 'mountain_pass', ('yes',)),
    ('lake', 'natural', ('water', 'lake')),
    ('viewpoint', 'tourism', ('viewpoint',)),
    ('park', 'leisure', ('park',)),
]


def _tag_column(key):
  """Scalar subquery reading one tag value out of all_tags."""
  return (f"(SELECT t.value FROM UNNEST(all_tags) t "
          f"WHERE t.key = '{key}')")


def _condition(key, values):
  if len(values) == 1:
    return f"tag_{key} = '{values[0]}'"
  joined = ', '.join(f"'{v}'" for v in values)
  return f"tag_{key} IN ({joined})"


def build_select_sql():
  # tag_ prefix: bare key names like `natural` are reserved words.
  keys = ['name'] + list(dict.fromkeys(k for _, k, _ in CATEGORY_RULES))
  tag_columns = ',\n    '.join(
      f"{_tag_column(k)} AS tag_{k}" for k in keys)
  case_whens = '\n    '.join(
      f"WHEN {_condition(k, vs)} THEN '{cat}'"
      for cat, k, vs in CATEGORY_RULES)
  any_match = '\n    OR '.join(
      f"({_condition(k, vs)})" for _, k, vs in CATEGORY_RULES)
  return f"""WITH tagged AS (
  SELECT
    osm_id,
    geometry AS geog,
    {tag_columns}
  FROM `{SOURCE_TABLE}`
  WHERE ST_INTERSECTS(geometry, ST_GEOGFROMTEXT(@bounds))
)
SELECT
  osm_id,
  CASE
    {case_whens}
  END AS category,
  tag_name AS name,
  geog,
  CAST((FLOOR(ST_X(geog)) + 180) * 1000
       + (FLOOR(ST_Y(geog)) + 90) AS INT64) AS cell
FROM tagged
WHERE {any_match}"""


def build_ctas_sql(table):
  return (f"CREATE OR REPLACE TABLE `{PROJECT_ID}.{table}`\n"
          f"CLUSTER BY cell AS\n{build_select_sql()}")


def main():
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument('--table', default=DEFAULT_TABLE,
                      help='dataset.table to write (default: %(default)s)')
  parser.add_argument('--bbox', default=None,
                      help='south,west,north,east; default: Europe')
  parser.add_argument('--yes', action='store_true',
                      help='Skip the dry-run cost confirmation')
  args = parser.parse_args()

  south, west, north, east = (
      [float(v) for v in args.bbox.split(',')] if args.bbox else DEFAULT_BBOX)
  bounds = (
      f'POLYGON(({west} {south}, {east} {south}, {east} {north}, '
      f'{west} {north}, {west} {south}))'
  )

  dataset_id, table_id = args.table.split('.')
  client = bigquery.Client(project=PROJECT_ID)
  dataset = bigquery.Dataset(f'{PROJECT_ID}.{dataset_id}')
  dataset.location = EXTRACT_LOCATION
  client.create_dataset(dataset, exists_ok=True)

  parameters = [
      bigquery.ScalarQueryParameter('bounds', 'STRING', bounds),
  ]
  dry_run = client.query(
      build_select_sql(),
      location=EXTRACT_LOCATION,
      job_config=bigquery.QueryJobConfig(
          dry_run=True, use_query_cache=False, query_parameters=parameters),
  )
  print(f'Dry run: {dry_run.total_bytes_processed / 1e9:.1f} GB scanned '
        f'(~${dry_run.total_bytes_processed / 1e12 * COST_PER_TB_USD:.2f} '
        f'at ${COST_PER_TB_USD}/TB on-demand)')
  if not args.yes:
    answer = input('Run the extract? [y/N] ')
    if answer.strip().lower() != 'y':
      raise SystemExit('Aborted')

  job = client.query(
      build_ctas_sql(args.table),
      location=EXTRACT_LOCATION,
      job_config=bigquery.QueryJobConfig(query_parameters=parameters),
  )
  job.result()

  table = client.get_table(f'{PROJECT_ID}.{args.table}')
  print(f'{table.num_rows} points written to {args.table} '
        f'({table.num_bytes / 1e9:.1f} GB)')


if __name__ == '__main__':
  main()
