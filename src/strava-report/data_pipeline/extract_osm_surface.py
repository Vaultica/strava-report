#!/usr/bin/env python3
"""One-time extract of OSM surface-tagged highway ways into a clustered
project table that surface_enrichment.py queries instead of Overpass.

Source is the frozen bigquery-public-data.geo_openstreetmap snapshot
(last refreshed 2022-11). The scan cost is ~99 GB (~$0.60) regardless of
the area extracted, so the default covers all of Europe.

The public dataset only exists in the US multi-region and a query cannot
span regions, so the extract lands in a dedicated US dataset (strava_osm),
not the europe-west2 `strava` dataset.

Run once from a machine with BigQuery write access:
    python extract_osm_surface.py
"""

import argparse

from google.cloud import bigquery

from strava_auth import PROJECT_ID

# US multi-region: must match bigquery-public-data, not europe-west2.
EXTRACT_LOCATION = 'US'
DEFAULT_TABLE = 'strava_osm.osm_surface_lines'
# south, west, north, east — generous Europe rectangle
DEFAULT_BBOX = (34.0, -25.0, 72.0, 45.0)

EXTRACT_SQL = """
CREATE OR REPLACE TABLE `{project}.{table}`
CLUSTER BY cell AS
SELECT
  osm_id,
  CAST((FLOOR(ST_X(ST_CENTROID(geometry))) + 180) * 1000
       + (FLOOR(ST_Y(ST_CENTROID(geometry))) + 90) AS INT64) AS cell,
  (SELECT t.value FROM UNNEST(all_tags) t WHERE t.key = 'surface') AS surface,
  (SELECT t.value FROM UNNEST(all_tags) t WHERE t.key = 'highway') AS highway,
  ST_ASEWKT(geometry) AS wkt
FROM `bigquery-public-data.geo_openstreetmap.planet_features_lines`
WHERE ST_INTERSECTS(geometry, ST_GEOGFROMTEXT(@bounds))
  AND EXISTS (SELECT 1 FROM UNNEST(all_tags) t WHERE t.key = 'surface')
  AND EXISTS (SELECT 1 FROM UNNEST(all_tags) t WHERE t.key = 'highway')
"""


def main():
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument('--table', default=DEFAULT_TABLE,
                      help='dataset.table to write (default: %(default)s)')
  parser.add_argument('--bbox', default=None,
                      help='south,west,north,east; default: Europe')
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

  job = client.query(
      EXTRACT_SQL.format(project=PROJECT_ID, table=args.table),
      location=EXTRACT_LOCATION,
      job_config=bigquery.QueryJobConfig(query_parameters=[
          bigquery.ScalarQueryParameter('bounds', 'STRING', bounds),
      ]),
  )
  job.result()

  table = client.get_table(f'{PROJECT_ID}.{args.table}')
  print(f'{table.num_rows} ways written to {args.table} '
        f'({table.num_bytes / 1e9:.1f} GB)')


if __name__ == '__main__':
  main()
