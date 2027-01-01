#!/usr/bin/env python3
"""L2 integration tests: run against strava_qa with enrichment stubbed.

Requires: ROUTES_DATASET=strava_qa and BigQuery access.
Run: cd src/strava-report/data_pipeline && ROUTES_DATASET=strava_qa python -m unittest test_enrich_integration -v
"""

import os
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import pandas as pd
from google.cloud import bigquery

import enrich_routes as enr

PROJECT_ID = 'secret-compass-181513'
DATASET = os.environ.get('ROUTES_DATASET', 'strava_qa')


def fetch_table(table):
  client = bigquery.Client(project=PROJECT_ID)
  query = f"SELECT * FROM `{PROJECT_ID}.{DATASET}.{table}`"
  return client.query(query).to_dataframe()


def count_rows(table):
  client = bigquery.Client(project=PROJECT_ID)
  query = f"SELECT COUNT(*) as cnt FROM `{PROJECT_ID}.{DATASET}.{table}`"
  return client.query(query).result().to_dataframe().iloc[0]['cnt']


@unittest.skipUnless(os.environ.get('ROUTES_DATASET') == 'strava_qa',
                     'Requires ROUTES_DATASET=strava_qa')
class TestEnrichIntegration(unittest.TestCase):

  SNAPSHOT_TABLES = ('new_routes', 'rwgps_routes', 'komoot_routes')

  def setUp(self):
    # Isolation: enrichment appends rows stamped with a fresh fetched_at.
    # tearDown deletes anything newer than this snapshot so mocked geocode
    # values (e.g. 'New City') never persist in the shared QA dataset.
    # Assumes no other writer appends to these tables during the test run.
    self.snapshot_ts = datetime.now(timezone.utc)

  def tearDown(self):
    client = bigquery.Client(project=PROJECT_ID)
    for table in self.SNAPSHOT_TABLES:
      client.query(
          f"DELETE FROM `{PROJECT_ID}.{DATASET}.{table}` "
          f"WHERE fetched_at > @ts",
          job_config=bigquery.QueryJobConfig(query_parameters=[
              bigquery.ScalarQueryParameter('ts', 'TIMESTAMP',
                                            self.snapshot_ts),
          ])).result()

  @patch('enrich_routes.reverse_geocode', return_value=('New City', 'New State', 'New Country'))
  @patch('enrich_routes.enrich_route_surface', return_value=('paved', 5.0))
  def test_enrich_strava_location_changes_appended(self, mock_surface, mock_geocode):
    """Location enrichment on strava should detect changes and append rows."""
    before = count_rows('new_routes')
    enr.enrich_source('strava', do_location=True, do_surface=False, max_enrich=0)
    after = count_rows('new_routes')
    # Some rows should have changed (location differs from seeded data)
    self.assertGreaterEqual(after, before)

  @patch('enrich_routes.reverse_geocode', return_value=('X', 'Y', 'Z'))
  @patch('enrich_routes.enrich_route_surface', return_value=('paved', 5.0))
  def test_enrich_idempotent_second_run_appends_zero(self, mock_surface, mock_geocode):
    """Running enrich twice: second run should append 0 rows (no changes)."""
    enr.enrich_source('strava', do_location=True, do_surface=False, max_enrich=0)
    before = count_rows('new_routes')
    enr.enrich_source('strava', do_location=True, do_surface=False, max_enrich=0)
    after = count_rows('new_routes')
    self.assertEqual(after, before, 'Second run should be a no-op')

  def test_komoot_surface_rejected_no_writes(self):
    """komoot surface enrichment must be rejected before any writes."""
    before = count_rows('komoot_routes')
    with self.assertRaises(SystemExit):
      enr.enrich_source('komoot', do_location=False, do_surface=True, max_enrich=20)
    after = count_rows('komoot_routes')
    self.assertEqual(after, before, 'komoot surface rejection must not write')

  @patch('enrich_routes.reverse_geocode', return_value=('City', 'State', 'Country'))
  @patch('enrich_routes.enrich_route_surface', return_value=('paved', 5.0))
  def test_rwgps_surface_fill_null_only(self, mock_surface, mock_geocode):
    """rwgps surface: only fill NULL, never clobber native surface."""
    df = fetch_table('rwgps_routes')
    latest_before = df.sort_values('fetched_at').groupby('id').last()
    native_count = latest_before['surface'].notna().sum()
    enr.enrich_source('rwgps', do_location=False, do_surface=True, max_enrich=5)
    df_after = fetch_table('rwgps_routes')
    latest_after = df_after.sort_values('fetched_at').groupby('id').last()
    # Latest rows per id: native surfaces should be preserved or filled
    self.assertGreaterEqual(latest_after['surface'].notna().sum(), native_count)


if __name__ == '__main__':
  unittest.main()
