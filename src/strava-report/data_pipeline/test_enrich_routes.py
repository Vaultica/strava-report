#!/usr/bin/env python3

import json
import unittest
from unittest.mock import patch

import pandas as pd

import enrich_routes as enr

BASE = {
    'id': 1,
    'coords_json': json.dumps([[38.5, -120.2], [40.7, -120.95]]),
    'start_lat': 38.5,
    'start_lng': -120.2,
    'city': 'Old City',
    'state': 'Old State',
    'country': 'Old Country',
    'surface': 'paved',
    'unpaved_pct': 5.0,
    'fetched_at': pd.Timestamp('2026-12-11T00:00:00Z'),
}


class TestSelectedSources(unittest.TestCase):

  def test_all_returns_every_source(self):
    self.assertEqual(set(enr.selected_sources('all')), {'strava', 'rwgps', 'komoot'})

  def test_comma_separated_subset(self):
    self.assertEqual(enr.selected_sources('strava, rwgps'), ['strava', 'rwgps'])

  def test_unknown_source_raises(self):
    with self.assertRaises(SystemExit):
      enr.selected_sources('nope')


class TestProtectionMatrix(unittest.TestCase):

  @patch('enrich_routes.fetch_latest_rows')
  def test_komoot_surface_is_rejected_before_any_read(self, mock_fetch):
    with self.assertRaises(SystemExit):
      enr.enrich_source('komoot', do_location=False, do_surface=True, max_enrich=20)
    mock_fetch.assert_not_called()

  @patch('enrich_routes.append_rows')
  @patch('enrich_routes.fetch_latest_rows')
  def test_komoot_location_is_allowed(self, mock_fetch, mock_append):
    mock_fetch.return_value = pd.DataFrame([dict(BASE, id=7)])
    with patch('enrich_routes.reverse_geocode', return_value=('New', 'S', 'C')):
      enr.enrich_source('komoot', do_location=True, do_surface=False, max_enrich=20)
    mock_append.assert_called_once()


class TestEnrichDataframe(unittest.TestCase):

  def test_location_updates_only_changed_rows(self):
    df = pd.DataFrame([
        dict(BASE, id=1, start_lat=1.0, start_lng=1.0, city='Old', state='S', country='C'),
        dict(BASE, id=2, start_lat=2.0, start_lng=2.0, city='Same', state='S', country='C'),
    ])

    def fake_geo(lat, lng):
      return ('New' if lat == 1.0 else 'Same', 'S', 'C')

    with patch('enrich_routes.reverse_geocode', side_effect=fake_geo):
      out, stats = enr.enrich_dataframe(
          df, do_location=True, do_surface=False, max_enrich=20, overwrite_surface=True
      )

    self.assertEqual(stats['changed'], 1)
    self.assertEqual(list(out['id']), [1])
    self.assertEqual(out.iloc[0]['city'], 'New')
    self.assertGreater(out.iloc[0]['fetched_at'], pd.Timestamp('2026-12-11T00:00:00Z'))

  def test_surface_overwrite_recomputes_existing(self):
    df = pd.DataFrame([dict(BASE, id=1, surface='paved', unpaved_pct=5.0)])
    with patch('enrich_routes.enrich_route_surface', return_value=('mostly_unpaved', 82.0)):
      out, stats = enr.enrich_dataframe(
          df, do_location=False, do_surface=True, max_enrich=20, overwrite_surface=True
      )
    self.assertEqual(stats['changed'], 1)
    self.assertEqual(out.iloc[0]['surface'], 'mostly_unpaved')
    self.assertEqual(out.iloc[0]['unpaved_pct'], 82.0)

  def test_surface_fill_null_only_never_clobbers_existing(self):
    df = pd.DataFrame([dict(BASE, id=1, surface='paved', unpaved_pct=5.0)])
    with patch('enrich_routes.enrich_route_surface', return_value=('mostly_unpaved', 82.0)) as m:
      out, stats = enr.enrich_dataframe(
          df, do_location=False, do_surface=True, max_enrich=20, overwrite_surface=False
      )
    m.assert_not_called()
    self.assertEqual(stats['changed'], 0)
    self.assertTrue(out.empty)

  def test_surface_fills_null(self):
    df = pd.DataFrame([dict(BASE, id=1, surface=None, unpaved_pct=None)])
    with patch('enrich_routes.enrich_route_surface', return_value=('mixed', 40.0)):
      out, stats = enr.enrich_dataframe(
          df, do_location=False, do_surface=True, max_enrich=20, overwrite_surface=False
      )
    self.assertEqual(stats['changed'], 1)
    self.assertEqual(out.iloc[0]['surface'], 'mixed')

  def test_surface_noop_when_value_unchanged(self):
    df = pd.DataFrame([dict(BASE, id=1, surface='paved', unpaved_pct=5.0)])
    with patch('enrich_routes.enrich_route_surface', return_value=('paved', 5.0)):
      out, stats = enr.enrich_dataframe(
          df, do_location=False, do_surface=True, max_enrich=20, overwrite_surface=True
      )
    self.assertEqual(stats['changed'], 0)
    self.assertTrue(out.empty)

  def test_surface_parses_stored_coords(self):
    df = pd.DataFrame([dict(BASE, id=1, surface=None, unpaved_pct=None)])
    with patch('enrich_routes.enrich_route_surface', return_value=('paved', 0.0)) as m:
      enr.enrich_dataframe(
          df, do_location=False, do_surface=True, max_enrich=20, overwrite_surface=True
      )
    self.assertEqual(m.call_args[0][0], [(38.5, -120.2), (40.7, -120.95)])

  def test_surface_skips_missing_coords(self):
    df = pd.DataFrame([dict(BASE, id=1, coords_json=None, surface=None, unpaved_pct=None)])
    with patch('enrich_routes.enrich_route_surface') as m:
      out, stats = enr.enrich_dataframe(
          df, do_location=False, do_surface=True, max_enrich=20, overwrite_surface=True
      )
    m.assert_not_called()
    self.assertEqual(stats['changed'], 0)

  def test_max_enrich_defers_past_cap(self):
    df = pd.DataFrame([
        dict(BASE, id=1, surface=None, unpaved_pct=None),
        dict(BASE, id=2, surface=None, unpaved_pct=None),
        dict(BASE, id=3, surface=None, unpaved_pct=None),
    ])
    with patch('enrich_routes.enrich_route_surface', return_value=('mixed', 40.0)):
      out, stats = enr.enrich_dataframe(
          df, do_location=False, do_surface=True, max_enrich=2, overwrite_surface=True
      )
    self.assertEqual(stats['surfaces_run'], 2)
    self.assertEqual(stats['changed'], 2)
    self.assertEqual(len(out), 2)


if __name__ == '__main__':
  unittest.main()
