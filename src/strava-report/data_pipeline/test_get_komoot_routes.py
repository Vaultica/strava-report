#!/usr/bin/env python3
"""Tests for the Komoot planned-tours pipeline."""

import json
import unittest
from unittest.mock import patch

import pandas as pd
import polyline
import geocoding
import get_komoot_routes as app


def make_coords(lats_lngs, alt=None):
  return [
      {'lat': lat, 'lng': lng, 'alt': alt}
      for lat, lng in lats_lngs
  ]


class TestCredentials(unittest.TestCase):

  @patch.dict('os.environ', {
      'KOMOOT_EMAIL': 'a@b.c',
      'KOMOOT_PASSWORD': 'pw',
      'KOMOOT_USER_ID': '12345',
  }, clear=False)
  def test_credentials_from_env(self):
    self.assertEqual(
        app.get_credentials(),
        {'email': 'a@b.c', 'password': 'pw', 'user_id': '12345'},
    )

  @patch.dict('os.environ', {
      'KOMOOT_EMAIL': '',
      'KOMOOT_PASSWORD': '',
      'KOMOOT_USER_ID': '',
  }, clear=False)
  @patch('get_komoot_routes.get_secret', return_value={})
  def test_credentials_missing_raises(self, _mock_secret):
    with self.assertRaises(ValueError):
      app.get_credentials()


class TestFetchPlannedTours(unittest.TestCase):

  @patch('get_komoot_routes.requests_get_json')
  def test_pagination_until_exhausted(self, mock_get_json):
    mock_get_json.side_effect = [
        {'_embedded': {'tours': [{'id': i, 'type': 'tour_planned'} for i in range(100)]}},
        {'_embedded': {'tours': [{'id': 100, 'type': 'tour_planned'}, {'id': 101, 'type': 'tour_planned'}]}},
        {'_embedded': {'tours': []}},
    ]

    creds = {'email': 'e', 'password': 'p', 'user_id': '42'}
    tours = app.fetch_planned_tours(creds)

    self.assertEqual(len(tours), 102)
    self.assertEqual(mock_get_json.call_count, 3)
    first = mock_get_json.call_args_list[0]
    self.assertEqual(
        first.args[0],
        f'{app.KOMOOT_API_BASE}/users/42/tours/',
    )
    self.assertEqual(
        first.kwargs['params'],
        {'limit': 100, 'page': 1},
    )

  @patch('get_komoot_routes.requests_get_json')
  def test_num_tours_cap(self, mock_get_json):
    mock_get_json.return_value = {'_embedded': {'tours': [{'id': i, 'type': 'tour_planned'} for i in range(100)]}}

    creds = {'email': 'e', 'password': 'p', 'user_id': '42'}
    tours = app.fetch_planned_tours(creds, num_tours=20)

    self.assertEqual(len(tours), 20)
    self.assertEqual(mock_get_json.call_count, 1)

  @patch('get_komoot_routes.requests_get_json')
  def test_fetch_error_returns_partial(self, mock_get_json):
    mock_get_json.side_effect = [
        {'_embedded': {'tours': [{'id': 1, 'type': 'tour_planned'}]}},
        RuntimeError('boom'),
    ]

    creds = {'email': 'e', 'password': 'p', 'user_id': '42'}
    self.assertEqual(len(app.fetch_planned_tours(creds)), 1)


class TestFetchTourDetail(unittest.TestCase):

  @patch('get_komoot_routes.requests_get_json')
  def test_detail_with_embeds(self, mock_get_json):
    mock_get_json.return_value = {'id': 7, 'name': 'Tour', '_embedded': {}}

    creds = {'email': 'e', 'password': 'p', 'user_id': '42'}
    detail = app.fetch_tour_detail(creds, 7)

    self.assertEqual(detail['id'], 7)
    self.assertEqual(
        mock_get_json.call_args.kwargs['params'],
        {'_embedded': 'coordinates,way_types,surfaces'},
    )

  @patch('get_komoot_routes.requests_get_json')
  def test_region_locked_returns_empty(self, mock_get_json):
    import requests as requests_lib

    response = requests_lib.Response()
    response.status_code = 403
    mock_get_json.side_effect = requests_lib.HTTPError(response=response)

    creds = {'email': 'e', 'password': 'p', 'user_id': '42'}
    self.assertEqual(app.fetch_tour_detail(creds, 9), {})

  @patch('get_komoot_routes.requests_get_json')
  def test_other_error_returns_empty(self, mock_get_json):
    mock_get_json.side_effect = RuntimeError('boom')

    creds = {'email': 'e', 'password': 'p', 'user_id': '42'}
    self.assertEqual(app.fetch_tour_detail(creds, 9), {})


class TestTourCoordinates(unittest.TestCase):

  def test_coordinates_from_embedded(self):
    detail = {'_embedded': {'coordinates': {'items': make_coords(
        [(51.5, -0.1), (51.6, -0.2), (51.7, -0.3)], alt=100
    )}}}
    self.assertEqual(
        app.tour_coordinates(detail),
        [(51.5, -0.1), (51.6, -0.2), (51.7, -0.3)],
    )

  def test_coordinates_missing(self):
    self.assertEqual(app.tour_coordinates({}), [])


class TestSegmentLength(unittest.TestCase):

  def test_zero_length_segment(self):
    pts = [(51.5, -0.1), (51.5, -0.1), (51.5, -0.1)]
    self.assertEqual(app.segment_length_m(pts, 0, 2), 0.0)

  def test_segment_is_clamped_to_bounds(self):
    pts = [(51.5, -0.1), (51.6, -0.2)]
    # to=99 clamps to len-1; from beyond the end contributes nothing.
    self.assertGreater(app.segment_length_m(pts, 0, 99), 0)
    self.assertEqual(app.segment_length_m(pts, 50, 99), 0.0)


class TestSurfaceClassification(unittest.TestCase):

  def test_all_paved(self):
    pts = [(51.0, 0.0), (51.0, 0.1), (51.0, 0.2)]
    segments = [
        {'from': 0, 'to': 1, 'element': 'sb#asphalt'},
        {'from': 1, 'to': 2, 'element': 'sb#paved'},
    ]
    surface, pct = app.classify_surface_from_segments(pts, segments)
    self.assertEqual(surface, 'paved')
    self.assertEqual(pct, 0.0)

  def test_cobblestone_counts_as_unpaved(self):
    pts = [(51.0, 0.0), (51.0, 0.05), (51.0, 0.1), (51.0, 0.15)]
    segments = [
        {'from': 0, 'to': 1, 'element': 'sb#asphalt'},
        {'from': 1, 'to': 2, 'element': 'sb#cobblestone'},
        {'from': 2, 'to': 3, 'element': 'sb#paving_stones'},
    ]
    surface, pct = app.classify_surface_from_segments(pts, segments)
    # 2 of 3 legs unpaved -> ~66.7%
    self.assertAlmostEqual(pct, 66.7, places=1)
    self.assertEqual(surface, 'mixed')

  def test_majority_unpaved(self):
    pts = [
        (51.0, 0.0), (51.0, 0.05), (51.0, 0.1),
        (51.0, 0.15), (51.0, 0.2),
    ]
    segments = [
        {'from': 0, 'to': 3, 'element': 'sb#gravel'},
        {'from': 3, 'to': 4, 'element': 'sb#asphalt'},
    ]
    surface, pct = app.classify_surface_from_segments(pts, segments)
    # 3 of 4 legs gravel -> 75%
    self.assertGreaterEqual(pct, 70)
    self.assertEqual(surface, 'mostly_unpaved')

  def test_unknown_surface_dilutes(self):
    pts = [(51.0, 0.0), (51.0, 0.1), (51.0, 0.2)]
    segments = [
        {'from': 0, 'to': 1, 'element': 'sb#gravel'},
        {'from': 1, 'to': 2, 'element': 'sb#mystery_surface'},
    ]
    surface, pct = app.classify_surface_from_segments(pts, segments)
    self.assertEqual(pct, 50.0)
    self.assertEqual(surface, 'mixed')

  def test_no_points_or_segments(self):
    self.assertEqual(app.classify_surface_from_segments([], []), (None, None))
    pts = [(51.0, 0.0), (51.0, 0.1)]
    self.assertEqual(
        app.classify_surface_from_segments(pts, []), (None, None),
    )

  def test_zero_length_geometry(self):
    pts = [(51.0, 0.0), (51.0, 0.0)]
    segments = [{'from': 0, 'to': 1, 'element': 'sb#gravel'}]
    self.assertEqual(
        app.classify_surface_from_segments(pts, segments), (None, None),
    )


class TestPolylineEncoding(unittest.TestCase):

  def test_encode_round_trip(self):
    points = [(38.5, -120.2), (40.7, -120.95), (43.252, -126.453)]
    encoded = app.encode_polyline(points)
    self.assertEqual(
        polyline.decode(encoded),
        [(38.5, -120.2), (40.7, -120.95), (43.252, -126.453)],
    )

  def test_encode_empty(self):
    self.assertIsNone(app.encode_polyline([]))
    self.assertIsNone(app.encode_polyline(None))


class TestTransformTours(unittest.TestCase):

  def setUp(self):
    geocoding._geo_cache.clear()
    self.geocoder_patch = patch(
        'get_komoot_routes.reverse_geocode',
        return_value=('Crawley', 'England', 'United Kingdom'),
    )
    self.geocoder_patch.start()
    self.addCleanup(self.geocoder_patch.stop)

  def _detail(self, **overrides):
    detail = {
        'id': 3324424329,
        'name': '200 N°37 - MURAT SANS MURAT',
        'sport': 'racebike',
        'distance': 200000.0,
        'elevation_up': 1800.0,
        'date': '2026-07-01T08:00:00.000Z',
        'type': 'tour_planned',
        '_embedded': {
            'coordinates': {
                'items': make_coords(
                    [(51.0, 0.0), (51.0, 0.05), (51.0, 0.1)], alt=120
                )
            },
            'surfaces': {
                'items': [
                    {'from': 0, 'to': 1, 'element': 'sb#asphalt'},
                    {'from': 1, 'to': 2, 'element': 'sb#gravel'},
                ]
            },
            'way_types': {
                'items': [{'from': 0, 'to': 2, 'element': 'wt#street'}]
            },
        },
    }
    detail.update(overrides)
    return detail

  def test_transform_fields(self):
    df = app.transform_tours([self._detail()], app.MY_COLS)

    first = df.iloc[0]
    self.assertEqual(first['id'], '3324424329')
    self.assertEqual(first['source'], 'komoot')
    self.assertEqual(first['type'], 'racebike')
    self.assertEqual(first['distance'], 200000.0)
    self.assertEqual(first['elevation_gain'], 1800.0)
    self.assertEqual(first['city'], 'Crawley')
    self.assertEqual(first['country'], 'United Kingdom')
    self.assertTrue(first['private'])
    self.assertEqual(first['surface'], 'mixed')
    self.assertEqual(first['unpaved_pct'], 50.0)
    # Altitude stripped from the polyline payload.
    decoded = polyline.decode(first['polyline'])
    self.assertEqual(len(decoded), 3)
    self.assertTrue(all(len(p) == 2 for p in decoded))
    coords = json.loads(first['coords_json'])
    self.assertEqual(coords[0], [51.0, 0.0])
    self.assertEqual(json.loads(first['surfaces_json'])[0]['element'], 'sb#asphalt')
    self.assertEqual(json.loads(first['way_types_json'])[0]['element'], 'wt#street')
    self.assertTrue(pd.notna(first['updated_at']))

  def test_transform_without_coordinates(self):
    df = app.transform_tours([self._detail(_embedded={})], app.MY_COLS)

    first = df.iloc[0]
    self.assertTrue(pd.isna(first['coords_json']))
    self.assertIsNone(first['polyline'])
    self.assertIsNone(first['surface'])
    self.assertTrue(pd.isna(first['unpaved_pct']))


if __name__ == '__main__':
  unittest.main()
