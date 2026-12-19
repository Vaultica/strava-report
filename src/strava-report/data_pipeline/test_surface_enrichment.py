#!/usr/bin/env python3

import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import requests

import surface_enrichment as app


class TestSurfaceKind(unittest.TestCase):

  def test_paved_values(self):
    for value in ('paved', 'asphalt', 'chipseal', 'concrete:plates',
                  'paving_stones', 'sett', 'cobblestone'):
      self.assertEqual(app.surface_kind(value), 'paved')

  def test_unpaved_values(self):
    for value in ('gravel', 'fine_gravel', 'dirt', 'ground', 'compacted',
                  'grass', 'sand', 'pebblestone'):
      self.assertEqual(app.surface_kind(value), 'unpaved')

  def test_unknown_values(self):
    self.assertIsNone(app.surface_kind(None))
    self.assertIsNone(app.surface_kind(''))
    self.assertIsNone(app.surface_kind('unknown'))
    self.assertIsNone(app.surface_kind('  '))


class TestSurfaceClassFromPct(unittest.TestCase):

  def test_thresholds(self):
    self.assertEqual(app.surface_class_from_pct(85), 'mostly_unpaved')
    self.assertEqual(app.surface_class_from_pct(70), 'mostly_unpaved')
    self.assertEqual(app.surface_class_from_pct(50), 'mixed')
    self.assertEqual(app.surface_class_from_pct(30), 'mixed')
    self.assertEqual(app.surface_class_from_pct(10), 'paved')
    self.assertEqual(app.surface_class_from_pct(0), 'paved')
    self.assertIsNone(app.surface_class_from_pct(None))


class TestHaversine(unittest.TestCase):

  def test_known_distance(self):
    # ~111 km per degree of latitude at the equator.
    dist = app.haversine_m((0.0, 0.0), (0.1, 0.0))
    self.assertAlmostEqual(dist, 11119, delta=50)

  def test_zero_distance(self):
    self.assertEqual(app.haversine_m((51.5, -0.1), (51.5, -0.1)), 0)


class TestDownsample(unittest.TestCase):

  def test_keeps_endpoints(self):
    points = [(float(i), 0.0) for i in range(1000)]
    sample = app._downsample(points, max_points=10)
    self.assertEqual(len(sample), 10)
    self.assertEqual(sample[0], points[0])
    self.assertEqual(sample[-1], points[-1])

  def test_short_route_untouched(self):
    points = [(51.0, 0.0), (51.1, 0.1), (51.2, 0.2)]
    self.assertEqual(app._downsample(points), points)


class TestParseWays(unittest.TestCase):

  def test_extracts_ways_with_surface(self):
    elements = [
        {
            'type': 'way',
            'tags': {'highway': 'track', 'surface': 'gravel'},
            'geometry': [
                {'lat': 51.0, 'lon': 0.0},
                {'lat': 51.001, 'lon': 0.001},
            ],
        },
        {'type': 'way', 'tags': {'highway': 'road'},
         'geometry': [{'lat': 52.0, 'lon': 1.0}]},
        {'type': 'node', 'tags': {'surface': 'gravel'}},
    ]
    ways = app._parse_ways(elements)
    self.assertEqual(len(ways), 1)
    self.assertEqual(ways[0][0], 'gravel')
    self.assertEqual(ways[0][1], [(51.0, 0.0), (51.001, 0.001)])


class TestNearestWayIndex(unittest.TestCase):

  def test_finds_way_within_tolerance(self):
    ways = [
        ('asphalt', [(51.0, 0.0), (51.0, 0.001)]),
        ('gravel', [(51.001, 0.0), (51.001, 0.001)]),
    ]
    grid = app._build_vertex_grid(ways)
    idx = app._nearest_way_index(51.0, 0.0002, grid, app.MATCH_TOLERANCE_M)
    self.assertEqual(idx, 0)

  def test_returns_none_when_no_way_nearby(self):
    ways = [('asphalt', [(51.0, 0.0), (51.0, 0.001)])]
    grid = app._build_vertex_grid(ways)
    idx = app._nearest_way_index(51.5, 0.5, grid, app.MATCH_TOLERANCE_M)
    self.assertIsNone(idx)


class TestEnrichRouteSurface(unittest.TestCase):

  def setUp(self):
    app._CELL_WAYS_CACHE.clear()

  def test_empty_points(self):
    self.assertEqual(app.enrich_route_surface(None), (None, None))
    self.assertEqual(app.enrich_route_surface([]), (None, None))
    self.assertEqual(app.enrich_route_surface([(51.0, 0.0)]), (None, None))

  @patch('surface_enrichment._query_overpass')
  def test_gravel_route(self, mock_query):
    # 2 km east-west line, matched against a gravel way along the same line.
    points = [(51.0, 0.0), (51.0, 0.018)]
    mock_query.return_value = [
        {
            'type': 'way',
            'tags': {'highway': 'track', 'surface': 'gravel'},
            'geometry': [
                {'lat': 51.0, 'lon': 0.0},
                {'lat': 51.0, 'lon': 0.018},
            ],
        },
    ]
    surface_class, unpaved_pct = app.enrich_route_surface(points)
    self.assertEqual(surface_class, 'mostly_unpaved')
    self.assertEqual(unpaved_pct, 100.0)

  @patch('surface_enrichment._query_overpass')
  def test_paved_route(self, mock_query):
    points = [(51.0, 0.0), (51.0, 0.018)]
    mock_query.return_value = [
        {
            'type': 'way',
            'tags': {'highway': 'road', 'surface': 'asphalt'},
            'geometry': [
                {'lat': 51.0, 'lon': 0.0},
                {'lat': 51.0, 'lon': 0.018},
            ],
        },
    ]
    surface_class, unpaved_pct = app.enrich_route_surface(points)
    self.assertEqual(surface_class, 'paved')
    self.assertEqual(unpaved_pct, 0.0)

  @patch('surface_enrichment._query_overpass')
  def test_sparse_osm_coverage_degrades(self, mock_query):
    # Way exists but is far from the route -> nothing attributable.
    points = [(51.0, 0.0), (51.0, 0.018)]
    mock_query.return_value = [
        {
            'type': 'way',
            'tags': {'highway': 'track', 'surface': 'gravel'},
            'geometry': [
                {'lat': 52.0, 'lon': 1.0},
                {'lat': 52.0, 'lon': 1.018},
            ],
        },
    ]
    self.assertEqual(app.enrich_route_surface(points), (None, None))

  @patch('surface_enrichment._query_overpass')
  def test_no_ways_degrades(self, mock_query):
    mock_query.return_value = []
    self.assertEqual(
        app.enrich_route_surface([(51.0, 0.0), (51.0, 0.018)]), (None, None)
    )

  @patch('surface_enrichment._query_overpass')
  def test_request_failure_degrades(self, mock_query):
    mock_query.side_effect = requests.RequestException('boom')
    self.assertEqual(
        app.enrich_route_surface([(51.0, 0.0), (51.0, 0.018)]), (None, None)
    )

  @patch('surface_enrichment.requests.get')
  def test_query_overpass_builds_bbox_query(self, mock_requests_get):
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.headers = {}
    mock_resp.json.return_value = {'elements': []}
    mock_requests_get.return_value = mock_resp

    elements = app._query_overpass((50.0, -1.0, 52.0, 1.0))

    self.assertEqual(elements, [])
    _, kwargs = mock_requests_get.call_args
    query = kwargs['params']['data']
    self.assertIn('way(50.000000,-1.000000,52.000000,1.000000)', query)
    self.assertIn('[highway][surface]', query)
    self.assertIn('out geom;', query)

  @patch('surface_enrichment.requests.get')
  def test_query_overpass_failure_raises(self, mock_requests_get):
    mock_requests_get.side_effect = requests.RequestException('boom')
    with self.assertRaises(requests.RequestException):
      app._query_overpass((50.0, -1.0, 52.0, 1.0))

  @patch('surface_enrichment.time.sleep')
  @patch('surface_enrichment.requests.get')
  def test_query_overpass_retries_on_429(self, mock_requests_get, mock_sleep):
    throttled = MagicMock()
    throttled.status_code = 429
    throttled.headers = {}
    throttled.raise_for_status.side_effect = requests.HTTPError('429')
    ok = MagicMock()
    ok.status_code = 200
    ok.headers = {}
    ok.json.return_value = {'elements': [{'type': 'way'}]}
    mock_requests_get.side_effect = [throttled, ok]
    app._last_overpass_ts = 0.0

    elements = app._query_overpass((50.0, -1.0, 52.0, 1.0))

    self.assertEqual(elements, [{'type': 'way'}])
    self.assertEqual(mock_requests_get.call_count, 2)
    mock_sleep.assert_called()

  @patch('surface_enrichment.time.sleep')
  @patch('surface_enrichment.requests.get')
  def test_query_overpass_gives_up_after_retries(self, mock_requests_get, mock_sleep):
    throttled = MagicMock()
    throttled.status_code = 429
    throttled.headers = {}
    throttled.raise_for_status.side_effect = requests.HTTPError('429')
    mock_requests_get.side_effect = [throttled] * app.OVERPASS_RETRIES
    app._last_overpass_ts = 0.0

    with self.assertRaises(requests.HTTPError):
      app._query_overpass((50.0, -1.0, 52.0, 1.0))

    self.assertEqual(mock_requests_get.call_count, app.OVERPASS_RETRIES)

  @patch('surface_enrichment.time.sleep')
  @patch('surface_enrichment.requests.get')
  def test_query_overpass_honours_retry_after_header(self, mock_requests_get, mock_sleep):
    throttled = MagicMock()
    throttled.status_code = 429
    throttled.headers = {'Retry-After': '30'}
    ok = MagicMock()
    ok.status_code = 200
    ok.headers = {}
    ok.json.return_value = {'elements': []}
    mock_requests_get.side_effect = [throttled, ok]
    app._last_overpass_ts = 0.0

    # Single mirror: the post-retry empty result is returned as-is.
    with patch.object(app, 'OVERPASS_URLS', ['https://a.test/api']):
      app._query_overpass((50.0, -1.0, 52.0, 1.0))

    mock_sleep.assert_any_call(30)

  @patch('surface_enrichment.time.sleep')
  @patch('surface_enrichment.requests.get')
  def test_query_overpass_rotates_mirrors(self, mock_requests_get, mock_sleep):
    throttled = MagicMock()
    throttled.status_code = 429
    throttled.headers = {}
    throttled.raise_for_status.side_effect = requests.HTTPError('429')
    ok = MagicMock()
    ok.status_code = 200
    ok.headers = {}
    # Non-empty result: an empty one would rotate again under the
    # multi-mirror empty-result policy.
    ok.json.return_value = {'elements': [{'type': 'way'}]}
    mock_requests_get.side_effect = [throttled, ok]
    app._last_overpass_ts = 0.0
    mirrors = ['https://a.test/api', 'https://b.test/api']

    with patch.object(app, 'OVERPASS_URLS', mirrors):
      app._query_overpass((50.0, -1.0, 52.0, 1.0))

    urls = [call.args[0] for call in mock_requests_get.call_args_list]
    self.assertEqual(urls, mirrors)

  @patch('surface_enrichment.time.sleep')
  @patch('surface_enrichment.requests.get')
  def test_query_overpass_rotates_on_ban_body(self, mock_requests_get, mock_sleep):
    # overpass-api.de returns HTTP 200 with an 'error' key for banned IPs;
    # that must rotate to the next mirror, not look like an empty result.
    banned = MagicMock()
    banned.status_code = 200
    banned.headers = {}
    banned.json.return_value = {'error': 'Your queries are permanently banned from overpass-api.de.'}
    ok = MagicMock()
    ok.status_code = 200
    ok.headers = {}
    ok.json.return_value = {'elements': [{'type': 'way'}]}
    mock_requests_get.side_effect = [banned, ok]
    app._last_overpass_ts = 0.0
    mirrors = ['https://a.test/api', 'https://b.test/api']

    with patch.object(app, 'OVERPASS_URLS', mirrors):
      elements = app._query_overpass((50.0, -1.0, 52.0, 1.0))

    urls = [call.args[0] for call in mock_requests_get.call_args_list]
    self.assertEqual(urls, mirrors)
    self.assertEqual(elements, [{'type': 'way'}])

  @patch('surface_enrichment.time.sleep')
  @patch('surface_enrichment.requests.get')
  def test_query_overpass_rotates_on_html_body(self, mock_requests_get, mock_sleep):
    # Broken mirrors serve HTTP 200 HTML error pages (e.g. during a DB
    # reload); that must rotate to the next mirror, not look like an empty
    # result.
    html = MagicMock()
    html.status_code = 200
    html.headers = {}
    html.json.side_effect = ValueError('Expecting value')
    ok = MagicMock()
    ok.status_code = 200
    ok.headers = {}
    ok.json.return_value = {'elements': [{'type': 'way'}]}
    mock_requests_get.side_effect = [html, ok]
    app._last_overpass_ts = 0.0
    mirrors = ['https://a.test/api', 'https://b.test/api']

    with patch.object(app, 'OVERPASS_URLS', mirrors):
      elements = app._query_overpass((50.0, -1.0, 52.0, 1.0))

    urls = [call.args[0] for call in mock_requests_get.call_args_list]
    self.assertEqual(urls, mirrors)
    self.assertEqual(elements, [{'type': 'way'}])

  @patch('surface_enrichment.time.sleep')
  @patch('surface_enrichment.requests.get')
  def test_query_overpass_rotates_on_empty_elements(self, mock_requests_get, mock_sleep):
    # A partially loaded mirror can answer valid JSON with zero elements;
    # with several mirrors configured that must rotate, not degrade.
    empty = MagicMock()
    empty.status_code = 200
    empty.headers = {}
    empty.json.return_value = {'elements': [], 'osm3s': {'timestamp_osm_base': '119092'}}
    ok = MagicMock()
    ok.status_code = 200
    ok.headers = {}
    ok.json.return_value = {'elements': [{'type': 'way'}]}
    mock_requests_get.side_effect = [empty, ok]
    app._last_overpass_ts = 0.0
    mirrors = ['https://a.test/api', 'https://b.test/api']

    with patch.object(app, 'OVERPASS_URLS', mirrors):
      elements = app._query_overpass((50.0, -1.0, 52.0, 1.0))

    urls = [call.args[0] for call in mock_requests_get.call_args_list]
    self.assertEqual(urls, mirrors)
    self.assertEqual(elements, [{'type': 'way'}])

  @patch('surface_enrichment.time.sleep')
  @patch('surface_enrichment.requests.get')
  def test_query_overpass_keeps_empty_result_for_single_mirror(
      self, mock_requests_get, mock_sleep):
    # With one mirror an empty result is legitimately empty: no retry, no
    # rotation, elements returned as-is.
    empty = MagicMock()
    empty.status_code = 200
    empty.headers = {}
    empty.json.return_value = {'elements': []}
    mock_requests_get.return_value = empty
    app._last_overpass_ts = 0.0

    with patch.object(app, 'OVERPASS_URLS', ['https://a.test/api']):
      elements = app._query_overpass((50.0, -1.0, 52.0, 1.0))

    self.assertEqual(mock_requests_get.call_count, 1)
    self.assertEqual(elements, [])

  @patch('surface_enrichment._query_overpass')
  @patch('surface_enrichment._cache_cell_ways')
  def test_fetch_ways_uses_cached_cells_without_query(
      self, mock_cache, mock_overpass):
    app._CELL_WAYS_CACHE[app._cell_id(51, -1)] = [('gravel', [(51.1, -0.4)])]

    ways = app._fetch_ways((51.1, -0.5, 51.2, -0.4))

    self.assertEqual(ways, [('gravel', [(51.1, -0.4)])])
    mock_cache.assert_not_called()
    mock_overpass.assert_not_called()

  @patch('surface_enrichment._query_overpass')
  @patch('surface_enrichment._cache_cell_ways')
  def test_fetch_ways_queries_only_missing_cells(
      self, mock_cache, mock_overpass):
    cached_cell = app._cell_id(51, -1)
    missing_cell = app._cell_id(52, -1)
    app._CELL_WAYS_CACHE[cached_cell] = [('paved', [(51.5, -0.5)])]

    def fake_cache(cells, client=None):
      for cell in cells:
        app._CELL_WAYS_CACHE[cell] = [('gravel', [(52.5, -0.5)])]

    mock_cache.side_effect = fake_cache

    ways = app._fetch_ways((51.9, -0.5, 52.1, -0.4))

    mock_cache.assert_called_once_with([missing_cell])
    self.assertIn(('paved', [(51.5, -0.5)]), ways)
    self.assertIn(('gravel', [(52.5, -0.5)]), ways)
    mock_overpass.assert_not_called()

  @patch('surface_enrichment._query_overpass')
  @patch('surface_enrichment._cache_cell_ways')
  def test_fetch_ways_falls_back_to_overpass_on_bq_error(
      self, mock_cache, mock_overpass):
    mock_cache.side_effect = RuntimeError('table not found')
    mock_overpass.return_value = [{
        'type': 'way',
        'tags': {'surface': 'gravel'},
        'geometry': [{'lat': 51.1, 'lon': -0.4}, {'lat': 51.2, 'lon': -0.3}],
    }]

    ways = app._fetch_ways((51.1, -0.5, 51.2, -0.4))

    self.assertEqual(
        ways, [('gravel', [(51.1, -0.4), (51.2, -0.3)])])
    mock_overpass.assert_called_once_with((51.1, -0.5, 51.2, -0.4))

  def test_cell_id_matches_extract_formula(self):
    # (floor(lng)+180)*1000 + (floor(lat)+90), matching extract_osm_surface.py.
    self.assertEqual(app._cell_id(51.14, -0.47), 179141)
    self.assertEqual(app._cell_id(-33.9, 151.2), (151 + 180) * 1000 + (-34 + 90))

  def test_bbox_cells_covers_bbox(self):
    # Small bbox entirely inside one degree cell.
    self.assertEqual(app._bbox_cells((51.1, -0.5, 51.2, -0.4)),
                     [app._cell_id(51, -1)])
    # Bbox spanning a cell boundary picks up both cells.
    cells = app._bbox_cells((51.9, -0.5, 52.1, -0.4))
    self.assertEqual(cells, [app._cell_id(51, -1), app._cell_id(52, -1)])

  def test_parse_wkt_linestring(self):
    wkt = 'LINESTRING(-0.47 51.14, -0.46 51.15)'
    self.assertEqual(app._parse_wkt_linestring(wkt),
                     [(51.14, -0.47), (51.15, -0.46)])
    self.assertEqual(app._parse_wkt_linestring(None), [])
    self.assertEqual(app._parse_wkt_linestring('POINT(1 2)'), [])

  def test_cache_cell_ways_groups_rows_and_caches_empty_cells(self):
    hit = app._cell_id(51, -1)
    miss = app._cell_id(52, -1)
    row = SimpleNamespace(
        cell=hit, surface='gravel',
        wkt='LINESTRING(-0.47 51.14, -0.46 51.15)')
    client = MagicMock()
    client.query.return_value.result.return_value = [row]

    app._cache_cell_ways([hit, miss], client=client)

    sql = client.query.call_args[0][0]
    self.assertIn(f'`{app.BQ_PROJECT_ID}.{app.OSM_SURFACE_TABLE}`', sql)
    self.assertIn(f'cell IN ({hit},{miss})', sql)
    self.assertEqual(
        app._CELL_WAYS_CACHE[hit],
        [('gravel', [(51.14, -0.47), (51.15, -0.46)])])
    # Cells with no ways are cached as empty so they are not re-queried.
    self.assertEqual(app._CELL_WAYS_CACHE[miss], [])

  def test_fetch_ways_evicts_oldest_beyond_cap_but_keeps_current_bbox(self):
    way = [('asphalt', [(51.0, 0.0), (51.1, 0.1)])]

    def fake_cache(missing):
      for c in missing:
        app._CELL_WAYS_CACHE[c] = list(way)

    cell_a = app._cell_id(51, 0)
    cell_b = app._cell_id(51, 1)
    cell_c = app._cell_id(52, 1)

    with patch('surface_enrichment._cache_cell_ways', side_effect=fake_cache):
      app._fetch_ways((51.1, 0.1, 51.2, 1.2))    # caches A, B
      self.assertEqual(set(app._CELL_WAYS_CACHE), {cell_a, cell_b})
      app._fetch_ways((51.1, 1.1, 52.2, 1.2))    # needs B, fetches C
      # A was evicted; B and C (this bbox's cells) survive.
      self.assertEqual(set(app._CELL_WAYS_CACHE), {cell_b, cell_c})
      # Third call over the same bbox must not re-query: both cells cached.
      with patch('surface_enrichment._cache_cell_ways') as mock_cache:
        app._fetch_ways((51.1, 1.1, 52.2, 1.2))
        mock_cache.assert_not_called()
    self.assertEqual(app._CELL_WAYS_CACHE[cell_b], way)


if __name__ == '__main__':
  unittest.main()
