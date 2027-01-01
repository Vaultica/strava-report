#!/usr/bin/env python3
"""Tests for generate_descriptions.py (no BigQuery or Mistral access)."""

import unittest

import generate_descriptions as g


ROUTE = {
    'route_key': 'abc123',
    'name': 'Lake Paladru loop',
    'distance_km': 42.0,
    'elevation_gain': 800.0,
    'city': 'Voiron',
    'country': 'France',
    'surface_class': 'paved',
}


class TestHillyClass(unittest.TestCase):

  def test_thresholds(self):
    self.assertEqual(g.hilly_class(100, 42), 'flat')       # 2.4 m/km
    self.assertEqual(g.hilly_class(420, 42), 'rolling')    # 10 m/km
    self.assertEqual(g.hilly_class(800, 42), 'hilly')      # 19 m/km
    self.assertEqual(g.hilly_class(2000, 42), 'mountainous')  # 48 m/km

  def test_degenerate(self):
    self.assertIsNone(g.hilly_class(100, 0))
    self.assertIsNone(g.hilly_class(100, None))
    self.assertEqual(g.hilly_class(None, 42), 'flat')


class TestIsLoop(unittest.TestCase):

  def test_loop_and_point_to_point(self):
    loop = [[45.0, 5.0], [45.01, 5.01], [45.0, 5.0]]
    self.assertTrue(g.is_loop(loop))
    p2p = [[45.0, 5.0], [45.01, 5.01], [45.5, 5.5]]
    self.assertFalse(g.is_loop(p2p))
    self.assertFalse(g.is_loop([[45.0, 5.0]]))


class TestRouteWkt(unittest.TestCase):

  def test_format(self):
    self.assertEqual(g.route_wkt([[45.0, 5.0], [45.1, 5.1]]),
                     'LINESTRING(5.0 45.0, 5.1 45.1)')

  def test_sampling_cap(self):
    coords = [[45.0 + i * 0.0001, 5.0] for i in range(5000)]
    wkt = g.route_wkt(coords)
    self.assertLessEqual(wkt.count(','), g.MAX_WKT_POINTS)


class TestOrderByProgress(unittest.TestCase):

  def test_orders_along_route(self):
    # Straight east-west route along lat 45, lng 5.0 -> 5.1 (~7.8 km).
    coords = [[45.0, 5.0 + i * 0.001] for i in range(101)]
    pois = [
        {'name': 'Eastville', 'lat': 45.0, 'lng': 5.09, 'category': 'town'},
        {'name': 'Westtown', 'lat': 45.0, 'lng': 5.01, 'category': 'town'},
        {'name': 'Midham', 'lat': 45.0, 'lng': 5.05, 'category': 'town'},
    ]
    ordered = g.order_by_progress(coords, pois)
    self.assertEqual([p['name'] for p in ordered],
                     ['Westtown', 'Midham', 'Eastville'])
    self.assertLess(ordered[0]['progress_m'], ordered[1]['progress_m'])
    self.assertLess(ordered[1]['progress_m'], ordered[2]['progress_m'])

  def test_off_route_point_projects_to_nearest_segment(self):
    coords = [[45.0, 5.0], [45.0, 5.1]]
    pois = [{'name': 'North', 'lat': 45.01, 'lng': 5.05, 'category': 'town'}]
    ordered = g.order_by_progress(coords, pois)
    # Halfway along the route (~3.9 km), not at the start.
    self.assertGreater(ordered[0]['progress_m'], 3000)
    self.assertLess(ordered[0]['progress_m'], 5000)

  def test_degenerate_coords(self):
    pois = [{'name': 'X', 'lat': 45.0, 'lng': 5.0}]
    self.assertEqual(g.order_by_progress([[45.0, 5.0]], pois), pois)


class TestBuildMessages(unittest.TestCase):

  def test_metadata_and_rules_present(self):
    features = {
        'town': [{'name': 'Voiron'}, {'name': 'Paladru'}],
        'col': [{'name': 'Col des milles martyrs'}],
        'viewpoint': [], 'lake': [{'name': 'Lake Paladru'}], 'park': [],
    }
    messages = g.build_messages(ROUTE, 'hilly', True, features)
    self.assertEqual([m['role'] for m in messages], ['system', 'user'])
    system, user = messages[0]['content'], messages[1]['content']
    for example in g.STYLE_EXAMPLES:
      self.assertIn(example[:40], system)
    self.assertIn('Never invent', system)
    self.assertIn('Never add attributes not present in the data', system)
    self.assertIn('Name every col provided', system)
    self.assertIn('Mention at most 3 towns', system)
    self.assertIn('maximum 100 words', system)
    self.assertIn('Do not repeat raw numbers', system)
    self.assertIn('Voiron, Paladru', user)
    self.assertIn('Col des milles martyrs', user)
    self.assertIn('Lake Paladru', user)
    self.assertIn('loop', user)
    self.assertIn('hilly', user)

  def test_empty_features_say_none_recorded(self):
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    messages = g.build_messages(ROUTE, 'flat', False, features)
    self.assertIn('none recorded', messages[1]['content'])

  def test_nullable_fields_do_not_crash(self):
    sparse = {'route_key': 'x', 'name': None, 'distance_km': None,
              'elevation_gain': None, 'city': None, 'country': None,
              'surface_class': None}
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    messages = g.build_messages(sparse, None, False, features)
    self.assertIn('Unnamed route', messages[1]['content'])
    self.assertIn('Terrain: unknown', messages[1]['content'])

  def test_surface_underscores_humanized(self):
    route = dict(ROUTE, surface_class='mostly_paved')
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    messages = g.build_messages(route, 'hilly', True, features)
    self.assertIn('Surface: mostly paved', messages[1]['content'])

  def test_long_lists_evenly_spanned(self):
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    features['town'] = [{'name': f'Town{i}'} for i in range(12)]
    messages = g.build_messages(ROUTE, 'hilly', True, features)
    user = messages[1]['content']
    self.assertIn('Town0', user)
    self.assertIn('Town11', user)  # spans to the end, not just the start
    self.assertNotIn('Town1,', user)
    self.assertIn('(+8 more)', user)

  def test_pick_evenly_edge_cases(self):
    items = list(range(10))
    self.assertEqual(g.pick_evenly(items, None), items)
    self.assertEqual(g.pick_evenly(items, 20), items)
    self.assertEqual(g.pick_evenly(items, 1), [5])
    self.assertEqual(g.pick_evenly(items, 2), [0, 9])

  def test_cols_not_capped(self):
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    features['col'] = [{'name': f'Col{i}'} for i in range(12)]
    messages = g.build_messages(ROUTE, 'hilly', True, features)
    user = messages[1]['content']
    self.assertIn('Col11', user)
    self.assertNotIn('more)', user)

  def test_stops_in_prompt(self):
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    features['food'] = [{'name': 'Cafe du Commerce'}]
    features['water'] = [{'name': 'Fontaine de la Place'}]
    messages = g.build_messages(ROUTE, 'hilly', True, features)
    user = messages[1]['content']
    self.assertIn('Cafe du Commerce', user)
    self.assertIn('Fontaine de la Place', user)

  def test_stop_town_annotation_shown(self):
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    features['food'] = [{'name': 'Le Tertre', 'town': 'Le Barcarès'}]
    messages = g.build_messages(ROUTE, 'hilly', True, features)
    self.assertIn('Le Tertre (Le Barcarès)', messages[1]['content'])

  def test_null_city_omits_starting_clause(self):
    route = dict(ROUTE, city=None, country=None)
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    user = g.build_messages(route, 'hilly', True, features)[1]['content']
    self.assertNotIn('starting in', user)
    self.assertNotIn('unknown', user)

  def test_city_present_shows_starting_clause(self):
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    user = g.build_messages(ROUTE, 'hilly', True, features)[1]['content']
    self.assertIn('starting in Voiron, France', user)


class TestNearestTown(unittest.TestCase):

  def test_picks_closest_within_max(self):
    poi = {'name': 'Cafe', 'lat': 45.0, 'lng': 5.0}
    towns = [
        {'name': 'Far', 'lat': 45.5, 'lng': 5.0},      # ~55 km
        {'name': 'Near', 'lat': 45.01, 'lng': 5.0},    # ~1.1 km
    ]
    self.assertEqual(g.nearest_town(poi, towns), 'Near')

  def test_none_beyond_max_or_no_towns(self):
    poi = {'name': 'Cafe', 'lat': 45.0, 'lng': 5.0}
    far = [{'name': 'Far', 'lat': 46.0, 'lng': 5.0}]
    self.assertIsNone(g.nearest_town(poi, far))
    self.assertIsNone(g.nearest_town(poi, []))

  def test_viewpoints_and_parks_not_in_prompt(self):
    features = {c: [] for c in g.DESCRIPTION_CATEGORIES}
    features['town'] = [{'name': 'Voiron'}]
    messages = g.build_messages(ROUTE, 'hilly', True, features)
    self.assertNotIn('viewpoint', messages[1]['content'].lower())
    self.assertNotIn('park', messages[1]['content'].lower())


class TestFallbackDescription(unittest.TestCase):

  def test_uses_only_known_data(self):
    text = g.fallback_description(ROUTE, 'hilly', True)
    self.assertIn('42 km', text)
    self.assertIn('loop', text)
    self.assertIn('Voiron', text)
    self.assertIn('800 m', text)
    self.assertIn('paved', text)

  def test_minimal_route(self):
    minimal = {'distance_km': 10.0, 'elevation_gain': None, 'city': None,
               'surface_class': None}
    text = g.fallback_description(minimal, None, False)
    self.assertIn('10 km', text)
    self.assertIn('point-to-point', text)

  def test_null_distance(self):
    minimal = {'distance_km': None, 'elevation_gain': None, 'city': None,
               'surface_class': None}
    text = g.fallback_description(minimal, None, False)
    self.assertIn('point-to-point ride', text)


class TestCorridorSql(unittest.TestCase):

  def test_categories_and_buffer(self):
    self.assertIn('@buffer_m', g.CORRIDOR_SQL)
    self.assertIn('@route_wkt', g.CORRIDOR_SQL)
    sql = g.CORRIDOR_SQL.format(
        osm_table='t',
        categories=', '.join(f"'{c}'" for c in g.DESCRIPTION_CATEGORIES))
    for category in g.DESCRIPTION_CATEGORIES:
      self.assertIn(f"'{category}'", sql)


class TestWithinBuffer(unittest.TestCase):

  def test_filters_by_distance(self):
    pois = [
        {'name': 'OnRoute', 'dist_m': 40.0},
        {'name': 'Edge', 'dist_m': 150.0},
        {'name': 'Nearby', 'dist_m': 900.0},
        {'name': 'NoDist', 'dist_m': None},
    ]
    kept = g.within_buffer(pois, g.COL_BUFFER_M)
    self.assertEqual([p['name'] for p in kept], ['OnRoute', 'Edge'])


class TestLoggedRouteKeys(unittest.TestCase):

  def test_reads_jsonl_log(self):
    import tempfile
    from pathlib import Path
    with tempfile.TemporaryDirectory() as tmp:
      path = Path(tmp) / 'log.jsonl'
      path.write_text(
          '{"route_key": "a", "model": "m"}\n'
          '{"route_key": "b", "model": "fallback"}\n'
          '\n')
      self.assertEqual(g.logged_route_keys(path), {'a', 'b'})

  def test_missing_log(self):
    from pathlib import Path
    self.assertEqual(g.logged_route_keys(Path('/nonexistent/log.jsonl')),
                     set())


if __name__ == '__main__':
  unittest.main()
