#!/usr/bin/env python3
"""Tests for report/app.py helpers (no BigQuery access needed).

app.py instantiates a BigQuery client at import time, so the client is mocked
before the module is imported; ADC credentials are not required.
"""

import json
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).parent))

with patch('google.cloud.bigquery.Client', return_value=MagicMock()):
    import app as routes_app  # noqa: E402


class TestCompactSurfaces(unittest.TestCase):

  def test_none_and_empty(self):
    self.assertIsNone(routes_app.compact_surfaces(None))
    self.assertIsNone(routes_app.compact_surfaces(''))
    self.assertIsNone(routes_app.compact_surfaces('[]'))

  def test_invalid_json(self):
    self.assertIsNone(routes_app.compact_surfaces('not json'))
    self.assertIsNone(routes_app.compact_surfaces('{"a": 1}'))

  def test_strips_sb_prefix_and_merges_adjacent_same_surface(self):
    raw = json.dumps([
        {'from': 1, 'to': 1060, 'element': 'sb#asphalt'},
        {'from': 1060, 'to': 1072, 'element': 'sb#asphalt'},
        {'from': 1072, 'to': 1559, 'element': 'sb#paved'},
    ])
    self.assertEqual(
        json.loads(routes_app.compact_surfaces(raw)),
        [[1, 1072, 'asphalt'], [1072, 1559, 'paved']],
    )

  def test_distinct_surfaces_not_merged(self):
    raw = json.dumps([
        {'from': 0, 'to': 27, 'element': 'sb#asphalt'},
        {'from': 27, 'to': 51, 'element': 'sb#cobblestone'},
        {'from': 51, 'to': 62, 'element': 'sb#asphalt'},
    ])
    self.assertEqual(
        json.loads(routes_app.compact_surfaces(raw)),
        [[0, 27, 'asphalt'], [27, 51, 'cobblestone'], [51, 62, 'asphalt']],
    )

  def test_non_contiguous_same_surface_not_merged(self):
    raw = json.dumps([
        {'from': 0, 'to': 10, 'element': 'sb#gravel'},
        {'from': 20, 'to': 30, 'element': 'sb#gravel'},
    ])
    self.assertEqual(
        json.loads(routes_app.compact_surfaces(raw)),
        [[0, 10, 'gravel'], [20, 30, 'gravel']],
    )

  def test_already_compacted_form_is_idempotent(self):
    compact = routes_app.compact_surfaces(json.dumps(
        [[1, 1060, 'asphalt'], [1060, 1559, 'asphalt']]
    ))
    self.assertEqual(json.loads(compact), [[1, 1559, 'asphalt']])

  def test_skips_malformed_segments(self):
    raw = json.dumps([
        {'from': 0, 'to': 10, 'element': 'sb#gravel'},
        {'element': 'sb#asphalt'},                     # missing indexes
        {'from': 'x', 'to': 5, 'element': 'sb#gravel'},  # non-numeric
        [5, 15, 'dirt'],                               # already-compact entry
        'junk',
    ])
    self.assertEqual(
        json.loads(routes_app.compact_surfaces(raw)),
        [[0, 10, 'gravel'], [5, 15, 'dirt']],
    )


if __name__ == '__main__':
  unittest.main()
