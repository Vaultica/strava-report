#!/usr/bin/env python3
"""Tests for extract_osm_points.py (no BigQuery access needed)."""

import unittest

import extract_osm_points as x


def classify(tags):
  """Mirror of the generated SQL CASE: first matching rule wins."""
  for category, key, values in x.CATEGORY_RULES:
    if tags.get(key) in values:
      return category
  return None


class TestCategoryRules(unittest.TestCase):

  def test_map_chip_categories(self):
    self.assertEqual(classify({'amenity': 'cafe'}), 'food')
    self.assertEqual(classify({'amenity': 'restaurant'}), 'food')
    self.assertEqual(classify({'amenity': 'fast_food'}), 'food')
    self.assertEqual(classify({'tourism': 'hotel'}), 'sleep')
    self.assertEqual(classify({'tourism': 'alpine_hut'}), 'sleep')
    self.assertEqual(classify({'tourism': 'camp_site'}), 'sleep')
    self.assertEqual(classify({'amenity': 'drinking_water'}), 'water')
    self.assertEqual(classify({'railway': 'station'}), 'train')

  def test_description_categories(self):
    self.assertEqual(classify({'place': 'city'}), 'town')
    self.assertEqual(classify({'place': 'town'}), 'town')
    self.assertEqual(classify({'place': 'village'}), 'town')
    self.assertEqual(classify({'mountain_pass': 'yes'}), 'col')
    self.assertEqual(classify({'natural': 'water'}), 'lake')
    self.assertEqual(classify({'natural': 'lake'}), 'lake')
    self.assertEqual(classify({'tourism': 'viewpoint'}), 'viewpoint')
    self.assertEqual(classify({'leisure': 'park'}), 'park')

  def test_first_match_wins(self):
    self.assertEqual(
        classify({'amenity': 'cafe', 'tourism': 'viewpoint'}), 'food')
    self.assertEqual(
        classify({'place': 'town', 'leisure': 'park'}), 'town')

  def test_unmatched_tags(self):
    self.assertIsNone(classify({'amenity': 'bench'}))
    self.assertIsNone(classify({'natural': 'peak'}))
    self.assertIsNone(classify({}))


class TestSqlGeneration(unittest.TestCase):

  def test_all_rules_present_in_sql(self):
    sql = x.build_select_sql()
    for category, key, values in x.CATEGORY_RULES:
      self.assertIn(f"THEN '{category}'", sql)
      self.assertIn(f"tag_{key}", sql)
      for value in values:
        self.assertIn(f"'{value}'", sql)

  def test_name_and_geometry(self):
    sql = x.build_select_sql()
    self.assertIn("t.key = 'name'", sql)
    self.assertIn('geometry AS geog', sql)
    self.assertIn('tag_name AS name', sql)

  def test_cell_formula_matches_surface_extract(self):
    sql = x.build_select_sql()
    self.assertIn('FLOOR(ST_X(geog)) + 180', sql)
    self.assertIn('FLOOR(ST_Y(geog)) + 90', sql)

  def test_ctas_clusters_by_cell(self):
    sql = x.build_ctas_sql('strava_osm.osm_points')
    self.assertIn('CREATE OR REPLACE TABLE', sql)
    self.assertIn('CLUSTER BY cell', sql)


if __name__ == '__main__':
  unittest.main()
