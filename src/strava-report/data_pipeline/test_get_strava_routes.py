#!/usr/bin/env python3

import json
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd
import geocoding
import get_strava_routes as app

TEST_TOKEN = "test-token"  # dummy bearer value; never a real credential


class TestRouteFetching(unittest.TestCase):

  @patch("requests.get")
  def test_fetch_athlete_id(self, mock_requests_get):
    mock_resp = MagicMock()
    mock_resp.json.return_value = {"id": 12345}
    mock_requests_get.return_value = mock_resp

    self.assertEqual(app.fetch_athlete_id("token"), 12345)

  @patch("requests.get")
  def test_fetch_routes_pagination(self, mock_requests_get):
    mock_resp_p1 = MagicMock()
    mock_resp_p1.json.return_value = [{"id": i} for i in range(30)]
    mock_resp_p2 = MagicMock()
    mock_resp_p2.json.return_value = [{"id": i} for i in range(30, 40)]
    mock_resp_p3 = MagicMock()
    mock_resp_p3.json.return_value = []

    mock_requests_get.side_effect = [mock_resp_p1, mock_resp_p2, mock_resp_p3]

    res = app.fetch_routes("token", 12345)
    self.assertEqual(len(res), 40)
    self.assertEqual(mock_requests_get.call_count, 3)

  @patch("requests.get")
  def test_fetch_routes_stops_on_empty_page(self, mock_requests_get):
    mock_resp = MagicMock()
    mock_resp.json.return_value = []
    mock_requests_get.return_value = mock_resp

    self.assertEqual(app.fetch_routes("token", 12345), [])


class TestPolylineDecoding(unittest.TestCase):

  def test_decode_route_points_canonical(self):
    points = app.decode_route_points("_p~iF~ps|U_ulLnnqC_mqNvxq`@")
    self.assertEqual(
        list(points), [(38.5, -120.2), (40.7, -120.95), (43.252, -126.453)]
    )

  def test_decode_route_points_empty(self):
    self.assertEqual(app.decode_route_points(None), [])
    self.assertEqual(app.decode_route_points(""), [])


class TestReverseGeocode(unittest.TestCase):

  def setUp(self):
    geocoding._geo_cache.clear()

  @patch("requests.get")
  def test_reverse_geocode_extracts_address(self, mock_requests_get):
    mock_resp = MagicMock()
    mock_resp.json.return_value = {
        "address": {"town": "Boxhill", "state": "Surrey", "country": "United Kingdom"}
    }
    mock_requests_get.return_value = mock_resp

    city, state, country = app.reverse_geocode(51.2431, -0.2582)
    self.assertEqual(city, "Boxhill")
    self.assertEqual(state, "Surrey")
    self.assertEqual(country, "United Kingdom")

  def test_reverse_geocode_none_coords(self):
    self.assertEqual(app.reverse_geocode(None, None), (None, None, None))

  @patch("requests.get")
  def test_reverse_geocode_failure_degrades(self, mock_requests_get):
    mock_requests_get.side_effect = app.requests.RequestException("boom")

    city, state, country = app.reverse_geocode(51.0, -0.1)
    self.assertEqual((city, state, country), (None, None, None))


class TestTransformRoutes(unittest.TestCase):

  def setUp(self):
    geocoding._geo_cache.clear()
    self.geocoder_patch = patch(
        "get_strava_routes.reverse_geocode",
        return_value=("Richmond", "England", "United Kingdom"),
    )
    self.geocoder_patch.start()
    self.addCleanup(self.geocoder_patch.stop)
    self.surface_patch = patch(
        "get_strava_routes.enrich_route_surface",
        side_effect=lambda points: (
            ("mostly_unpaved", 82.0) if points else (None, None)
        ),
    )
    self.surface_patch.start()
    self.addCleanup(self.surface_patch.stop)

  def test_transform_routes_schema_and_enrichment(self):
    raw_routes = [
        {
            "id": 1263727,
            "name": "Santa Cruz Century",
            "description": "A big loop",
            "type": 1,
            "sub_type": 3,
            "distance": 173625.6,
            "elevation_gain": 2964.6,
            "private": False,
            "created_at": "2009-09-28T02:29:27Z",
            "updated_at": "2017-07-04T16:48:36Z",
            "map": {"summary_polyline": "_p~iF~ps|U_ulLnnqC_mqNvxq`@"},
        },
        {"id": 2, "name": "No Map Route", "type": 2, "private": True},
    ]

    df = app.transform_routes(raw_routes, app.MY_COLS, TEST_TOKEN)

    self.assertIsInstance(df, pd.DataFrame)
    self.assertEqual(list(df.columns), app.MY_COLS)

    first = df.iloc[0]
    self.assertEqual(first["start_lat"], 38.5)
    self.assertEqual(first["start_lng"], -120.2)
    self.assertEqual(first["city"], "Richmond")
    self.assertEqual(first["sub_type"], 3)
    self.assertEqual(first["surface"], "mostly_unpaved")
    self.assertEqual(first["unpaved_pct"], 82.0)
    coords = json.loads(first["coords_json"])
    self.assertEqual(coords[0], [38.5, -120.2])
    self.assertEqual(coords[-1], [43.252, -126.453])
    self.assertEqual(
        first["created_at"], pd.Timestamp("2009-09-28T02:29:27Z")
    )
    self.assertFalse(first["private"])

    second = df.iloc[1]
    self.assertTrue(pd.isna(second["polyline"]))
    self.assertTrue(pd.isna(second["coords_json"]))
    self.assertTrue(pd.isna(second["start_lat"]))
    self.assertTrue(pd.isna(second["surface"]))
    self.assertTrue(pd.isna(second["unpaved_pct"]))
    self.assertTrue(second["private"])


class TestMainFlow(unittest.TestCase):

  @patch("get_strava_routes.fetch_existing_enrichment")
  @patch("get_strava_routes.load_to_bigquery")
  @patch("get_strava_routes.transform_routes")
  @patch("get_strava_routes.fetch_routes")
  @patch("get_strava_routes.fetch_athlete_id")
  @patch("get_strava_routes.get_valid_token")
  @patch("get_strava_routes.parse_arguments")
  def test_main_pipeline_flow(
      self,
      mock_parse,
      mock_token,
      mock_athlete,
      mock_fetch,
      mock_transform,
      mock_load,
      mock_known,
  ):
    mock_parse.return_value = MagicMock(replace=False, max_enrich=20)
    mock_token.return_value = "fake_token"
    mock_athlete.return_value = 12345
    mock_fetch.return_value = [{"id": 1}]
    mock_known.return_value = {}
    mock_df = MagicMock()
    mock_transform.return_value = mock_df

    app.main()

    mock_fetch.assert_called_once_with("fake_token", 12345)
    mock_transform.assert_called_once_with(
        [{"id": 1}], app.MY_COLS, "fake_token", known_enrichment={}, max_enrich=20
    )
    mock_load.assert_called_once_with(mock_df, if_exists="append")

  @patch("get_strava_routes.fetch_existing_enrichment")
  @patch("get_strava_routes.load_to_bigquery")
  @patch("get_strava_routes.transform_routes")
  @patch("get_strava_routes.fetch_routes")
  @patch("get_strava_routes.fetch_athlete_id")
  @patch("get_strava_routes.get_valid_token")
  @patch("get_strava_routes.parse_arguments")
  def test_main_pipeline_replace_skips_known_lookup(
      self,
      mock_parse,
      mock_token,
      mock_athlete,
      mock_fetch,
      mock_transform,
      mock_load,
      mock_known,
  ):
    mock_parse.return_value = MagicMock(replace=True, max_enrich=20)
    mock_token.return_value = "fake_token"
    mock_athlete.return_value = 12345
    mock_fetch.return_value = [{"id": 1}]
    mock_transform.return_value = MagicMock()

    app.main()

    mock_known.assert_not_called()
    mock_transform.assert_called_once_with(
        [{"id": 1}], app.MY_COLS, "fake_token", known_enrichment={}, max_enrich=None
    )


class TestEnrichmentReuse(unittest.TestCase):

  def setUp(self):
    super().setUp()
    self.geocoder_patch = patch(
        "get_strava_routes.reverse_geocode",
        return_value=("Richmond", "California", "USA"),
    )
    self.geocoder_patch.start()
    self.addCleanup(self.geocoder_patch.stop)
    self.surface_patch = patch(
        "get_strava_routes.enrich_route_surface",
        return_value=("mostly_unpaved", 82.0),
    )
    self.surface_patch.start()
    self.addCleanup(self.surface_patch.stop)

  RAW_ROUTE = {
      "id": 1263727,
      "name": "Santa Cruz Century",
      "type": 1,
      "sub_type": 3,
      "updated_at": "2017-07-04T16:48:36Z",
      "map": {"summary_polyline": "_p~iF~ps|U_ulLnnqC_mqNvxq`@"},
  }

  KNOWN = {
      1263727: {
          "id": 1263727,
          "updated_at": pd.Timestamp("2017-07-04T16:48:36Z"),
          "surface": "mostly_paved",
          "unpaved_pct": 12.0,
          "city": "Cached City",
          "state": "Cached State",
          "country": "Cached Country",
      }
  }

  def test_unchanged_route_is_skipped_entirely(self):
    # Unchanged routes are not rewritten: the stored BQ row stays the latest.
    df = app.transform_routes([self.RAW_ROUTE], app.MY_COLS, TEST_TOKEN, self.KNOWN)

    self.assertEqual(len(df), 0)

  def test_edited_route_is_reenriched(self):
    edited = dict(self.RAW_ROUTE, updated_at="2020-01-01T00:00:00Z")
    df = app.transform_routes([edited], app.MY_COLS, TEST_TOKEN, self.KNOWN)

    row = df.iloc[0]
    self.assertEqual(row["surface"], "mostly_unpaved")
    self.assertEqual(row["unpaved_pct"], 82.0)
    self.assertEqual(row["city"], "Richmond")

  def test_unknown_route_is_enriched(self):
    df = app.transform_routes([self.RAW_ROUTE], app.MY_COLS, TEST_TOKEN, {})

    row = df.iloc[0]
    self.assertEqual(row["surface"], "mostly_unpaved")
    self.assertEqual(row["unpaved_pct"], 82.0)

  def test_max_enrich_defers_unknowns_past_cap(self):
    routes = [dict(self.RAW_ROUTE, id=i) for i in (1, 2, 3)]
    df = app.transform_routes(routes, app.MY_COLS, TEST_TOKEN, {}, max_enrich=2)

    self.assertEqual(df.iloc[0]["surface"], "mostly_unpaved")
    self.assertEqual(df.iloc[1]["surface"], "mostly_unpaved")
    self.assertTrue(pd.isna(df.iloc[2]["surface"]))
    self.assertTrue(pd.isna(df.iloc[2]["unpaved_pct"]))

  def test_max_enrich_cap_does_not_count_reused_routes(self):
    routes = [dict(self.RAW_ROUTE, id=i) for i in (1263727, 1, 2, 3)]
    df = app.transform_routes(routes, app.MY_COLS, TEST_TOKEN, self.KNOWN, max_enrich=2)

    # 1263727 is reused and skipped, so only the 3 unknowns are in the frame;
    # the cap of 2 was consumed by ids 1 and 2, id 3 is deferred.
    self.assertEqual(df.iloc[0]["surface"], "mostly_unpaved")
    self.assertEqual(df.iloc[1]["surface"], "mostly_unpaved")
    self.assertTrue(pd.isna(df.iloc[2]["surface"]))
    self.assertTrue(pd.isna(df.iloc[2]["unpaved_pct"]))

  def test_max_enrich_none_is_unlimited(self):
    routes = [dict(self.RAW_ROUTE, id=i) for i in (1, 2, 3)]
    df = app.transform_routes(routes, app.MY_COLS, TEST_TOKEN, {}, max_enrich=None)

    self.assertEqual(df["surface"].notna().sum(), 3)


if __name__ == "__main__":
  unittest.main()
