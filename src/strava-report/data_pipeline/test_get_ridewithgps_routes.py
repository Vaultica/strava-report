#!/usr/bin/env python3

import json
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd
import geocoding
import get_ridewithgps_routes as app


class TestRouteFetching(unittest.TestCase):

  @patch("get_ridewithgps_routes.requests_get_json")
  def test_fetch_routes_summary_pagination(self, mock_get_json):
    mock_get_json.side_effect = [
        {"results": [{"id": i} for i in range(50)]},
        {"results": [{"id": i} for i in range(50, 70)]},
    ]

    creds = {"api_key": "k", "auth_token": "t"}
    res = app.fetch_routes_summary(creds, num_routes=70)

    self.assertEqual(len(res), 70)
    self.assertEqual(mock_get_json.call_count, 2)
    first_call = mock_get_json.call_args_list[0]
    self.assertEqual(first_call.kwargs["params"], {"page": 1, "per_page": 50})
    second_call = mock_get_json.call_args_list[1]
    self.assertEqual(second_call.kwargs["params"], {"page": 2, "per_page": 50})

  @patch("get_ridewithgps_routes.requests_get_json")
  def test_fetch_routes_summary_stops_on_empty_page(self, mock_get_json):
    mock_get_json.return_value = {"results": []}

    creds = {"api_key": "k", "auth_token": "t"}
    self.assertEqual(app.fetch_routes_summary(creds, num_routes=100), [])

  @patch("get_ridewithgps_routes.requests_get_json")
  def test_fetch_route_polyline(self, mock_get_json):
    mock_get_json.return_value = {"polyline": "_p~iF~ps|U"}

    creds = {"api_key": "k", "auth_token": "t"}
    self.assertEqual(app.fetch_route_polyline(creds, 123), "_p~iF~ps|U")
    mock_get_json.assert_called_once_with(
        f"{app.RWGPS_API_BASE}/routes/123/polyline.json",
        auth=("k", "t"),
    )

  @patch("get_ridewithgps_routes.requests_get_json")
  def test_fetch_route_polyline_missing(self, mock_get_json):
    mock_get_json.return_value = {}

    creds = {"api_key": "k", "auth_token": "t"}
    self.assertIsNone(app.fetch_route_polyline(creds, 123))


class TestPolylineDecoding(unittest.TestCase):

  def test_decode_route_points_canonical(self):
    points = app.decode_route_points("_p~iF~ps|U_ulLnnqC_mqNvxq`@")
    self.assertEqual(
        list(points), [(38.5, -120.2), (40.7, -120.95), (43.252, -126.453)]
    )

  def test_decode_route_points_empty(self):
    self.assertEqual(app.decode_route_points(None), [])
    self.assertEqual(app.decode_route_points(""), [])


class TestGeocodeEnrichment(unittest.TestCase):

  def setUp(self):
    geocoding._geo_cache.clear()

  def test_transform_geocode_enrichment(self):
    raw_routes = [
        {
            "id": 456,
            "name": "Box Hill Loop",
            "activity_type": "ride",
            "distance": 100000.0,
            "elevation_gain": 1200.0,
            "polyline": "_p~iF~ps|U_ulLnnqC_mqNvxq`@",
            "created_at": "2020-01-01T00:00:00Z",
            "updated_at": "2024-06-01T12:00:00Z",
        }
    ]

    with patch(
        "get_ridewithgps_routes.reverse_geocode",
        return_value=("Dorking", "Surrey", "United Kingdom"),
    ), patch(
        "get_ridewithgps_routes.enrich_route_surface",
        return_value=(None, None),
    ):
      df = app.transform_routes(raw_routes, app.MY_COLS)

    first = df.iloc[0]
    self.assertEqual(first["city"], "Dorking")
    self.assertEqual(first["state"], "Surrey")
    self.assertEqual(first["country"], "United Kingdom")

  def test_transform_geocode_none_coords(self):
    raw_routes = [{"id": 1, "name": "No GPS Route"}]

    df = app.transform_routes(raw_routes, app.MY_COLS)

    first = df.iloc[0]
    self.assertTrue(pd.isna(first["city"]))
    self.assertTrue(pd.isna(first["coords_json"]))


class TestTransformRoutes(unittest.TestCase):

  def setUp(self):
    geocoding._geo_cache.clear()
    self.geocoder_patch = patch(
        "get_ridewithgps_routes.reverse_geocode",
        return_value=("Richmond", "England", "United Kingdom"),
    )
    self.geocoder_patch.start()
    self.addCleanup(self.geocoder_patch.stop)

  def test_transform_routes_schema_and_enrichment(self):
    raw_routes = [
        {
            "id": 78901,
            "name": "Santa Cruz Century",
            "description": "A big loop",
            "activity_type": "ride",
            "surface": "mixed_surfaces",
            "unpaved_pct": 55,
            "distance": 173625.6,
            "elevation_gain": 2964.6,
            "private": False,
            "created_at": "2009-09-28T02:29:27Z",
            "updated_at": "2017-07-04T16:48:36Z",
            "polyline": "_p~iF~ps|U_ulLnnqC_mqNvxq`@",
        },
        {"id": 2, "name": "No GPS Route", "private": True},
        {"id": 3, "name": "Unanalysed Route", "unpaved_pct": -1, "private": False},
    ]

    df = app.transform_routes(raw_routes, app.MY_COLS)

    self.assertIsInstance(df, pd.DataFrame)
    self.assertEqual(list(df.columns), app.MY_COLS)

    first = df.iloc[0]
    self.assertEqual(first["id"], "78901")
    self.assertEqual(first["source"], "rwgps")
    self.assertEqual(first["type"], "ride")
    self.assertEqual(first["surface"], "mixed")
    self.assertEqual(first["unpaved_pct"], 55.0)
    self.assertEqual(first["start_lat"], 38.5)
    self.assertEqual(first["start_lng"], -120.2)
    self.assertEqual(first["city"], "Richmond")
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
    self.assertEqual(second["source"], "rwgps")

    third = df.iloc[2]
    self.assertTrue(pd.isna(third["surface"]))
    self.assertTrue(pd.isna(third["unpaved_pct"]))

  def test_transform_routes_type_fallbacks(self):
    raw_routes = [
        {"id": 3, "name": "Typed", "activity_type": {"name": "gravel"}},
        {"id": 4, "name": "Untyped"},
    ]

    df = app.transform_routes(raw_routes, app.MY_COLS)

    self.assertEqual(df.iloc[0]["type"], "gravel")
    self.assertTrue(pd.isna(df.iloc[1]["type"]))


class TestFetchRouteDetail(unittest.TestCase):

  @patch("get_ridewithgps_routes.requests_get_json")
  def test_unwraps_route_object(self, mock_get_json):
    mock_get_json.return_value = {
        "route": {"id": 456, "surface": "mixed_surfaces", "unpaved_pct": 42}
    }

    detail = app.fetch_route_detail(
        {"api_key": "k", "auth_token": "t"}, "456"
    )

    self.assertEqual(detail["surface"], "mixed_surfaces")
    self.assertEqual(detail["unpaved_pct"], 42)

  @patch("get_ridewithgps_routes.requests_get_json")
  def test_failure_degrades_to_empty(self, mock_get_json):
    mock_get_json.side_effect = Exception("boom")

    self.assertEqual(
        app.fetch_route_detail({"api_key": "k", "auth_token": "t"}, "456"), {}
    )

  @patch("get_ridewithgps_routes.requests_get_json")
  def test_non_dict_response_degrades(self, mock_get_json):
    mock_get_json.return_value = ["unexpected"]

    self.assertEqual(
        app.fetch_route_detail({"api_key": "k", "auth_token": "t"}, "456"), {}
    )


class TestExistingRoutes(unittest.TestCase):

  @patch("get_ridewithgps_routes.gbq.read_gbq")
  def test_fetch_existing_routes(self, mock_read):
    mock_read.return_value = pd.DataFrame(
        {
            "id": [1, 2],
            "updated_at": ["2024-01-01", "2024-02-01"],
            "coords_json": ["[[38.5, -120.2]]", None],
            "surface": ["mixed", None],
            "unpaved_pct": [55.0, None],
        }
    )

    res = app.fetch_existing_routes()

    self.assertEqual(set(res), {"1", "2"})
    self.assertEqual(res["1"]["surface"], "mixed")
    self.assertTrue(pd.isna(res["2"]["unpaved_pct"]))

  @patch(
      "get_ridewithgps_routes.gbq.read_gbq",
      side_effect=RuntimeError("table missing"),
  )
  def test_fetch_existing_routes_degrades(self, mock_read):
    self.assertEqual(app.fetch_existing_routes(), {})


class TestTransformEnrichment(unittest.TestCase):

  def setUp(self):
    geocoding._geo_cache.clear()
    geocoder = patch(
        "get_ridewithgps_routes.reverse_geocode",
        return_value=("Richmond", "England", "United Kingdom"),
    )
    geocoder.start()
    self.addCleanup(geocoder.stop)

  @patch("get_ridewithgps_routes.enrich_route_surface")
  def test_enriches_when_rwgps_gives_no_surface(self, mock_enrich):
    mock_enrich.return_value = ("mixed", 45.0)
    raw_routes = [{
        "id": 10,
        "name": "Unknown Surface",
        "polyline": "_p~iF~ps|U_ulLnnqC_mqNvxq`@",
    }]

    df = app.transform_routes(raw_routes, app.MY_COLS)

    mock_enrich.assert_called_once()
    self.assertEqual(df.iloc[0]["surface"], "mixed")
    self.assertEqual(df.iloc[0]["unpaved_pct"], 45.0)

  @patch("get_ridewithgps_routes.enrich_route_surface")
  def test_rwgps_surface_wins_over_osm(self, mock_enrich):
    raw_routes = [{
        "id": 11,
        "name": "Planner Route",
        "surface": "mixed_surfaces",
        "unpaved_pct": 55,
        "polyline": "_p~iF~ps|U_ulLnnqC_mqNvxq`@",
    }]

    df = app.transform_routes(raw_routes, app.MY_COLS)

    mock_enrich.assert_not_called()
    self.assertEqual(df.iloc[0]["surface"], "mixed")
    self.assertEqual(df.iloc[0]["unpaved_pct"], 55.0)

  @patch("get_ridewithgps_routes.enrich_route_surface")
  def test_max_enrich_defers_beyond_budget(self, mock_enrich):
    mock_enrich.return_value = ("mixed", 45.0)
    raw_routes = [
        {"id": 20, "name": "First", "polyline": "_p~iF~ps|U"},
        {"id": 21, "name": "Second", "polyline": "_p~iF~ps|U"},
    ]

    df = app.transform_routes(raw_routes, app.MY_COLS, max_enrich=1)

    mock_enrich.assert_called_once()
    self.assertEqual(df.iloc[0]["surface"], "mixed")
    self.assertTrue(pd.isna(df.iloc[1]["surface"]))
    self.assertTrue(pd.isna(df.iloc[1]["unpaved_pct"]))

  def test_stored_coords_reuse(self):
    raw_routes = [{
        "id": 30,
        "name": "Stored",
        "_coords": "[[38.5, -120.2], [40.7, -120.95]]",
    }]

    df = app.transform_routes(raw_routes, app.MY_COLS, max_enrich=0)

    first = df.iloc[0]
    self.assertEqual(first["start_lat"], 38.5)
    self.assertEqual(first["start_lng"], -120.2)
    self.assertEqual(
        json.loads(first["coords_json"]),
        [[38.5, -120.2], [40.7, -120.95]],
    )
    self.assertTrue(pd.isna(first["polyline"]))


class TestMainFlow(unittest.TestCase):

  @patch("get_ridewithgps_routes.parse_arguments")
  @patch("get_ridewithgps_routes.get_secret", side_effect=Exception("nope"))
  def test_main_skips_without_credentials(self, mock_secret, mock_parse):
    mock_parse.return_value = MagicMock(num_routes=100)

    self.assertIsNone(app.main())

  @patch("get_ridewithgps_routes.time.sleep")
  @patch("get_ridewithgps_routes.load_to_bigquery")
  @patch("get_ridewithgps_routes.transform_routes")
  @patch("get_ridewithgps_routes.fetch_route_detail")
  @patch("get_ridewithgps_routes.fetch_route_polyline")
  @patch("get_ridewithgps_routes.fetch_existing_routes")
  @patch("get_ridewithgps_routes.fetch_routes_summary")
  @patch("get_ridewithgps_routes.get_secret")
  @patch("get_ridewithgps_routes.parse_arguments")
  def test_main_pipeline_flow(
      self,
      mock_parse,
      mock_secret,
      mock_summary,
      mock_existing,
      mock_polyline,
      mock_detail,
      mock_transform,
      mock_load,
      mock_sleep,
  ):
    mock_parse.return_value = MagicMock(
        num_routes=100, replace=False, max_enrich=20)
    mock_secret.return_value = {"api_key": "k", "auth_token": "t"}
    mock_summary.return_value = [{"id": 1, "updated_at": "2024-01-01"}]
    mock_existing.return_value = {}
    mock_polyline.return_value = "_p~iF~ps|U"
    mock_detail.return_value = {}
    mock_df = MagicMock()
    mock_transform.return_value = mock_df

    app.main()

    mock_polyline.assert_called_once()
    mock_detail.assert_called_once()
    mock_transform.assert_called_once()
    mock_load.assert_called_once_with(mock_df)

  @patch("get_ridewithgps_routes.time.sleep")
  @patch("get_ridewithgps_routes.load_to_bigquery")
  @patch("get_ridewithgps_routes.transform_routes")
  @patch("get_ridewithgps_routes.fetch_route_detail")
  @patch("get_ridewithgps_routes.fetch_route_polyline")
  @patch("get_ridewithgps_routes.fetch_existing_routes")
  @patch("get_ridewithgps_routes.fetch_routes_summary")
  @patch("get_ridewithgps_routes.get_secret")
  @patch("get_ridewithgps_routes.parse_arguments")
  def test_main_only_fetches_new_or_changed_routes(
      self,
      mock_parse,
      mock_secret,
      mock_summary,
      mock_existing,
      mock_polyline,
      mock_detail,
      mock_transform,
      mock_load,
      mock_sleep,
  ):
    mock_parse.return_value = MagicMock(
        num_routes=100, replace=False, max_enrich=20)
    mock_secret.return_value = {"api_key": "k", "auth_token": "t"}
    mock_summary.return_value = [
        {"id": 1, "updated_at": "2024-01-01"},
        {"id": 2, "updated_at": "2024-02-01"},
    ]
    mock_existing.return_value = {
        "1": {
            "updated_at": pd.Timestamp("2024-01-01", tz="UTC"),
            "coords_json": "[[38.5, -120.2]]",
            "surface": "mixed",
            "unpaved_pct": 55.0,
        },
    }
    mock_polyline.return_value = "_p~iF~ps|U"
    mock_detail.return_value = {}

    app.main()

    self.assertEqual(mock_polyline.call_count, 1)
    mock_transform.assert_called_once()
    mock_load.assert_called_once()
    fetched_id = mock_polyline.call_args.args[1]
    self.assertEqual(fetched_id, "2")

  @patch("get_ridewithgps_routes.time.sleep")
  @patch("get_ridewithgps_routes.load_to_bigquery")
  @patch("get_ridewithgps_routes.transform_routes")
  @patch("get_ridewithgps_routes.fetch_route_detail")
  @patch("get_ridewithgps_routes.fetch_route_polyline")
  @patch("get_ridewithgps_routes.fetch_existing_routes")
  @patch("get_ridewithgps_routes.fetch_routes_summary")
  @patch("get_ridewithgps_routes.get_secret")
  @patch("get_ridewithgps_routes.parse_arguments")
  def test_main_reenriches_unchanged_route_from_stored_coords(
      self,
      mock_parse,
      mock_secret,
      mock_summary,
      mock_existing,
      mock_polyline,
      mock_detail,
      mock_transform,
      mock_load,
      mock_sleep,
  ):
    mock_parse.return_value = MagicMock(
        num_routes=100, replace=False, max_enrich=20)
    mock_secret.return_value = {"api_key": "k", "auth_token": "t"}
    mock_summary.return_value = [{"id": 1, "updated_at": "2024-01-01"}]
    mock_existing.return_value = {
        "1": {
            "updated_at": pd.Timestamp("2024-01-01", tz="UTC"),
            "coords_json": "[[38.5, -120.2], [40.7, -120.95]]",
            "surface": None,
            "unpaved_pct": None,
        },
    }

    app.main()

    # Unchanged route with NULL surface: no API calls, stored coords reused.
    mock_polyline.assert_not_called()
    mock_detail.assert_not_called()
    route_arg = mock_transform.call_args.args[0][0]
    self.assertEqual(
        route_arg["_coords"], "[[38.5, -120.2], [40.7, -120.95]]")
    self.assertEqual(
        mock_transform.call_args.kwargs["max_enrich"], 20)

  @patch("get_ridewithgps_routes.time.sleep")
  @patch("get_ridewithgps_routes.load_to_bigquery")
  @patch("get_ridewithgps_routes.transform_routes")
  @patch("get_ridewithgps_routes.fetch_route_detail")
  @patch("get_ridewithgps_routes.fetch_route_polyline")
  @patch("get_ridewithgps_routes.fetch_existing_routes")
  @patch("get_ridewithgps_routes.fetch_routes_summary")
  @patch("get_ridewithgps_routes.get_secret")
  @patch("get_ridewithgps_routes.parse_arguments")
  def test_main_merges_surface_fields_from_detail(
      self,
      mock_parse,
      mock_secret,
      mock_summary,
      mock_existing,
      mock_polyline,
      mock_detail,
      mock_transform,
      mock_load,
      mock_sleep,
  ):
    mock_parse.return_value = MagicMock(
        num_routes=100, replace=False, max_enrich=20)
    mock_secret.return_value = {"api_key": "k", "auth_token": "t"}
    mock_summary.return_value = [{"id": 1, "updated_at": "2024-01-01"}]
    mock_existing.return_value = {}
    mock_polyline.return_value = "_p~iF~ps|U"
    mock_detail.return_value = {"surface": "mostly_unpaved", "unpaved_pct": 71}

    app.main()

    transformed_arg = mock_transform.call_args.args[0][0]
    self.assertEqual(transformed_arg["surface"], "mostly_unpaved")
    self.assertEqual(transformed_arg["unpaved_pct"], 71)


if __name__ == "__main__":
  unittest.main()
