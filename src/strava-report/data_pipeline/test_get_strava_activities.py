#!/usr/bin/env python3

import unittest
import json
from unittest.mock import MagicMock, patch
import pandas as pd
import get_strava_activities as app


class TestStravaPipeline(unittest.TestCase):

  # --- CLI Argument Parsing Tests ---
  def test_parse_arguments_default(self):
    with patch("sys.argv", ["get_strava_activities.py"]):
      args = app.parse_arguments()
      self.assertEqual(args.num_activities, 30)
      self.assertIsNone(args.activity_id)

  def test_parse_arguments_custom_count(self):
    with patch("sys.argv", ["get_strava_activities.py", "-n", "100"]):
      args = app.parse_arguments()
      self.assertEqual(args.num_activities, 100)
      self.assertIsNone(args.activity_id)

  def test_parse_arguments_activity_id(self):
    with patch(
        "sys.argv", ["get_strava_activities.py", "-a", "18455621907"]
    ):
      args = app.parse_arguments()
      self.assertEqual(args.activity_id, 18455621907)

  # --- Activity Extraction Tests ---
  @patch("requests.get")
  def test_fetch_single_activity(self, mock_requests_get):
    mock_resp = MagicMock()
    mock_resp.json.return_value = {"id": 18455621907, "name": "Morning Run"}
    mock_requests_get.return_value = mock_resp

    res = app.fetch_activities("dummy_token", activity_id=18455621907)
    self.assertEqual(len(res), 1)
    self.assertEqual(res[0]["id"], 18455621907)

  @patch("requests.get")
  def test_fetch_activities_pagination(self, mock_requests_get):
    mock_resp_p1 = MagicMock()
    mock_resp_p1.json.return_value = [{"id": i} for i in range(200)]

    mock_resp_p2 = MagicMock()
    mock_resp_p2.json.return_value = [{"id": i} for i in range(200, 250)]

    mock_requests_get.side_effect = [mock_resp_p1, mock_resp_p2]

    res = app.fetch_activities("dummy_token", num_activities=250)
    self.assertEqual(len(res), 250)
    self.assertEqual(mock_requests_get.call_count, 2)

  # --- Data Transformation Tests ---
  def test_transform_activities_schema_and_coordinates(self):
    raw_activities = [{
        "id": 1,
        "name": "Evening Ride",
        "start_latlng": [51.5074, -0.1278],
        "distance": 15000.5,
        "extra_field": "ignore_me",
    }]
    selected_cols = ["id", "name", "start_latlng", "distance", "gear_id"]

    df = app.transform_activities(raw_activities, selected_cols)
    self.assertIsInstance(df, pd.DataFrame)
    self.assertEqual(list(df.columns), selected_cols)
    self.assertEqual(df.iloc[0]["start_latlng"], "51.5074, -0.1278")
    self.assertIsNone(df.iloc[0]["gear_id"])
    self.assertNotIn("extra_field", df.columns)

  def test_transform_activities_empty_latlng(self):
    raw_activities = [{"id": 2, "name": "Virtual Run", "start_latlng": []}]
    df = app.transform_activities(raw_activities, ["id", "start_latlng"])
    self.assertIsNone(df.iloc[0]["start_latlng"])

  # --- Map Polyline Extraction Tests ---
  def test_transform_activities_map_polyline_prefers_full(self):
    raw_activities = [{
        "id": 3,
        "name": "Morning Ride",
        "map": {
            "id": "a3",
            "polyline": "full_polyline",
            "summary_polyline": "summary_polyline",
        },
    }]
    df = app.transform_activities(raw_activities, ["id", "map_polyline"])
    self.assertEqual(df.iloc[0]["map_polyline"], "full_polyline")

  def test_transform_activities_map_polyline_falls_back_to_summary(self):
    raw_activities = [{
        "id": 4,
        "name": "Evening Ride",
        "map": {"id": "a4", "summary_polyline": "summary_polyline"},
    }]
    df = app.transform_activities(raw_activities, ["id", "map_polyline"])
    self.assertEqual(df.iloc[0]["map_polyline"], "summary_polyline")

  def test_transform_activities_map_polyline_missing(self):
    raw_activities = [
        {"id": 5, "name": "No Map Ride"},
        {"id": 6, "name": "Empty Map Ride", "map": {}},
        {"id": 7, "name": "Empty Polyline Ride", "map": {"summary_polyline": ""}},
    ]
    df = app.transform_activities(raw_activities, ["id", "map_polyline"])
    for i in range(3):
      self.assertIsNone(df.iloc[i]["map_polyline"])

  def test_transform_activities_default_cols_include_map_polyline(self):
    raw_activities = [{
        "id": 8,
        "name": "Lunch Ride",
        "map": {"summary_polyline": "abc"},
        "upload_id": 123,
    }]
    df = app.transform_activities(raw_activities, app.MY_COLS)
    self.assertEqual(df.iloc[0]["map_polyline"], "abc")
    self.assertEqual(df.iloc[0]["upload_id"], 123)

  # --- Activity Photos Tests ---
  @patch("requests.get")
  def test_fetch_activity_photos_success(self, mock_requests_get):
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.json.return_value = [
        {"urls": {"600": "https://example.com/photo1.jpg"}},
        {"urls": {"100": "https://example.com/photo2.jpg"}},
        {"url": "https://example.com/photo3.jpg"},
    ]
    mock_requests_get.return_value = mock_resp

    res = app.fetch_activity_photos("fake_token", 123)
    self.assertIsNotNone(res)
    parsed = json.loads(res)
    self.assertEqual(parsed, [
        "https://example.com/photo1.jpg",
        "https://example.com/photo2.jpg",
        "https://example.com/photo3.jpg",
    ])

  @patch("requests.get")
  def test_fetch_activity_photos_failure(self, mock_requests_get):
    mock_resp = MagicMock()
    mock_resp.status_code = 404
    mock_requests_get.return_value = mock_resp

    res = app.fetch_activity_photos("fake_token", 123)
    self.assertIsNone(res)

  # --- End-to-End Main Execution Flow ---
  @patch("get_strava_activities.load_to_bigquery")
  @patch("get_strava_activities.transform_activities")
  @patch("get_strava_activities.fetch_activities")
  @patch("get_strava_activities.get_valid_token")
  @patch("get_strava_activities.parse_arguments")
  def test_main_pipeline_flow(
      self,
      mock_parse,
      mock_token,
      mock_fetch,
      mock_transform,
      mock_load,
  ):
    mock_parse.return_value = MagicMock(
        num_activities=30, activity_id=None, replace=False
    )
    mock_token.return_value = "fake_token"
    mock_fetch.return_value = [{"id": 100}]
    mock_df = MagicMock()
    mock_transform.return_value = mock_df

    app.main()

    mock_parse.assert_called_once()
    mock_token.assert_called_once()
    mock_fetch.assert_called_once_with(
        "fake_token", num_activities=30, activity_id=None
    )
    mock_transform.assert_called_once_with([{"id": 100}], app.MY_COLS, token="fake_token")
    mock_load.assert_called_once_with(mock_df, if_exists="append")


if __name__ == "__main__":
  unittest.main()
