#!/usr/bin/env python3

import unittest
import datetime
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

  @patch("get_strava_activities.time.sleep")
  @patch("requests.get")
  def test_fetch_activity_photos_rate_limit_retries(self, mock_requests_get, mock_sleep):
    mock_429 = MagicMock()
    mock_429.status_code = 429
    mock_ok = MagicMock()
    mock_ok.status_code = 200
    mock_ok.json.return_value = [{"urls": {"600": "https://example.com/p.jpg"}}]
    mock_requests_get.side_effect = [mock_429, mock_ok]

    res = app.fetch_activity_photos("fake_token", 123)
    self.assertEqual(json.loads(res), ["https://example.com/p.jpg"])
    self.assertEqual(mock_requests_get.call_count, 2)
    mock_sleep.assert_called_once_with(60)

  @patch("get_strava_activities.time.sleep")
  @patch("requests.get")
  def test_fetch_activity_photos_raises_on_persistent_failure(self, mock_requests_get, mock_sleep):
    mock_resp = MagicMock()
    mock_resp.status_code = 503
    mock_requests_get.return_value = mock_resp

    with self.assertRaises(app.PhotoFetchError):
      app.fetch_activity_photos("fake_token", 123)

  # --- Photo Fallback Tests (transient API failure keeps last known photos) ---
  def test_transform_activities_falls_back_to_stored_photos(self):
    raw_activities = [{"id": 555, "name": "Raid to the Archive"}]
    with patch("get_strava_activities.fetch_activity_photos",
               side_effect=app.PhotoFetchError("HTTP 503")), \
         patch("get_strava_activities.fetch_stored_photos",
               return_value={555: '["https://example.com/old.jpg"]'}) as mock_stored:
      df = app.transform_activities(
          raw_activities, ["id", "photos_json"], token="fake_token")

    mock_stored.assert_called_once_with([555])
    self.assertEqual(df.iloc[0]["photos_json"], '["https://example.com/old.jpg"]')

  def test_transform_activities_photo_failure_without_stored_stays_null(self):
    raw_activities = [{"id": 556, "name": "Brand New Ride"}]
    with patch("get_strava_activities.fetch_activity_photos",
               side_effect=app.PhotoFetchError("HTTP 429")), \
         patch("get_strava_activities.fetch_stored_photos", return_value={}):
      df = app.transform_activities(
          raw_activities, ["id", "photos_json"], token="fake_token")

    self.assertIsNone(df.iloc[0]["photos_json"])

  def test_transform_activities_stamps_ingested_at(self):
    stamp = datetime.datetime(2026, 12, 16, 23, 0, 0, tzinfo=datetime.timezone.utc)
    df = app.transform_activities(
        [{"id": 1, "name": "Ride"}], ["id", "ingested_at"], ingested_at=stamp)
    self.assertEqual(df.iloc[0]["ingested_at"], stamp)

  def test_fetch_stored_photos_queries_landing_table(self):
    mock_client = MagicMock()
    mock_client.query.return_value.result.return_value = [
        {"id": 555, "photos_json": '["https://example.com/old.jpg"]'}
    ]
    with patch("get_strava_activities.bigquery.Client", return_value=mock_client) as mock_ctor:
      stored = app.fetch_stored_photos([555])

    self.assertEqual(stored, {555: '["https://example.com/old.jpg"]'})
    mock_ctor.assert_called_once_with(project="secret-compass-181513")
    sql = mock_client.query.call_args[0][0]
    self.assertIn("IN UNNEST(@ids)", sql)
    self.assertIn("photos_json IS NOT NULL", sql)
    self.assertIn("secret-compass-181513.strava.new_activities", sql)

  def test_fetch_stored_photos_empty_ids_skips_query(self):
    with patch("get_strava_activities.bigquery.Client") as mock_ctor:
      self.assertEqual(app.fetch_stored_photos([]), {})
    mock_ctor.assert_not_called()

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
        num_activities=30, activity_id=None, replace=False, page=None, per_page=50
    )
    mock_token.return_value = "fake_token"
    mock_fetch.return_value = [{"id": 100}]
    mock_df = MagicMock()
    mock_transform.return_value = mock_df

    app.main()

    mock_parse.assert_called_once()
    mock_token.assert_called_once()
    mock_fetch.assert_called_once_with(
        "fake_token", num_activities=30, activity_id=None, page=None, per_page=50
    )
    mock_transform.assert_called_once()
    self.assertEqual(mock_transform.call_args[0][0], [{"id": 100}])
    self.assertEqual(mock_transform.call_args[0][1], app.MY_COLS)
    self.assertEqual(mock_transform.call_args.kwargs["token"], "fake_token")
    self.assertIsInstance(mock_transform.call_args.kwargs["ingested_at"], datetime.datetime)
    mock_load.assert_called_once_with(mock_df, if_exists="append")


if __name__ == "__main__":
  unittest.main()
