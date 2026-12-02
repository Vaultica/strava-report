#!/usr/bin/env python3

import unittest
from unittest.mock import MagicMock, patch

import strava_auth


class TestStravaAuth(unittest.TestCase):

  # --- Token & Secret Manager Tests ---
  @patch("strava_auth.get_secret")
  @patch("time.time", return_value=1000)
  def test_get_valid_token_unexpired(self, mock_time, mock_get_secret):
    mock_get_secret.side_effect = lambda secret_id: {
        "strava_credentials": {
            "client_id": "123",
            "client_secret": "abc",
        },
        "strava_token_data": {
            "access_token": "valid_token",
            "refresh_token": "ref_token",
            "expires_at": 2000,  # Unexpired
        },
    }[secret_id]

    token = strava_auth.get_valid_token()
    self.assertEqual(token, "valid_token")

  @patch("strava_auth.save_secret_version")
  @patch("strava_auth.get_secret")
  @patch("strava_auth.Client")
  @patch("time.time", return_value=3000)
  def test_get_valid_token_expired_refreshes(
      self, mock_time, mock_client_cls, mock_get_secret, mock_save_secret
  ):
    mock_get_secret.side_effect = lambda secret_id: {
        "strava_credentials": {
            "client_id": "123",
            "client_secret": "abc",
        },
        "strava_token_data": {
            "access_token": "expired_token",
            "refresh_token": "old_refresh",
            "expires_at": 2000,  # Expired
        },
    }[secret_id]

    mock_client_inst = MagicMock()
    mock_client_inst.refresh_access_token.return_value = {
        "access_token": "new_refreshed_token",
        "refresh_token": "new_refresh",
        "expires_at": 4000,
    }
    mock_client_cls.return_value = mock_client_inst

    token = strava_auth.get_valid_token()

    self.assertEqual(token, "new_refreshed_token")
    mock_client_inst.refresh_access_token.assert_called_once_with(
        client_id="123", client_secret="abc", refresh_token="old_refresh"
    )
    mock_save_secret.assert_called_once()

  @patch("strava_auth.secretmanager.SecretManagerServiceClient")
  def test_get_secret_decodes_payload(self, mock_client_cls):
    mock_client = MagicMock()
    mock_client.access_secret_version.return_value.payload.data = (
        b'{"client_id": "123"}'
    )
    mock_client_cls.return_value = mock_client

    self.assertEqual(strava_auth.get_secret("some_secret"), {"client_id": "123"})

  @patch("strava_auth.secretmanager.SecretManagerServiceClient")
  def test_save_secret_version_raises_on_failure(self, mock_client_cls):
    """A failed Secret Manager write must raise, not be swallowed:"""
    """silently losing refreshed tokens breaks the next pipeline run."""
    mock_client = MagicMock()
    mock_client.add_secret_version.side_effect = RuntimeError("permission denied")
    mock_client_cls.return_value = mock_client

    with self.assertRaises(RuntimeError):
        strava_auth.save_secret_version("strava_token_data", {"access_token": "x"})

  @patch("strava_auth.save_secret_version")
  @patch("strava_auth.get_secret")
  @patch("strava_auth.Client")
  @patch("time.time", return_value=3000)
  def test_get_valid_token_propagates_save_failure(
      self, mock_time, mock_client_cls, mock_get_secret, mock_save_secret
  ):
    """If persisting the refreshed token fails, get_valid_token must fail"""
    """loudly so the stale-token loop cannot recur silently."""
    mock_get_secret.side_effect = lambda secret_id: {
        "strava_credentials": {
            "client_id": "123",
            "client_secret": "abc",
        },
        "strava_token_data": {
            "access_token": "expired_token",
            "refresh_token": "old_refresh",
            "expires_at": 2000,  # Expired
        },
    }[secret_id]

    mock_client_inst = MagicMock()
    mock_client_inst.refresh_access_token.return_value = {
        "access_token": "new_refreshed_token",
        "refresh_token": "new_refresh",
        "expires_at": 4000,
    }
    mock_client_cls.return_value = mock_client_inst
    mock_save_secret.side_effect = RuntimeError("permission denied")

    with self.assertRaises(RuntimeError):
        strava_auth.get_valid_token()

    mock_client_inst.refresh_access_token.assert_called_once()


if __name__ == "__main__":
  unittest.main()
