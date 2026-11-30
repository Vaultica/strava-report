#!/usr/bin/env python3

import json
import time

from google.cloud import secretmanager
from stravalib.client import Client

PROJECT_ID = 'secret-compass-181513'


def get_secret(secret_id, project_id=PROJECT_ID):
  """Access secret payload from GCP Secret Manager."""
  client = secretmanager.SecretManagerServiceClient()
  name = f'projects/{project_id}/secrets/{secret_id}/versions/latest'
  response = client.access_secret_version(request={'name': name})
  return json.loads(response.payload.data.decode('UTF-8'))


def save_secret_version(secret_id, data_dict, project_id=PROJECT_ID):
  """Add a new payload version to GCP Secret Manager."""
  client = secretmanager.SecretManagerServiceClient()
  parent = f'projects/{project_id}/secrets/{secret_id}'
  payload = json.dumps(data_dict).encode('UTF-8')
  client.add_secret_version(
      request={'parent': parent, 'payload': {'data': payload}}
  )
  print(f'New version saved to Secret Manager for {secret_id}')


def get_valid_token():
  """Retrieve and automatically refresh tokens via Secret Manager."""
  creds = get_secret('strava_credentials')
  token_data = get_secret('strava_token_data')

  client = Client()

  # Buffer expiration by 60 seconds
  if time.time() > (token_data['expires_at'] - 60):
    print('Token expired or expiring soon, refreshing...')
    refresh_response = client.refresh_access_token(
        client_id=creds['client_id'],
        client_secret=creds['client_secret'],
        refresh_token=token_data['refresh_token'],
    )
    # save_secret_version('strava_token_data', refresh_response)
    return refresh_response['access_token']

  print(
      'Token still valid, expires at'
      f" {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(token_data['expires_at']))}"
  )
  return token_data['access_token']
