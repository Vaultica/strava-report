#!/usr/bin/env python3
"""Shared Nominatim reverse-geocoding helper used by the route pipelines."""

import time

import requests

NOMINATIM_REVERSE_URL = 'https://nominatim.openstreetmap.org/reverse'
NOMINATIM_HEADERS = {'User-Agent': 'strava-report-pipeline/1.0'}
REVERSE_GEOCODE_MIN_INTERVAL_S = 1.1

_geo_cache = {}
_last_geocode_ts = 0.0


def reverse_geocode(lat, lng):
  """Reverse-geocode a coordinate via Nominatim (throttled to ~1 req/s)."""
  global _last_geocode_ts
  if lat is None or lng is None:
    return None, None, None

  key = (round(lat, 4), round(lng, 4))
  if key in _geo_cache:
    return _geo_cache[key]

  elapsed = time.time() - _last_geocode_ts
  if elapsed < REVERSE_GEOCODE_MIN_INTERVAL_S:
    time.sleep(REVERSE_GEOCODE_MIN_INTERVAL_S - elapsed)

  try:
    response = requests.get(
        NOMINATIM_REVERSE_URL,
        params={
            'lat': lat,
            'lon': lng,
            'format': 'jsonv2',
            'zoom': 10,
            'addressdetails': 1,
        },
        headers=NOMINATIM_HEADERS,
        timeout=10,
    )
    response.raise_for_status()
    address = response.json().get('address', {})
    result = (
        address.get('city') or address.get('town') or address.get('village'),
        address.get('state'),
        address.get('country'),
    )
  except (requests.RequestException, ValueError):
    result = (None, None, None)

  _last_geocode_ts = time.time()
  _geo_cache[key] = result
  return result
