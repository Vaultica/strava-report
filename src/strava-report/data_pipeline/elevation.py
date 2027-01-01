"""Shared elevation sampling for the precomputed-elevation feature.

Contract (must match the dashboard): the client samples the decoded polyline
at indexes i % step == 0 with step = max(1, floor(N / 150)), so stored
elevations are sampled at exactly those positions and render without any
re-sampling client-side.
"""

import json

ELEV_SAMPLES = 150


def sample_step(n):
  return max(1, n // ELEV_SAMPLES)


def sampled_indexes(n):
  return range(0, n, sample_step(n))


def sample_native(values):
  """Sample a per-point elevation list at the contract positions.

  Returns the JSON string, or None when values are missing/short or contain
  None (the caller's fallback path covers those rows).
  """
  n = len(values)
  if n < 2:
    return None
  sampled = [values[i] for i in sampled_indexes(n)]
  if any(v is None for v in sampled):
    return None
  return json.dumps([round(float(v), 1) for v in sampled])


def sample_by_fraction(values, fractions):
  """Sample a full-resolution elevation stream at fractional positions.

  Used when the stored geometry (summary polyline) and the elevation source
  (e.g. a Strava altitude stream) have different point counts: fraction f of
  the geometry maps to f of the stream.
  """
  m = len(values)
  if m < 2:
    return None
  out = []
  for frac in fractions:
    idx = min(m - 1, round(frac * (m - 1)))
    v = values[idx]
    if v is None:
      return None
    out.append(round(float(v), 1))
  return json.dumps(out) if len(out) >= 2 else None
