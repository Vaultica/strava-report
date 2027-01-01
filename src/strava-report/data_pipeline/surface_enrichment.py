#!/usr/bin/env python3
"""OSM-based surface enrichment for route geometries.

Estimates the share of a route that runs on unpaved (non-tarmac) surfaces by
matching a decoded route polyline against OpenStreetMap highway ways carrying a
`surface` tag. The primary source is a BigQuery extract of the public
geo_openstreetmap snapshot (see extract_osm_surface.py); Overpass mirrors are
the fallback. Used at ingest time by the route pipelines; every failure mode
degrades to (None, None) so a route load never blocks on OSM availability.
"""

import math
import os
import re
import time

import requests

OVERPASS_URLS = [
    url.strip()
    for url in os.environ.get(
        'OVERPASS_URL',
        'https://overpass-api.de/api/interpreter,'
        'https://overpass.kumi.systems/api/interpreter,'
        'https://overpass.private.coffee/api/interpreter',
    ).split(',')
    if url.strip()
]
OVERPASS_MIN_INTERVAL_S = 1.1
OVERPASS_TIMEOUT_S = 60
OVERPASS_RETRIES = 3
OVERPASS_RETRY_BACKOFF_S = 5

# BigQuery extract built by extract_osm_surface.py; primary way source.
# Lives in a US dataset (strava_osm) because the public OSM data it is
# extracted from only exists in the US multi-region.
BQ_PROJECT_ID = os.environ.get('BQ_PROJECT_ID', 'secret-compass-181513')
OSM_SURFACE_TABLE = os.environ.get('OSM_SURFACE_TABLE', 'strava_osm.osm_surface_lines')

# Parsed ways per 1-degree cell; lives for one process run (one ingest).
_CELL_WAYS_CACHE = {}

# A dense urban cell (e.g. Greater London) parses to ~300MB of Python tuples,
# so an unbounded cache OOMs the container after a handful of enriched routes.
# LRU cap keeps memory flat; routes sharing an area still share cells, and
# evicted cells just cost one extra BigQuery query when revisited.
MAX_CACHED_CELLS = 2

MATCH_TOLERANCE_M = 25
MAX_SAMPLE_POINTS = 200
MIN_ATTRIBUTED_SHARE = 0.4

GRAVEL_PCT_THRESHOLD = 30
UNPAVED_PCT_THRESHOLD = 70

# Surfaces OSM tags as hard, rideable tarmac; every other tagged surface
# (gravel, dirt, ground, compacted, grass, ...) counts as unpaved.
_PAVED_SURFACES = frozenset({
    'paved',
    'asphalt',
    'chipseal',
    'concrete',
    'concrete:lanes',
    'concrete:plates',
    'paving_stones',
    'sett',
    'cobblestone',
    'unhewn_cobblestone',
    'metal',
    'wood',
})

_CELL_DEG = 0.002
_last_overpass_ts = 0.0


def surface_kind(value):
  """Classify an OSM surface tag as 'paved', 'unpaved', or None (unknown)."""
  if not value:
    return None
  normalized = value.strip().lower()
  if not normalized or normalized == 'unknown':
    return None
  if normalized in _PAVED_SURFACES:
    return 'paved'
  return 'unpaved'


def surface_class_from_pct(unpaved_pct):
  """Map an unpaved percentage onto the unified surface vocabulary."""
  if unpaved_pct is None:
    return None
  if unpaved_pct >= UNPAVED_PCT_THRESHOLD:
    return 'mostly_unpaved'
  if unpaved_pct >= GRAVEL_PCT_THRESHOLD:
    return 'mixed'
  return 'paved'


def haversine_m(p1, p2):
  """Great-circle distance in metres between two (lat, lng) tuples."""
  lat1, lng1 = p1
  lat2, lng2 = p2
  rlat1 = math.radians(lat1)
  rlat2 = math.radians(lat2)
  dlat = math.radians(lat2 - lat1)
  dlng = math.radians(lng2 - lng1)
  a = (
      math.sin(dlat / 2) ** 2
      + math.cos(rlat1) * math.cos(rlat2) * math.sin(dlng / 2) ** 2
  )
  return 6371000 * 2 * math.asin(math.sqrt(a))


def _downsample(points, max_points=MAX_SAMPLE_POINTS):
  if len(points) <= max_points:
    return list(points)
  step = (len(points) - 1) / (max_points - 1)
  return [points[round(i * step)] for i in range(max_points)]


def _bbox(points, pad_deg=0.001):
  lats = [p[0] for p in points]
  lngs = [p[1] for p in points]
  return (
      min(lats) - pad_deg,
      min(lngs) - pad_deg,
      max(lats) + pad_deg,
      max(lngs) + pad_deg,
  )


def _retry_delay(response, attempt):
  retry_after = response.headers.get('Retry-After')
  try:
    return max(1, int(retry_after))
  except (TypeError, ValueError):
    return OVERPASS_RETRY_BACKOFF_S * (attempt + 1)


def _cell_id(lat, lng):
  """1-degree grid cell; must match the cell column built by extract_osm_surface.py."""
  return (int(math.floor(lng)) + 180) * 1000 + int(math.floor(lat)) + 90


def _parse_wkt_linestring(wkt):
  """Return [(lat, lng), ...] vertices from a WKT LINESTRING."""
  match = re.search(r'LINESTRING\s*\(([^)]*)\)', wkt or '')
  if not match:
    return []
  points = []
  for pair in match.group(1).split(','):
    coords = pair.split()
    if len(coords) >= 2:
      points.append((float(coords[1]), float(coords[0])))
  return points


def _cache_cell_ways(cells, client=None):
  """Query the extract for the given cells and fill the per-cell cache.

  Cells with no ways are cached as empty so they are not re-queried.
  """
  from google.cloud import bigquery

  if client is None:
    client = bigquery.Client(project=BQ_PROJECT_ID)
  cell_list = ','.join(str(c) for c in cells)
  sql = (
      f'SELECT cell, surface, wkt FROM `{BQ_PROJECT_ID}.{OSM_SURFACE_TABLE}` '
      f'WHERE cell IN ({cell_list})'
  )
  for cell in cells:
    _CELL_WAYS_CACHE.setdefault(cell, [])
  for row in client.query(sql).result():
    geometry = _parse_wkt_linestring(row.wkt)
    if geometry:
      _CELL_WAYS_CACHE[row.cell].append((row.surface, geometry))


def _cell_bbox(cell):
  """Return the (s, w, n, e) bbox of a 1-degree cell id."""
  lng = cell // 1000 - 180
  lat = cell % 1000 - 90
  return (lat, lng, lat + 1, lng + 1)


def _adjacent_cell_offsets(lat, lng, tolerance_m=MATCH_TOLERANCE_M):
  """Return (dlat, dlng) offsets of cells across a border within tolerance.

  A point within MATCH_TOLERANCE_M of a cell border can match ways in the
  adjacent cell; returns the offsets of those adjacent cells (including
  diagonals at corners).
  """
  base_lat = math.floor(lat)
  base_lng = math.floor(lng)
  lat_frac = lat - base_lat
  lng_frac = lng - base_lng
  m_per_deg_lat = 111320.0
  m_per_deg_lng = 111320.0 * math.cos(math.radians(lat))

  near_s = lat_frac * m_per_deg_lat < tolerance_m
  near_n = (1 - lat_frac) * m_per_deg_lat < tolerance_m
  near_w = lng_frac * m_per_deg_lng < tolerance_m
  near_e = (1 - lng_frac) * m_per_deg_lng < tolerance_m

  offsets = []
  if near_s:
    offsets.append((-1, 0))
  if near_n:
    offsets.append((1, 0))
  if near_w:
    offsets.append((0, -1))
  if near_e:
    offsets.append((0, 1))
  if near_s and near_w:
    offsets.append((-1, -1))
  if near_s and near_e:
    offsets.append((-1, 1))
  if near_n and near_w:
    offsets.append((1, -1))
  if near_n and near_e:
    offsets.append((1, 1))
  return offsets


def _adjacent_cell_id(cell, dlat, dlng):
  """Return the cell id offset by (dlat, dlng) from the given cell."""
  lng = cell // 1000 - 180 + dlng
  lat = cell % 1000 - 90 + dlat
  return (lng + 180) * 1000 + lat + 90


def _load_cell_ways(cell):
  """Load ways for a single 1-degree cell (cached, LRU-capped).

  BigQuery extract is primary; on failure falls back to Overpass for
  this cell's bbox only (result not cached).
  """
  if cell not in _CELL_WAYS_CACHE:
    try:
      _cache_cell_ways([cell])
    except Exception as e:
      print(f'BigQuery OSM surface lookup failed for cell {cell} ({str(e)[:80]}); falling back to Overpass')
      return _parse_ways(_query_overpass(_cell_bbox(cell)))
  # Refresh LRU position, then evict oldest beyond cap.
  _CELL_WAYS_CACHE[cell] = _CELL_WAYS_CACHE.pop(cell)
  while len(_CELL_WAYS_CACHE) > MAX_CACHED_CELLS:
    _CELL_WAYS_CACHE.pop(next(iter(_CELL_WAYS_CACHE)))
  return _CELL_WAYS_CACHE[cell]


def _load_cell_ways_transient(cell):
  """Load ways for a cell without caching (for border-adjacent cells)."""
  if cell in _CELL_WAYS_CACHE:
    return _CELL_WAYS_CACHE[cell]
  try:
    _cache_cell_ways([cell])
    return _CELL_WAYS_CACHE.pop(cell)
  except Exception as e:
    print(f'BigQuery OSM surface lookup failed for cell {cell} ({str(e)[:80]}); falling back to Overpass')
    return _parse_ways(_query_overpass(_cell_bbox(cell)))


def _query_overpass(bbox, timeout=OVERPASS_TIMEOUT_S):
  """Fetch highway ways with a surface tag inside a (s, w, n, e) bbox."""
  global _last_overpass_ts
  south, west, north, east = bbox
  query = (
      '[out:json][timeout:%d];'
      'way(%f,%f,%f,%f)[highway][surface];'
      'out geom;'
  ) % (timeout, south, west, north, east)
  # Some mirrors 429-block requests' default python-requests UA.
  headers = {'User-Agent': 'strava-report-pipeline/1.0'}

  for attempt in range(OVERPASS_RETRIES):
    elapsed = time.time() - _last_overpass_ts
    if elapsed < OVERPASS_MIN_INTERVAL_S:
      time.sleep(OVERPASS_MIN_INTERVAL_S - elapsed)

    url = OVERPASS_URLS[attempt % len(OVERPASS_URLS)]
    response = requests.get(
        url, params={'data': query}, headers=headers, timeout=timeout + 10
    )
    _last_overpass_ts = time.time()

    body = {}
    parse_ok = False
    if response.status_code == 200:
      try:
        body = response.json()
        parse_ok = True
      except ValueError:
        body = {}

    # Overpass mirrors fail in ways that all look like an empty result:
    # IP bans/rate limits as HTTP 200 with an 'error' key, broken instances
    # as an HTML error page, or as valid JSON with zero elements (e.g. a
    # partially loaded DB). Treat all of these as retryable so the next
    # mirror gets tried instead of silently degrading every route. With a
    # single mirror, or on the final attempt, an empty result is returned
    # as-is: some areas genuinely have no tagged ways.
    error_message = body.get('error')
    non_json_body = response.status_code == 200 and not parse_ok
    empty_from_multi_mirror = (
        response.status_code == 200
        and parse_ok
        and not body.get('elements')
        and len(OVERPASS_URLS) > 1
    )
    if non_json_body:
      reason = f'{response.status_code} non-JSON response'
    elif empty_from_multi_mirror:
      reason = '200 OK with empty result'
    else:
      reason = str(error_message or response.status_code)
    retryable = (
        response.status_code == 429
        or 500 <= response.status_code < 600
        or bool(error_message)
        or non_json_body
        or empty_from_multi_mirror
    )
    if retryable and attempt < OVERPASS_RETRIES - 1:
      delay = _retry_delay(response, attempt)
      print(f'Overpass failed ({reason[:80]}), retrying in {delay}s')
      time.sleep(delay)
      continue

    response.raise_for_status()
    elements = body.get('elements', [])
    if retryable and not elements:
      print(f'Overpass gave no usable result ({reason[:80]}); degrading to no surface data')
    return elements

  response.raise_for_status()


def _parse_ways(elements):
  """Extract (surface, [(lat, lng), ...]) tuples from an Overpass response."""
  ways = []
  for element in elements:
    if element.get('type') != 'way':
      continue
    surface = (element.get('tags') or {}).get('surface')
    geometry = [
        (pt['lat'], pt['lon'])
        for pt in (element.get('geometry') or [])
        if pt.get('lat') is not None and pt.get('lon') is not None
    ]
    if surface and len(geometry) >= 2:
      ways.append((surface, geometry))
  return ways


def _build_vertex_grid(ways):
  """Index way vertices into ~200 m grid cells for fast nearest-way lookup."""
  grid = {}
  for way_idx, (_, geometry) in enumerate(ways):
    for lat, lng in geometry:
      cell = (int(lat / _CELL_DEG), int(lng / _CELL_DEG))
      grid.setdefault(cell, []).append((way_idx, lat, lng))
  return grid


def _nearest_way_index(lat, lng, grid, tolerance_m):
  """Return the index of the way with the closest vertex within tolerance."""
  best_idx = None
  best_dist = tolerance_m
  cell_lat = int(lat / _CELL_DEG)
  cell_lng = int(lng / _CELL_DEG)
  for dlat in (-1, 0, 1):
    for dlng in (-1, 0, 1):
      for way_idx, vlat, vlng in grid.get((cell_lat + dlat, cell_lng + dlng), ()):
        dist = haversine_m((lat, lng), (vlat, vlng))
        if dist <= best_dist:
          best_dist = dist
          best_idx = way_idx
  return best_idx


def enrich_route_surface(points):
  """Estimate (surface_class, unpaved_pct) for a decoded route polyline.

  Returns (None, None) when the route has too little geometry, OSM coverage
  around it is too sparse, or both OSM sources fail.
  """
  if not points or len(points) < 2:
    return None, None
  try:
    sample = _downsample(points)

    # Group sample points by their 1-degree cell; match each cell's points
    # against that cell's ways only, keeping memory flat regardless of how
    # many cells a long route crosses.
    points_by_cell = {}
    for lat, lng in sample:
      cell = _cell_id(lat, lng)
      points_by_cell.setdefault(cell, []).append((lat, lng))

    attributed = 0
    unpaved = 0

    for cell, cell_points in points_by_cell.items():
      ways = _load_cell_ways(cell)
      grid = _build_vertex_grid(ways)

      for lat, lng in cell_points:
        adj_offsets = _adjacent_cell_offsets(lat, lng)
        if adj_offsets:
          # Border point: a way within tolerance may live across the
          # border, so also match against transiently-loaded adjacent cells.
          all_ways = list(ways)
          for dlat, dlng in adj_offsets:
            adj_cell = _adjacent_cell_id(cell, dlat, dlng)
            all_ways.extend(_load_cell_ways_transient(adj_cell))
          match_grid = _build_vertex_grid(all_ways)
          match_ways = all_ways
        else:
          match_grid = grid
          match_ways = ways
        way_idx = _nearest_way_index(lat, lng, match_grid, MATCH_TOLERANCE_M)
        if way_idx is not None:
          attributed += 1
          if surface_kind(match_ways[way_idx][0]) == 'unpaved':
            unpaved += 1

    if attributed < len(sample) * MIN_ATTRIBUTED_SHARE:
      return None, None

    unpaved_pct = round(100 * unpaved / attributed, 1)
    return surface_class_from_pct(unpaved_pct), unpaved_pct
  except (requests.RequestException, ValueError):
    return None, None
