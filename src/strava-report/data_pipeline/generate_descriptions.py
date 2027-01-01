#!/usr/bin/env python3
"""Generate LLM route descriptions for routes with empty descriptions (#77).

Reads routes from routes_features (QA dataset by default: repo guardrails
prohibit experimental writes to prod strava.*), enriches each with corridor
features from strava_osm.osm_points (US multi-region; route geometry passed
as a WKT parameter, same pattern as debug_route_surface_bq.py), prompts
Mistral few-shot with the owner's example style, and writes back only where
the description is still empty (generate-once caching).

Guardrails: --limit cost cap, thin-metadata fallback template (never invents
places), JSONL provenance log for later owner-approved prod promotion.

Run from data_pipeline/:
    python generate_descriptions.py --limit 5             # sample into QA
    python generate_descriptions.py --limit 5 --dry-run   # prompts only
    python generate_descriptions.py --regenerate          # re-run logged routes
"""

import argparse
import json
import math
import os
from datetime import datetime, timezone
from pathlib import Path

import requests
from google.cloud import bigquery, secretmanager

from strava_auth import PROJECT_ID
from surface_enrichment import haversine_m

ROUTES_DATASET = os.environ.get('ROUTES_DATASET', 'strava_qa')
ROUTES_TABLE = f'{PROJECT_ID}.{ROUTES_DATASET}.routes_features'
OSM_POINTS_TABLE = f'{PROJECT_ID}.strava_osm.osm_points'
EXTRACT_LOCATION = 'US'  # osm_points lives in the US multi-region
CORRIDOR_BUFFER_M = 1000
COL_BUFFER_M = 150  # cols must be on the road, not merely nearby (#77 review)
STOPS_BUFFER_M = 300  # cafes/water must be close enough to actually stop at
LOOP_THRESHOLD_M = 200
MAX_WKT_POINTS = 1000
MODEL = os.environ.get('MISTRAL_MODEL', 'mistral-medium-latest')
TEMPERATURE = float(os.environ.get('MISTRAL_TEMPERATURE', '0.4'))
MISTRAL_URL = 'https://api.mistral.ai/v1/chat/completions'
# Viewpoints/parks dropped from prompts: OSM carries no notability signal,
# they produced bird hides and balancing ponds (#77 batch review).
# Food/water re-added as "stops" with a tight on-route buffer and small caps.
DESCRIPTION_CATEGORIES = ('town', 'col', 'lake', 'food', 'water')
# None = no cap (every col climbed is named, per owner request).
MAX_NAMES_PER_CATEGORY = {'town': 4, 'col': None, 'lake': 3,
                          'food': 2, 'water': 1}
LOG_PATH = (Path(__file__).resolve().parents[3] / 'logs'
            / 'generated_descriptions.jsonl')

# Owner's target style, verbatim from #77 — few-shot examples for the prompt.
STYLE_EXAMPLES = [
    'A gorgeous scenic road loop out of Voiron climbing to the turquoise '
    'waters of Lake Paladru with high balcony views.',
    'A punchy workout linking three unique cols in the western folds of the '
    'Chartreuse mountains. Includes Col des milles martyrs.',
    'An incredible balcony loop along the vertical cliffs of the northern '
    'Vercors, looking out at the Isère Valley.',
    'A gorgeous, cycle-friendly, scenic road & path route from Beckenham '
    '(BR3 3AZ) to Reading University, with a stop in historic Windsor. '
    'Routes via Richmond Park, Bushy Park, the Thames Path, and Windsor '
    'Great Park, prioritizing safe cycleways.',
]

# shortcut: full osm_points scan per route (no cell prefilter) — ~0.1 GB per
# route, pennies at batch scale; add a cell IN (...) prefilter if this grows.
CORRIDOR_SQL = """
SELECT category, name, ST_Y(geog) AS lat, ST_X(geog) AS lng,
       ST_DISTANCE(geog, ST_GEOGFROMTEXT(@route_wkt)) AS dist_m
FROM `{osm_table}`
WHERE ST_DWITHIN(geog, ST_GEOGFROMTEXT(@route_wkt), @buffer_m)
  AND category IN ({categories})
"""


def within_buffer(pois, max_m):
  """Keep POIs within max_m of the route line (cols must be on-route)."""
  return [p for p in pois
          if p.get('dist_m') is not None and p['dist_m'] <= max_m]


def hilly_class(elevation_gain, distance_km):
  """Gain-per-km buckets; heuristic thresholds, tune against samples."""
  if not distance_km or distance_km <= 0:
    return None
  ratio = (elevation_gain or 0) / distance_km
  if ratio < 5:
    return 'flat'
  if ratio < 15:
    return 'rolling'
  if ratio < 30:
    return 'hilly'
  return 'mountainous'


def is_loop(coords):
  """coords: [[lat, lng], ...]; loop when start and end are close."""
  if len(coords) < 2:
    return False
  return haversine_m(tuple(coords[0]), tuple(coords[-1])) <= LOOP_THRESHOLD_M


def route_wkt(coords):
  """LINESTRING WKT from [[lat, lng], ...], sampled to MAX_WKT_POINTS."""
  step = max(1, len(coords) // MAX_WKT_POINTS)
  pts = ', '.join(f'{lng} {lat}' for lat, lng in coords[::step])
  return f'LINESTRING({pts})'


def _to_xy(lat, lng, ref_lat):
  """Equirectangular approximation to local meters (fine for ordering)."""
  return (lng * 111320 * math.cos(math.radians(ref_lat)), lat * 110540)


def order_by_progress(coords, pois):
  """Annotate POIs with progress_m along the route polyline and sort by it.

  Projects each POI onto the nearest segment (equirectangular local frame);
  BigQuery has no locate-point-along-line function, so this runs in Python.
  """
  if len(coords) < 2:
    return list(pois)
  ref_lat = sum(c[0] for c in coords) / len(coords)
  xy = [_to_xy(c[0], c[1], ref_lat) for c in coords]
  cum = [0.0]
  for i in range(1, len(xy)):
    cum.append(cum[-1] + math.hypot(xy[i][0] - xy[i - 1][0],
                                    xy[i][1] - xy[i - 1][1]))
  ordered = []
  for poi in pois:
    px, py = _to_xy(poi['lat'], poi['lng'], ref_lat)
    best_d2, best_progress = None, None
    for i in range(len(xy) - 1):
      ax, ay = xy[i]
      dx, dy = xy[i + 1][0] - ax, xy[i + 1][1] - ay
      seg_len2 = dx * dx + dy * dy
      t = 0.0 if seg_len2 == 0 else max(
          0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / seg_len2))
      d2 = (px - (ax + t * dx)) ** 2 + (py - (ay + t * dy)) ** 2
      if best_d2 is None or d2 < best_d2:
        best_d2 = d2
        best_progress = cum[i] + t * math.sqrt(seg_len2)
    annotated = dict(poi)
    annotated['progress_m'] = round(best_progress) if best_progress else None
    ordered.append(annotated)
  return sorted(ordered,
                key=lambda p: (p['progress_m'] is None, p['progress_m']))


def pick_evenly(items, cap):
  """Evenly spaced subset (first..last) so capped lists span the whole
  route instead of clustering at the start. None cap = keep all."""
  if cap is None or len(items) <= cap:
    return items
  if cap == 1:
    return [items[len(items) // 2]]
  return [items[round(i * (len(items) - 1) / (cap - 1))] for i in range(cap)]


def nearest_town(poi, towns, max_m=5000):
  """Name of the closest named town within max_m — lets prompts say
  'stop at X in Y' instead of naming a bare café."""
  best, best_d = None, max_m
  for town in towns:
    d = haversine_m((poi['lat'], poi['lng']), (town['lat'], town['lng']))
    if d < best_d:
      best, best_d = town['name'], d
  return best


def build_messages(route, hilly, loop, features):
  """Few-shot system prompt (owner's examples) + structured route metadata."""
  examples = '\n'.join(f'- {e}' for e in STYLE_EXAMPLES)
  system = (
      'You write short, evocative descriptions for cycling routes, in the '
      'style of these examples:\n' + examples + '\n\n'
      'Rules:\n'
      '- 2-4 sentences, maximum 100 words.\n'
      '- Only name places that appear in the route data provided. Never '
      'invent towns, cols, lakes, stops or landmarks.\n'
      '- Name every col provided — cols are the route highlights. Name '
      'lakes and stops (cafés, water points) when provided; a stop\'s '
      'town is shown in parentheses — mention it (e.g. "stop at Le '
      'Tertre in Le Barcarès").\n'
      '- Mention at most 3 towns.\n'
      '- Structure: ride character and terrain first, then the cols '
      'climbed, then stops and places along the way.\n'
      '- Do not repeat raw numbers from the data (distance, elevation '
      'gain) — interpret them instead.\n'
      '- Never add attributes not present in the data (coastal, historic, '
      'medieval, quiet, scenic) unless evident from the provided names.\n'
      '- Evocative but factual: terrain, ride character, named features.\n'
      '- If few named features are provided, focus on terrain and ride '
      'character instead of places.\n'
      'Output only the description text, nothing else.')
  lines = [f"Route: {route.get('name') or 'Unnamed route'}"]
  if route.get('distance_km'):
    lines.append(
        f"Distance: {route['distance_km']:.0f} km with "
        f"{route.get('elevation_gain') or 0:.0f} m of elevation gain "
        f"({hilly or 'unknown'} terrain)")
  else:
    lines.append(f"Terrain: {hilly or 'unknown'}")
  shape_line = f"Shape: {'loop' if loop else 'point-to-point'}"
  if route.get('city'):
    shape_line += f", starting in {route['city']}"
    if route.get('country'):
      shape_line += f", {route['country']}"
  lines.append(shape_line)
  surface = (route.get('surface_class') or 'unknown').replace('_', ' ')
  lines.append(f"Surface: {surface}")
  for category, label in (('town', 'Towns and villages along the route, '
                                    'in order'),
                          ('col', 'Named cols the route actually climbs'),
                          ('lake', 'Named lakes'),
                          ('food', 'Cafés and food stops near the route, '
                                   'in order'),
                          ('water', 'Water refill points near the route')):
    names = [
        f['name'] + (f" ({f['town']})"
                     if category in ('food', 'water') and f.get('town')
                     else '')
        for f in features.get(category, []) if f.get('name')]
    cap = MAX_NAMES_PER_CATEGORY[category]
    shown = pick_evenly(names, cap)
    suffix = (f' (+{len(names) - len(shown)} more)'
              if cap is not None and len(names) > len(shown) else '')
    lines.append(f"{label}: {', '.join(shown)}{suffix}"
                 if shown else f"{label}: none recorded")
  return [
      {'role': 'system', 'content': system},
      {'role': 'user', 'content': '\n'.join(lines) + '\n\nWrite the description.'},
  ]


def fallback_description(route, hilly, loop):
  """Template from existing data only — used when no named features exist."""
  shape = 'loop' if loop else 'point-to-point ride'
  distance = route.get('distance_km')
  text = (f"A {distance:.0f} km {shape}" if distance else f"A {shape}")
  text += f" from {route.get('city') or 'the start town'}"
  if hilly and route.get('elevation_gain'):
    text += (f" with {route['elevation_gain']:.0f} m of climbing "
             f"({hilly} terrain)")
  if route.get('surface_class'):
    text += f", mostly {route['surface_class'].replace('_', ' ')}"
  return text + '.'


def logged_route_keys(path=LOG_PATH):
  """Route keys we previously generated — the only safe regenerate set."""
  keys = set()
  if path.exists():
    for line in path.read_text().splitlines():
      if line.strip():
        keys.add(json.loads(line)['route_key'])
  return keys


def load_mistral_key():
  """The mistral-api-key secret payload is the raw key string, not JSON."""
  client = secretmanager.SecretManagerServiceClient()
  name = f'projects/{PROJECT_ID}/secrets/mistral-api-key/versions/latest'
  response = client.access_secret_version(request={'name': name})
  return response.payload.data.decode('UTF-8').strip()


def ask_mistral(messages, api_key):
  response = requests.post(
      MISTRAL_URL,
      headers={'Authorization': f'Bearer {api_key}'},
      json={'model': MODEL, 'messages': messages,
            'temperature': TEMPERATURE, 'max_tokens': 300},
      timeout=60)
  response.raise_for_status()
  return response.json()['choices'][0]['message']['content'].strip()


def fetch_corridor_features(client, wkt):
  job = client.query(
      CORRIDOR_SQL.format(
          osm_table=OSM_POINTS_TABLE,
          categories=', '.join(f"'{c}'" for c in DESCRIPTION_CATEGORIES)),
      location=EXTRACT_LOCATION,
      job_config=bigquery.QueryJobConfig(query_parameters=[
          bigquery.ScalarQueryParameter('route_wkt', 'STRING', wkt),
          bigquery.ScalarQueryParameter('buffer_m', 'INT64',
                                        CORRIDOR_BUFFER_M),
      ]))
  return [dict(row) for row in job.result()]


def main():
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument('--limit', type=int, default=5,
                      help='Max routes to process (default: %(default)s)')
  parser.add_argument('--route-key', default=None,
                      help='Process a single route instead of sampling')
  parser.add_argument('--dry-run', action='store_true',
                      help='Print prompts without calling Mistral or writing')
  parser.add_argument('--regenerate', action='store_true',
                      help='Re-run only routes in the provenance log (never '
                           'overwrites source descriptions)')
  parser.add_argument('--keys-file', default=None,
                      help='File of route keys to process; intersected with '
                           'the provenance log, so source descriptions are '
                           'never touched')
  args = parser.parse_args()

  client = bigquery.Client(project=PROJECT_ID)
  params = [bigquery.ScalarQueryParameter('limit', 'INT64', args.limit)]
  if args.regenerate or args.keys_file:
    keys = logged_route_keys()
    if args.keys_file:
      with open(args.keys_file) as handle:
        keys &= {line.strip() for line in handle if line.strip()}
    if not keys:
      raise SystemExit('No logged generations found — nothing to regenerate')
    where = 'route_key IN UNNEST(@logged_keys) AND coords_json IS NOT NULL'
    params.append(bigquery.ArrayQueryParameter('logged_keys', 'STRING',
                                               sorted(keys)))
  else:
    where = ("(description IS NULL OR description = '') "
             "AND coords_json IS NOT NULL")
  if args.route_key:
    where += ' AND route_key = @route_key'
    params.append(bigquery.ScalarQueryParameter('route_key', 'STRING',
                                                args.route_key))
  select = f"""
    SELECT route_key, name, description, distance_km, elevation_gain,
           coords_json, city, country, surface_class
    FROM `{ROUTES_TABLE}`
    WHERE {where}
    ORDER BY RAND()
    LIMIT @limit
  """
  routes = [dict(row) for row in client.query(
      select, job_config=bigquery.QueryJobConfig(query_parameters=params)
  ).result()]
  if not routes:
    raise SystemExit('No routes with empty descriptions found')
  print(f'{len(routes)} candidate routes from {ROUTES_TABLE}')

  api_key = None if args.dry_run else load_mistral_key()
  LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

  for route in routes:
    coords = json.loads(route['coords_json'])
    hilly = hilly_class(route['elevation_gain'], route['distance_km'])
    loop = is_loop(coords)
    pois = fetch_corridor_features(client, route_wkt(coords))
    features = {}
    for category in DESCRIPTION_CATEGORIES:
      category_pois = [p for p in pois if p['category'] == category]
      if category == 'col':
        category_pois = within_buffer(category_pois, COL_BUFFER_M)
      elif category in ('food', 'water'):
        category_pois = within_buffer(category_pois, STOPS_BUFFER_M)
      features[category] = (order_by_progress(coords, category_pois)
                            if category in ('town', 'food')
                            else category_pois)

    # Annotate stops with their nearest town so prompts can say
    # "stop at X in Y" (owner request, #77 review).
    towns = [f for f in features.get('town', []) if f.get('name')]
    for category in ('food', 'water'):
      for poi in features.get(category, []):
        if poi.get('name'):
          poi['town'] = nearest_town(poi, towns)

    named = [f for cat in features.values() for f in cat if f.get('name')]
    if not named:
      description = fallback_description(route, hilly, loop)
      model = 'fallback'
    elif args.dry_run:
      description = None
      model = MODEL
    else:
      description = ask_mistral(
          build_messages(route, hilly, loop, features), api_key)
      model = MODEL

    print(f"\n--- {route['name']} ({route['route_key']})")
    print(f"    hilly={hilly} loop={loop} "
          f"features={ {c: len(v) for c, v in features.items()} }")
    if args.dry_run and named:
      for message in build_messages(route, hilly, loop, features):
        print(message['content'][:600])
    else:
      print(f"    [{model}] {description}")

    if args.dry_run:
      continue
    # Regenerate/keys-file only ever select logged route keys, so dropping
    # the empty-description guard here cannot touch source descriptions.
    guard = '' if (args.regenerate or args.keys_file) else \
        "AND (description IS NULL OR description = '')"
    client.query(
        f"UPDATE `{ROUTES_TABLE}` SET description = @description "
        f"WHERE route_key = @route_key {guard}",
        job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter('description', 'STRING',
                                          description),
            bigquery.ScalarQueryParameter('route_key', 'STRING',
                                          route['route_key']),
        ])).result()
    with open(LOG_PATH, 'a') as handle:
      handle.write(json.dumps({
          'route_key': route['route_key'], 'model': model,
          'description': description,
          'generated_at': datetime.now(timezone.utc).isoformat(),
      }) + '\n')


if __name__ == '__main__':
  main()
