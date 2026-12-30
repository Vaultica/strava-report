"""BigQuery client and queries for the weather API."""

import json
import os
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from google.cloud import bigquery

PROJECT_ID = 'secret-compass-181513'
DATASET = os.environ.get('ROUTES_DATASET', 'strava')

_client = None


def get_client() -> bigquery.Client:
    global _client
    if _client is None:
        _client = bigquery.Client(project=PROJECT_ID)
    return _client


def query(sql: str) -> list[dict]:
    """Execute a BigQuery query and return rows as dicts."""
    client = get_client()
    job = client.query(sql)
    return [dict(row) for row in job.result()]


def get_windows(days: int = 7, min_score: float = 0, start_hour: int = None) -> list[dict]:
    """Top 3 windows per route per day, sorted by score.

    Returns multiple slots per route per day so the client can filter
    by time (now, +2h, +6h, tomorrow). The 6-12h constraint applies
    only to get_routes() best_window suggestions.
    """
    hour_filter = f"AND EXTRACT(HOUR FROM w.slot_start) = {start_hour}" if start_hour is not None else ""
    sql = f"""
    SELECT
        w.route_id,
        r.name as route_name,
        CAST(DATE(w.slot_start) AS STRING) as day,
        w.slot_start,
        w.slot_end,
        w.score,
        w.precip_prob,
        w.precip_mm,
        w.wind_kmh,
        w.gust_kmh,
        w.temp_c,
        w.weather_code,
        w.is_day,
        w.flags
    FROM `{PROJECT_ID}.{DATASET}.route_weather_windows` w
    JOIN `{PROJECT_ID}.{DATASET}.routes_features` r
      ON r.route_key = w.route_id
    -- Keep rides already in progress and the entire last selectable day.
    WHERE w.slot_end >= CURRENT_TIMESTAMP()
      AND DATE(w.slot_start) <= DATE_ADD(CURRENT_DATE(), INTERVAL {days} DAY)
      AND w.score >= {min_score}
      AND r.name IS NOT NULL
      AND r.distance_km IS NOT NULL
      -- App hides pre-9am slots (home_screen.dart _defaultStartHour, UTC hours).
      -- Apply here BEFORE the top-3 QUALIFY so routes whose best slots are all
      -- pre-9am keep their post-9am options instead of vanishing for the day.
      AND EXTRACT(HOUR FROM w.slot_start) >= 9
      {hour_filter}
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY w.route_id, DATE(w.slot_start)
      ORDER BY w.score DESC, w.slot_start
    ) <= 3
      -- Always keep slots overlapping [now, now+6h] so the app's time chips
      -- (now/+2h/+6h) never lose the current slot to top-3 truncation (#90).
      OR (w.slot_end > CURRENT_TIMESTAMP()
          AND w.slot_start < TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 6 HOUR))
    ORDER BY day, score DESC
    """
    return query(sql)


def get_route_windows(route_id: str, day: str = None) -> list[dict]:
    """All slots for one route on a given day."""
    day_filter = f"AND DATE(slot_start) = '{day}'" if day else ""
    sql = f"""
    SELECT
        w.route_id,
        r.name as route_name,
        CAST(DATE(w.slot_start) AS STRING) as day,
        w.slot_start,
        w.slot_end,
        w.score,
        w.precip_prob,
        w.precip_mm,
        w.wind_kmh,
        w.gust_kmh,
        w.temp_c,
        w.weather_code,
        w.is_day,
        w.flags
    FROM `{PROJECT_ID}.{DATASET}.route_weather_windows` w
    JOIN `{PROJECT_ID}.{DATASET}.routes_features` r
      ON r.route_key = w.route_id
    WHERE w.route_id = '{route_id}'
      AND r.name IS NOT NULL
      {day_filter}
    ORDER BY w.slot_start
    """
    return query(sql)


def _sample_geometry(coords_json: str, max_points: int = 24) -> list[list[float]]:
    """Sample coords_json ([lat, lon] pairs) down to ~max_points for list-card mini maps (#79)."""
    if not coords_json:
        return []
    coords = json.loads(coords_json)
    n = len(coords)
    if n == 0:
        return []
    step = max(1, n // max_points)
    return [
        [round(coords[i][0], 5), round(coords[i][1], 5)]
        for i in range(0, n, step)
    ][:max_points]


def get_routes(speed_multiplier: float = 1.0, lat: float = None, lon: float = None, radius_km: float = None) -> list[dict]:
    """All routes with their best upcoming window and predicted speed.

    If lat/lon/radius_km are provided, filters to routes within radius_km
    of the given point using ST_DWITHIN on route_geog.
    Includes a simplified geometry polyline (~24 points) for list-card mini maps (#79).
    """
    geo_filter = ""
    if lat is not None and lon is not None and radius_km is not None:
        radius_m = radius_km * 1000
        geo_filter = f"AND ST_DWITHIN(r.route_geog, ST_GEOGPOINT({lon}, {lat}), {radius_m})"

    sql = f"""
    WITH best_windows AS (
      SELECT
        route_id,
        slot_start,
        slot_end,
        score,
        precip_prob,
        precip_mm,
        wind_kmh,
        gust_kmh,
        temp_c,
        weather_code,
        is_day,
        flags,
        ROW_NUMBER() OVER (
          PARTITION BY route_id
          ORDER BY score DESC, slot_start
        ) as rn
      FROM `{PROJECT_ID}.{DATASET}.route_weather_windows`
      WHERE slot_start >= CURRENT_TIMESTAMP()
        AND EXTRACT(HOUR FROM slot_start) BETWEEN 6 AND 12
    )
    SELECT
        r.route_key as route_id,
        r.name as route_name,
        r.source,
        r.external_url,
        r.distance_km,
        r.elevation_gain,
        r.start_lat,
        r.start_lng,
        r.type_label,
        r.surface_class,
        r.coords_json,
        round(ps.predicted_speed_kmh * {speed_multiplier}, 1) as predicted_speed_kmh,
        ps.speed_confidence,
        IF(w.route_id IS NULL, NULL,
          STRUCT(
            w.route_id,
            r.name as route_name,
            CAST(DATE(w.slot_start) AS STRING) as day,
            w.slot_start,
            w.slot_end,
            w.score,
            w.precip_prob,
            w.precip_mm,
            w.wind_kmh,
            w.gust_kmh,
            w.temp_c,
            w.weather_code,
            w.is_day,
            w.flags
          )
        ) as best_window
    FROM `{PROJECT_ID}.{DATASET}.routes_features` r
    LEFT JOIN `{PROJECT_ID}.{DATASET}.route_predicted_speed` ps
      ON ps.route_key = r.route_key
    LEFT JOIN best_windows w
      ON w.route_id = r.route_key AND w.rn = 1
    WHERE 1=1 {geo_filter}
      AND r.name IS NOT NULL
      AND r.distance_km IS NOT NULL
    ORDER BY w.score DESC NULLS LAST
    """
    rows = query(sql)
    for row in rows:
        row['geometry'] = _sample_geometry(row.pop('coords_json', None))
    return rows


def get_alerts() -> list[dict]:
    """Alert history."""
    sql = f"""
    SELECT
        alert_id,
        route_id,
        rule_id,
        slot_start,
        score,
        created_at,
        notified_at
    FROM `{PROJECT_ID}.{DATASET}.weather_alerts`
    ORDER BY created_at DESC
    LIMIT 100
    """
    return query(sql)


def _sql_literal(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)


def _get_route_for_score(route_id: str) -> dict | None:
    route_sql = f"""
    SELECT
        r.route_key,
        r.distance_km,
        r.coords_json,
        ps.predicted_speed_kmh,
        ps.speed_confidence
    FROM `{PROJECT_ID}.{DATASET}.routes_features` r
    LEFT JOIN `{PROJECT_ID}.{DATASET}.route_predicted_speed` ps
      ON ps.route_key = r.route_key
    WHERE r.route_key = {_sql_literal(route_id)}
    """
    route_rows = query(route_sql)
    return route_rows[0] if route_rows else None


def get_ride_score(
    route_id: str,
    start_time: datetime,
    speed_multiplier: float = 1.0,
    *,
    route: dict | None = None,
    weather_rows: list[dict] | None = None,
) -> dict:
    """Time-aware ride score for a route given a start time.

    Computes when the rider reaches each of the 5 route segments based on
    predicted speed, looks up weather at each arrival, scores each segment,
    and returns a weighted overall score with per-segment breakdown.
    """
    if route is None:
        route = _get_route_for_score(route_id)
    if route is None:
        return {'error': 'Route not found'}

    distance_km = route['distance_km']
    if distance_km is None:
        return {'error': 'Route has no distance data'}
    base_speed = route.get('predicted_speed_kmh') or 20.0  # fallback 20 km/h
    effective_speed = base_speed * speed_multiplier
    total_hours = distance_km / effective_speed if effective_speed > 0 else 1.0

    if weather_rows is None:
        weather_sql = f"""
        SELECT
            segment_index,
            location_lat,
            location_lon,
            forecast_time,
            temp_c,
            precip_prob,
            precip_mm,
            wind_kmh,
            wind_direction,
            gust_kmh,
            weather_code,
            is_day
        FROM `{PROJECT_ID}.{DATASET}.stg_weather__hourly`
        WHERE route_id = {_sql_literal(route_id)}
          AND forecast_time >= TIMESTAMP('{start_time.isoformat()}')
          AND forecast_time <= TIMESTAMP_ADD(TIMESTAMP('{start_time.isoformat()}'), INTERVAL {int(total_hours * 3600) + 7200} SECOND)
        ORDER BY segment_index, forecast_time
        """
        weather_rows = query(weather_sql)

    # Group weather by segment
    weather_by_segment: dict[int, list[dict]] = {}
    for row in weather_rows:
        seg = row['segment_index']
        weather_by_segment.setdefault(seg, []).append(row)

    seg_indices = sorted(weather_by_segment.keys())
    num_segments = len(seg_indices)
    if num_segments == 0:
        return {
            'route_id': route_id,
            'start_time': start_time.isoformat(),
            'total_duration_hours': round(total_hours, 2),
            'predicted_speed_kmh': round(effective_speed, 1),
            'speed_confidence': route.get('speed_confidence'),
            'overall_score': 0.0,
            'segments': [],
        }

    # Compute travel bearing per segment from midpoint coordinates.
    # Bearing from segment i's midpoint to segment i+1's midpoint.
    # Last segment reuses the previous bearing.
    import math

    def bearing_deg(lat1, lon1, lat2, lon2):
        """Initial bearing from point 1 to point 2, degrees 0-360."""
        lat1_r, lat2_r = math.radians(lat1), math.radians(lat2)
        dlon = math.radians(lon2 - lon1)
        y = math.sin(dlon) * math.cos(lat2_r)
        x = (math.cos(lat1_r) * math.sin(lat2_r)
             - math.sin(lat1_r) * math.cos(lat2_r) * math.cos(dlon))
        return (math.degrees(math.atan2(y, x)) + 360) % 360

    # Get representative location per segment (from first forecast row)
    seg_locations = {}
    for seg_idx in seg_indices:
        row = weather_by_segment[seg_idx][0]
        if row.get('location_lat') is not None and row.get('location_lon') is not None:
            seg_locations[seg_idx] = (row['location_lat'], row['location_lon'])

    seg_bearings = {}
    for i, seg_idx in enumerate(seg_indices):
        if seg_idx not in seg_locations:
            continue
        lat1, lon1 = seg_locations[seg_idx]
        # Find next segment with a location
        next_loc = None
        for j in range(i + 1, len(seg_indices)):
            if seg_indices[j] in seg_locations:
                next_loc = seg_locations[seg_indices[j]]
                break
        if next_loc:
            seg_bearings[seg_idx] = bearing_deg(lat1, lon1, *next_loc)
        elif i > 0 and seg_indices[i - 1] in seg_bearings:
            seg_bearings[seg_idx] = seg_bearings[seg_indices[i - 1]]

    def classify_wind(travel_bearing, wind_from_direction):
        """Classify wind relative to travel direction.

        wind_from_direction: meteorological convention — direction wind comes FROM.
        Returns (relative_angle, classification).
        """
        if travel_bearing is None or wind_from_direction is None:
            return None, None
        # Angle between travel direction and where wind comes from
        angle = abs((travel_bearing - wind_from_direction + 180) % 360 - 180)
        if angle < 45:
            return round(angle, 1), 'headwind'
        elif angle > 135:
            return round(angle, 1), 'tailwind'
        else:
            return round(angle, 1), 'crosswind'

    # For each segment, find forecast closest to arrival time and score it
    segments = []
    total_weighted_score = 0.0
    total_weight = 0.0

    for i, seg_idx in enumerate(seg_indices):
        # Arrival time: fraction of total duration based on segment position
        fraction = i / max(1, num_segments - 1) if num_segments > 1 else 0.0
        arrival = start_time + timedelta(hours=total_hours * fraction)

        forecasts = weather_by_segment.get(seg_idx, [])
        if not forecasts:
            continue

        # Find forecast closest to arrival time
        closest = min(forecasts, key=lambda f: abs((f['forecast_time'] - arrival).total_seconds()))

        # Score using same formula as route_weather_windows
        # Comfort zone: 15-25C, gradual penalty outside
        temp_c = closest.get('temp_c') or 20.0
        precip_prob = closest.get('precip_prob') or 0
        precip_mm = closest.get('precip_mm') or 0.0
        wind_kmh = closest.get('wind_kmh') or 0.0
        gust_kmh = closest.get('gust_kmh') or 0.0
        wind_direction = closest.get('wind_direction')

        temp_penalty = 0.0
        if temp_c < 15:
            temp_penalty = (15 - temp_c) * 0.5
        elif temp_c > 25:
            temp_penalty = (temp_c - 25) * 0.4

        raw_score = (
            10
            - 0.06 * precip_prob
            - 2.0 * precip_mm
            - 0.10 * max(0, wind_kmh - 15)
            - 0.15 * max(0, gust_kmh - 30)
            - temp_penalty
            - (2.5 if closest.get('is_day') == 0 else 0.0)  # darkness penalty (#96)
        )

        # Relative wind classification
        travel_bearing = seg_bearings.get(seg_idx)
        rel_angle, rel_wind = classify_wind(travel_bearing, wind_direction)

        # Wind adjustment: headwind penalises, tailwind boosts.
        # Scaled by wind speed — stronger wind = bigger effect.
        wind_adjustment = 0.0
        if rel_wind == 'headwind' and wind_kmh > 0:
            wind_adjustment = -0.12 * wind_kmh   # 20km/h headwind = -2.4
        elif rel_wind == 'tailwind' and wind_kmh > 0:
            wind_adjustment = 0.06 * wind_kmh    # 20km/h tailwind = +1.2

        score = max(0, min(10, raw_score + wind_adjustment))

        # Weight: equal weights across all segments
        weight = 1.0 / num_segments
        total_weighted_score += score * weight
        total_weight += weight

        segments.append({
            'segment_index': seg_idx,
            'arrival_time': arrival.isoformat(),
            'forecast_time': closest['forecast_time'].isoformat(),
            'score': round(score, 2),
            'temp_c': temp_c,
            'precip_prob': precip_prob,
            'precip_mm': precip_mm,
            'wind_kmh': wind_kmh,
            'wind_direction': wind_direction,
            'travel_bearing': round(travel_bearing, 1) if travel_bearing is not None else None,
            'relative_wind_angle': rel_angle,
            'relative_wind': rel_wind,
            'gust_kmh': gust_kmh,
            'weather_code': closest.get('weather_code'),
            'is_day': closest.get('is_day'),
        })

    overall_score = round(total_weighted_score / total_weight, 2) if total_weight > 0 else 0.0

    return {
        'route_id': route_id,
        'start_time': start_time.isoformat(),
        'total_duration_hours': round(total_hours, 2),
        'predicted_speed_kmh': round(effective_speed, 1),
        'speed_confidence': route.get('speed_confidence'),
        'overall_score': overall_score,
        'segments': segments,
    }


_TREND_REQUIRED_FIELDS = (
    'location_lat', 'location_lon', 'temp_c', 'precip_prob', 'precip_mm',
    'wind_kmh', 'wind_direction', 'gust_kmh', 'weather_code', 'is_day',
)


def _as_utc(value) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('Timezone-aware datetime required')
    return value.astimezone(timezone.utc)


def _trend_coverage_error(rows, expected_segments, expected_forecast_times):
    by_segment = {}
    for row in rows:
        by_segment.setdefault(row['segment_index'], []).append(row)
    if set(by_segment) != set(expected_segments):
        return 'segment coverage differs from the current route'

    for segment, segment_rows in by_segment.items():
        times = sorted({_as_utc(row['forecast_time']) for row in segment_rows})
        if (
            times != expected_forecast_times
            or len(segment_rows) != len(expected_forecast_times)
        ):
            return f'segment {segment} has incomplete or duplicate forecast hours'

    missing = sorted({
        field
        for row in rows
        for field in _TREND_REQUIRED_FIELDS
        if row.get(field) is None
    })
    if missing:
        return f"missing required fields: {', '.join(missing)}"
    return None


@lru_cache(maxsize=128)
def _get_score_trend_cached(
    route_id: str,
    start_time: str,
    speed_multiplier: float,
    days: int,
    as_of: str,
) -> dict:
    start = _as_utc(start_time)
    cutoff = _as_utc(as_of)
    route = _get_route_for_score(route_id)
    if route is None:
        return {'error': 'Route not found'}
    if route['distance_km'] is None:
        return {'error': 'Route has no distance data'}

    current = get_ride_score(
        route_id,
        start,
        speed_multiplier,
        route=route,
    )
    if 'error' in current:
        return current

    response = {
        'route_id': route_id,
        'start_time': start.isoformat(),
        'as_of': cutoff.isoformat(),
        'speed_multiplier': speed_multiplier,
    }
    expected_segments = {
        segment['segment_index'] for segment in current['segments']
    }
    if not expected_segments:
        return {
            **response,
            'coverage_status': 'unavailable',
            'points': [],
            'exclusions': [],
        }

    base_speed = route.get('predicted_speed_kmh') or 20.0
    effective_speed = base_speed * speed_multiplier
    total_hours = route['distance_km'] / effective_speed if effective_speed > 0 else 1.0
    upper_seconds = int(total_hours * 3600) + 7200
    history_start = cutoff - timedelta(days=days)
    forecast_end = start + timedelta(seconds=upper_seconds)
    first_forecast = start.replace(minute=0, second=0, microsecond=0)
    if first_forecast < start:
        first_forecast += timedelta(hours=1)
    expected_forecast_times = []
    forecast = first_forecast
    while forecast <= forecast_end:
        expected_forecast_times.append(forecast)
        forecast += timedelta(hours=1)

    history_sql = f"""
    SELECT
        route_id,
        ingested_at,
        segment_index,
        location_lat,
        location_lon,
        forecast_time,
        temp_c,
        precip_prob,
        precip_mm,
        wind_kmh,
        wind_direction,
        gust_kmh,
        weather_code,
        is_day
    FROM `{PROJECT_ID}.{DATASET}.raw_hourly_forecast`
    WHERE route_id = {_sql_literal(route_id)}
      AND forecast_time >= TIMESTAMP('{start.isoformat()}')
      AND forecast_time <= TIMESTAMP_ADD(TIMESTAMP('{start.isoformat()}'), INTERVAL {upper_seconds} SECOND)
      AND ingested_at >= TIMESTAMP('{history_start.isoformat()}')
      AND ingested_at <= TIMESTAMP('{cutoff.isoformat()}')
      AND segment_index IS NOT NULL
    ORDER BY ingested_at, segment_index, forecast_time
    """

    grouped = {}
    for row in query(history_sql):
        if row.get('route_id') not in (None, route_id):
            continue
        ingested = _as_utc(row['ingested_at'])
        forecast = _as_utc(row['forecast_time'])
        if not history_start <= ingested <= cutoff:
            continue
        if not start <= forecast <= forecast_end:
            continue
        normalized = dict(row, ingested_at=ingested, forecast_time=forecast)
        grouped.setdefault(ingested, []).append(normalized)

    points = []
    exclusions = []
    for ingested in sorted(grouped):
        vintage_rows = grouped[ingested]
        reason = _trend_coverage_error(
            vintage_rows,
            expected_segments,
            expected_forecast_times,
        )
        if reason:
            exclusions.append({
                'ingested_at': ingested.isoformat(),
                'reason': reason,
            })
            continue
        scored = get_ride_score(
            route_id,
            start,
            speed_multiplier,
            route=route,
            weather_rows=vintage_rows,
        )
        if 'error' in scored:
            return scored
        points.append({
            'ingested_at': ingested.isoformat(),
            'overall_score': scored['overall_score'],
            'segment_count': len(scored['segments']),
        })

    if exclusions:
        coverage_status = 'partial'
    elif points:
        coverage_status = 'complete'
    else:
        coverage_status = 'empty'
    return {
        **response,
        'coverage_status': coverage_status,
        'points': points,
        'exclusions': exclusions,
    }


def get_score_trend(
    route_id: str,
    start_time: datetime,
    speed_multiplier: float = 1.0,
    days: int = 7,
    *,
    as_of=None,
) -> dict:
    speed_multiplier = float(speed_multiplier)
    days = int(days)
    if not 0.5 <= speed_multiplier <= 2.0:
        raise ValueError('speed_multiplier must be between 0.5 and 2.0')
    if not 1 <= days <= 7:
        raise ValueError('days must be between 1 and 7')

    start = _as_utc(start_time)
    current_time = _as_utc(as_of if as_of is not None else datetime.now(timezone.utc))
    bucket = current_time.replace(
        minute=(current_time.minute // 15) * 15,
        second=0,
        microsecond=0,
    )
    effective_as_of = min(bucket, start)
    return _get_score_trend_cached(
        route_id,
        start.isoformat(),
        speed_multiplier,
        days,
        effective_as_of.isoformat(),
    )


def get_route_detail(route_id: str) -> dict:
    """Route detail with paired lat/lon/elevation points for map + profile chart.

    Pairs coords_json with elevations_json using the same sampling contract
    as the web dashboard: step = max(1, N // 150), sample coords at indexes
    0, step, 2*step, ... and zip with the stored elevations.
    """
    sql = f"""
    SELECT
        route_key,
        name,
        description,
        coords_json,
        elevations_json
    FROM `{PROJECT_ID}.{DATASET}.routes_features`
    WHERE route_key = '{route_id}'
    """
    rows = query(sql)
    if not rows:
        return {'error': 'Route not found'}
    row = rows[0]

    coords_json = row.get('coords_json')
    elevations_json = row.get('elevations_json')
    if not coords_json or not elevations_json:
        return {
            'route_id': route_id,
            'name': row['name'],
            'description': row.get('description'),
            'points': [],
        }

    coords = json.loads(coords_json)
    elevations = json.loads(elevations_json)
    n = len(coords)
    step = max(1, n // 150)
    sampled_indexes = list(range(0, n, step))

    # Pair sampled coords with elevations (they should have matching length)
    points = []
    for i, idx in enumerate(sampled_indexes):
        if i >= len(elevations):
            break
        lat, lon = coords[idx][0], coords[idx][1]
        elev = elevations[i]
        # Clamp negative elevations — EU-DEM datum artifacts below sea level
        # are noise for cycling (e.g. -19m in the Thames valley).
        if elev is not None and elev < 0:
            elev = 0.0
        points.append({
            'lat': round(lat, 6),
            'lon': round(lon, 6),
            'elevation': elev,
        })

    return {
        'route_id': route_id,
        'name': row['name'],
        'description': row.get('description'),
        'points': points,
    }
