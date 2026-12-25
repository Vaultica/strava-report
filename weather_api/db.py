"""BigQuery client and queries for the weather API."""

import json
import os
from datetime import datetime, timedelta, timezone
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
    """Best window per route per day, sorted by score."""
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
        w.flags
    FROM `{PROJECT_ID}.{DATASET}.route_weather_windows` w
    JOIN `{PROJECT_ID}.{DATASET}.routes_features` r
      ON r.route_key = w.route_id
    WHERE w.slot_start >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {days} DAY)
      AND w.score >= {min_score}
      {hour_filter}
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY w.route_id, DATE(w.slot_start)
      ORDER BY w.score DESC
    ) = 1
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
        w.flags
    FROM `{PROJECT_ID}.{DATASET}.route_weather_windows` w
    JOIN `{PROJECT_ID}.{DATASET}.routes_features` r
      ON r.route_key = w.route_id
    WHERE w.route_id = '{route_id}'
      {day_filter}
    ORDER BY w.slot_start
    """
    return query(sql)


def get_routes(speed_multiplier: float = 1.0) -> list[dict]:
    """All routes with their best upcoming window and predicted speed.

    The best_window score is the time-aware ride score (same as
    get_ride_score) computed at the window's slot_start, so the list
    and route detail show consistent scores.
    """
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
        flags,
        ROW_NUMBER() OVER (
          PARTITION BY route_id
          ORDER BY score DESC, slot_start
        ) as rn
      FROM `{PROJECT_ID}.{DATASET}.route_weather_windows`
      WHERE slot_start >= CURRENT_TIMESTAMP()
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
            w.flags
          )
        ) as best_window
    FROM `{PROJECT_ID}.{DATASET}.routes_features` r
    LEFT JOIN `{PROJECT_ID}.{DATASET}.route_predicted_speed` ps
      ON ps.route_key = r.route_key
    LEFT JOIN best_windows w
      ON w.route_id = r.route_key AND w.rn = 1
    ORDER BY w.score DESC NULLS LAST
    """
    rows = query(sql)
    # Replace SQL window score with time-aware ride score at slot_start
    for row in rows:
        bw = row.get('best_window')
        if bw and bw.get('slot_start'):
            start = bw['slot_start']
            if isinstance(start, str):
                start = datetime.fromisoformat(start.replace('Z', '+00:00'))
            try:
                score_data = get_ride_score(
                    route_id=row['route_id'],
                    start_time=start,
                    speed_multiplier=speed_multiplier,
                )
                if 'overall_score' in score_data:
                    bw['score'] = score_data['overall_score']
            except Exception:
                pass  # Keep SQL score on error
    # Re-sort by time-aware score
    rows.sort(key=lambda r: (r.get('best_window') or {}).get('score') or 0, reverse=True)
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


def get_ride_score(route_id: str, start_time: datetime, speed_multiplier: float = 1.0) -> dict:
    """Time-aware ride score for a route given a start time.

    Computes when the rider reaches each of the 5 route segments based on
    predicted speed, looks up weather at each arrival, scores each segment,
    and returns a weighted overall score with per-segment breakdown.
    """
    # Fetch route info: distance and predicted speed
    route_sql = f"""
    SELECT
        r.route_key,
        r.distance_km,
        ps.predicted_speed_kmh,
        ps.speed_confidence
    FROM `{PROJECT_ID}.{DATASET}.routes_features` r
    LEFT JOIN `{PROJECT_ID}.{DATASET}.route_predicted_speed` ps
      ON ps.route_key = r.route_key
    WHERE r.route_key = '{route_id}'
    """
    route_rows = query(route_sql)
    if not route_rows:
        return {'error': 'Route not found'}
    route = route_rows[0]

    distance_km = route['distance_km']
    base_speed = route.get('predicted_speed_kmh') or 20.0  # fallback 20 km/h
    effective_speed = base_speed * speed_multiplier
    total_hours = distance_km / effective_speed if effective_speed > 0 else 1.0

    # Fetch all weather forecasts for this route (all 5 segments)
    weather_sql = f"""
    SELECT
        segment_index,
        forecast_time,
        temp_c,
        precip_prob,
        precip_mm,
        wind_kmh,
        gust_kmh,
        weather_code
    FROM `{PROJECT_ID}.{DATASET}.stg_weather__hourly`
    WHERE route_id = '{route_id}'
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

    # For each segment, find forecast closest to arrival time and score it
    segments = []
    total_weighted_score = 0.0
    total_weight = 0.0

    for seg_idx in range(5):
        # Arrival time at this segment: segment_idx/4 of total duration
        fraction = seg_idx / 4.0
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
        )
        score = max(0, min(10, raw_score))

        # Weight: each segment is 1/5 of the journey (equal weights)
        weight = 1.0 / 5.0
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
            'gust_kmh': gust_kmh,
            'weather_code': closest.get('weather_code'),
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
        points.append({
            'lat': round(lat, 6),
            'lon': round(lon, 6),
            'elevation': elevations[i],
        })

    return {
        'route_id': route_id,
        'name': row['name'],
        'description': row.get('description'),
        'points': points,
    }
