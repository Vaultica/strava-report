"""BigQuery client and queries for the weather API."""

import os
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
    """All routes with their best upcoming window and predicted speed."""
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
    return query(sql)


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
