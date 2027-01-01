import ast
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

google = types.ModuleType('google')
cloud = types.ModuleType('google.cloud')
bigquery = types.ModuleType('google.cloud.bigquery')
bigquery.Client = object
cloud.bigquery = bigquery
google.cloud = cloud
sys.modules['google'] = google
sys.modules['google.cloud'] = cloud
sys.modules['google.cloud.bigquery'] = bigquery

import db
import models

UTC = timezone.utc
START = datetime(2026, 12, 31, 9, 0, tzinfo=UTC)
AS_OF = datetime(2026, 12, 30, 21, 7, tzinfo=UTC)
OLD = datetime(2026, 12, 29, 11, 0, tzinfo=UTC)
NEW = datetime(2026, 12, 30, 20, 0, tzinfo=UTC)
PARTIAL = datetime(2026, 12, 30, 20, 30, tzinfo=UTC)
FUTURE = datetime(2026, 12, 30, 21, 30, tzinfo=UTC)
NULL_METRIC = datetime(2026, 12, 30, 19, 0, tzinfo=UTC)
ROUTE = {
    'route_key': 'r1',
    'distance_km': 10.0,
    'coords_json': None,
    'predicted_speed_kmh': 10.0,
    'speed_confidence': 'high',
}


def weather_rows(ingested, temp_c=10.0, include_second_segment=True, start=START):
    first_forecast = start.replace(minute=0, second=0, microsecond=0)
    if first_forecast < start:
        first_forecast += timedelta(hours=1)
    forecast_end = start + timedelta(hours=3)
    forecast_times = []
    forecast = first_forecast
    while forecast <= forecast_end:
        forecast_times.append(forecast)
        forecast += timedelta(hours=1)

    rows = []
    for segment in range(2 if include_second_segment else 1):
        for forecast in forecast_times:
            rows.append({
                'route_id': 'r1',
                'ingested_at': ingested,
                'segment_index': segment,
                'location_lat': 40.0 + segment / 100,
                'location_lon': 2.0,
                'forecast_time': forecast,
                'temp_c': temp_c,
                'precip_prob': 0,
                'precip_mm': 0.0,
                'wind_kmh': 5.0,
                'wind_direction': 180.0,
                'gust_kmh': 10.0,
                'weather_code': 0,
                'is_day': 1,
            })
    return rows


class FakeQuery:
    def __init__(self, route_rows=None, staging_rows=None, history_rows=None):
        self.route_rows = [ROUTE] if route_rows is None else route_rows
        self.staging_rows = staging_rows or []
        self.history_rows = history_rows or []
        self.calls = []

    def __call__(self, sql):
        self.calls.append(sql)
        if 'routes_features' in sql:
            return self.route_rows
        if 'stg_weather__hourly' in sql:
            return self.staging_rows
        if 'raw_hourly_forecast' in sql:
            return self.history_rows
        raise AssertionError(sql)


def test_trend_excludes_partial_and_future_vintages_and_caches():
    old_rows = weather_rows(OLD, temp_c=10.0)
    new_rows = weather_rows(NEW, temp_c=12.0)
    partial_rows = weather_rows(PARTIAL, include_second_segment=False)
    future_rows = weather_rows(FUTURE, temp_c=30.0)
    null_rows = weather_rows(NULL_METRIC)
    null_rows[0]['temp_c'] = None
    fake = FakeQuery(
        staging_rows=new_rows,
        history_rows=old_rows + new_rows + partial_rows + future_rows + null_rows,
    )
    db._get_score_trend_cached.cache_clear()
    with patch.object(db, 'query', fake):
        result = db.get_score_trend('r1', START, days=7, as_of=AS_OF)
        assert result['coverage_status'] == 'partial'
        assert [point['ingested_at'] for point in result['points']] == [
            OLD.isoformat(),
            NEW.isoformat(),
        ]
        assert [exclusion['ingested_at'] for exclusion in result['exclusions']] == [
            NULL_METRIC.isoformat(),
            PARTIAL.isoformat(),
        ]
        assert 'temp_c' in result['exclusions'][0]['reason']
        assert 'segment coverage' in result['exclusions'][1]['reason']
        assert all(point['ingested_at'] <= result['as_of'] for point in result['points'])
        assert len(fake.calls) == 3
        history_sql = fake.calls[2]
        assert 'FROM `secret-compass-181513.strava.raw_hourly_forecast`' in history_sql
        assert 'WHERE route_id = "r1"' in history_sql
        assert 'AND forecast_time >=' in history_sql
        assert 'AND forecast_time <=' in history_sql
        assert 'AND ingested_at >=' in history_sql
        assert 'AND ingested_at <=' in history_sql
        direct = db.get_ride_score('r1', START, route=ROUTE, weather_rows=new_rows)
        assert result['points'][-1]['overall_score'] == direct['overall_score']
        assert len(fake.calls) == 3

        cached = db.get_score_trend(
            'r1',
            START,
            days=7,
            as_of=datetime(2026, 12, 30, 21, 14, tzinfo=UTC),
        )
        assert cached == result
        assert len(fake.calls) == 3

        db.get_score_trend(
            'r1',
            START,
            days=7,
            as_of=datetime(2026, 12, 30, 21, 16, tzinfo=UTC),
        )
        assert len(fake.calls) == 6

    validated = models.ScoreTrend(**result)
    assert validated.points[-1].overall_score == direct['overall_score']
    assert validated.exclusions[0].reason
    db._get_score_trend_cached.cache_clear()


def test_existing_ride_score_is_unchanged_with_injected_context():
    rows = weather_rows(NEW)
    fake = FakeQuery(staging_rows=rows)
    with patch.object(db, 'query', fake):
        normal = db.get_ride_score('r1', START)
        assert len(fake.calls) == 2
        injected = db.get_ride_score('r1', START, route=ROUTE, weather_rows=rows)
        assert injected == normal
        assert len(fake.calls) == 2


def test_unavailable_current_coverage_skips_history_query():
    fake = FakeQuery(staging_rows=[], history_rows=weather_rows(OLD))
    db._get_score_trend_cached.cache_clear()
    with patch.object(db, 'query', fake):
        result = db.get_score_trend('r1', START, as_of=AS_OF)
        assert result['coverage_status'] == 'unavailable'
        assert result['points'] == []
        assert result['exclusions'] == []
        assert len(fake.calls) == 2
    db._get_score_trend_cached.cache_clear()


def test_only_excluded_vintages_are_partial_not_empty():
    fake = FakeQuery(
        staging_rows=weather_rows(NEW),
        history_rows=weather_rows(PARTIAL, include_second_segment=False),
    )
    db._get_score_trend_cached.cache_clear()
    with patch.object(db, 'query', fake):
        result = db.get_score_trend('r1', START, as_of=AS_OF)
        assert result['coverage_status'] == 'partial'
        assert result['points'] == []
        assert len(result['exclusions']) == 1
    db._get_score_trend_cached.cache_clear()


def test_history_cutoff_never_exceeds_ride_start():
    fake = FakeQuery(
        staging_rows=weather_rows(NEW),
        history_rows=weather_rows(OLD) + weather_rows(NEW),
    )
    db._get_score_trend_cached.cache_clear()
    with patch.object(db, 'query', fake):
        result = db.get_score_trend(
            'r1',
            START,
            as_of=datetime(2026, 12, 31, 10, 7, tzinfo=UTC),
        )
        assert result['as_of'] == START.isoformat()
        assert len(result['points']) == 2
    db._get_score_trend_cached.cache_clear()


def test_non_hour_aligned_start_uses_top_of_hour_forecasts():
    start = datetime(2026, 12, 31, 9, 30, tzinfo=UTC)
    rows = weather_rows(NEW, start=start)
    assert [row['forecast_time'] for row in rows[:3]] == [
        datetime(2026, 12, 31, 10, 0, tzinfo=UTC),
        datetime(2026, 12, 31, 11, 0, tzinfo=UTC),
        datetime(2026, 12, 31, 12, 0, tzinfo=UTC),
    ]
    fake = FakeQuery(staging_rows=rows, history_rows=rows)
    db._get_score_trend_cached.cache_clear()
    with patch.object(db, 'query', fake):
        result = db.get_score_trend('r1', start, as_of=AS_OF)
        assert result['coverage_status'] == 'complete'
        assert len(result['points']) == 1
        assert result['points'][0]['segment_count'] == 2
        assert result['exclusions'] == []
    db._get_score_trend_cached.cache_clear()


def test_validation_and_sql_escaping():
    assert db._sql_literal('r1"') == '"r1\\""'
    try:
        db.get_score_trend('r1', START.replace(tzinfo=None), as_of=AS_OF)
        raise AssertionError('naive start_time was accepted')
    except ValueError:
        pass
    try:
        db.get_score_trend('r1', START, days=8, as_of=AS_OF)
        raise AssertionError('eight-day history was accepted')
    except ValueError:
        pass


def test_endpoint_is_registered():
    tree = ast.parse(Path(__file__).with_name('main.py').read_text())
    registered = any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and any(
            isinstance(decorator, ast.Call)
            and isinstance(decorator.func, ast.Attribute)
            and decorator.func.attr == 'get'
            and decorator.args
            and isinstance(decorator.args[0], ast.Constant)
            and decorator.args[0].value == '/routes/{route_id}/score-trend'
            for decorator in node.decorator_list
        )
        for node in ast.walk(tree)
    )
    assert registered


test_trend_excludes_partial_and_future_vintages_and_caches()
test_existing_ride_score_is_unchanged_with_injected_context()
test_unavailable_current_coverage_skips_history_query()
test_only_excluded_vintages_are_partial_not_empty()
test_history_cutoff_never_exceeds_ride_start()
test_non_hour_aligned_start_uses_top_of_hour_forecasts()
test_validation_and_sql_escaping()
test_endpoint_is_registered()
print('all score-trend checks passed')
