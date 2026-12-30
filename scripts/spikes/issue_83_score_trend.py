#!/usr/bin/env python3

import argparse
import importlib.util
import json
import os
import sys
import time
import types
from collections import defaultdict
from datetime import datetime
from html import escape
from pathlib import Path
from statistics import mean

ROOT = Path(__file__).resolve().parents[2]
TIME_FIELDS = {'forecast_time', 'ingested_at', 'arrival_time'}
INT_FIELDS = {'segment_index', 'segment_order', 'num_segments', 'precip_prob', 'weather_code', 'is_day'}
FLOAT_FIELDS = {
    'location_lat', 'location_lon', 'temp_c', 'precip_mm', 'wind_kmh',
    'wind_direction', 'gust_kmh', 'total_hours',
}
REQUIRED_FIELDS = (
    'forecast_time', 'location_lat', 'location_lon', 'temp_c', 'precip_prob',
    'precip_mm', 'wind_kmh', 'wind_direction', 'gust_kmh', 'weather_code', 'is_day',
)
CSS = """
:root { color-scheme: light; font-family: system-ui, sans-serif; color: #1f2328; background: #f6f8fa; }
body { margin: 0; line-height: 1.5; }
main { max-width: 1100px; margin: 2rem auto; padding: 2rem; background: white; border: 1px solid #d1d9e0; border-radius: 12px; }
h1, h2 { line-height: 1.2; }
h1 { margin-top: 0; }
a { color: #0969da; }
.notice { padding: 1rem; background: #fff8c5; border: 1px solid #d4a72c; border-radius: 8px; }
.cards { display: flex; flex-wrap: wrap; gap: .75rem; margin: 1.5rem 0; }
.card { flex: 1 1 150px; padding: 1rem; background: #f6f8fa; border-radius: 8px; }
.card strong { display: block; font-size: 1.5rem; }
table { width: 100%; border-collapse: collapse; margin: 1rem 0 2rem; font-size: .9rem; }
th, td { padding: .55rem; border-bottom: 1px solid #d1d9e0; text-align: left; vertical-align: top; }
th { background: #f6f8fa; }
.num { text-align: right; font-variant-numeric: tabular-nums; }
.pass { color: #116329; font-weight: 700; }
.fail { color: #cf222e; font-weight: 700; }
svg { width: 100%; height: auto; background: #fff; border: 1px solid #d1d9e0; border-radius: 8px; }
.muted { color: #59636e; }
code { overflow-wrap: anywhere; }
footer { margin-top: 2rem; color: #59636e; font-size: .85rem; }
"""


def parse_time(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def normalize_row(row):
    normalized = {}
    for key, value in row.items():
        if value is None:
            normalized[key] = None
        elif key in TIME_FIELDS:
            normalized[key] = parse_time(value)
        elif key in INT_FIELDS:
            normalized[key] = int(float(value))
        elif key in FLOAT_FIELDS:
            normalized[key] = float(value)
        else:
            normalized[key] = value
    return normalized


def group_vintages(rows):
    groups = defaultdict(list)
    for raw in rows:
        row = normalize_row(raw)
        groups[(row['route_id'], raw['ingested_at'])].append(row)
    return groups


def group_latest(rows):
    groups = defaultdict(list)
    for raw in rows:
        row = normalize_row(raw)
        groups[row['route_id']].append(row)
    return groups


def load_production_scorer():
    google = types.ModuleType('google')
    cloud = types.ModuleType('google.cloud')
    bigquery = types.ModuleType('google.cloud.bigquery')
    bigquery.Client = object
    cloud.bigquery = bigquery
    google.cloud = cloud
    sys.modules['google'] = google
    sys.modules['google.cloud'] = cloud
    sys.modules['google.cloud.bigquery'] = bigquery
    os.environ['ROUTES_DATASET'] = 'strava_qa'
    path = ROOT / 'weather_api' / 'db.py'
    spec = importlib.util.spec_from_file_location('issue_83_production_db', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def score(db, route, rows, start_time):
    route_row = {
        'route_key': route['route_id'],
        'distance_km': route['distance_km'],
        'coords_json': None,
        'predicted_speed_kmh': route['base_speed_kmh'],
        'speed_confidence': route['speed_confidence'],
    }

    def fake_query(sql):
        if 'routes_features' in sql:
            return [route_row]
        if 'stg_weather__hourly' in sql:
            return rows
        raise AssertionError(f'Unexpected query: {sql}')

    db.query = fake_query
    started = time.perf_counter()
    result = db.get_ride_score(route['route_id'], start_time, speed_multiplier=1.0)
    elapsed_ms = (time.perf_counter() - started) * 1000
    assert 'error' not in result, result
    return result, elapsed_ms


def exclusion_reasons(route, full_rows, closest_rows):
    reasons = []
    expected_segments = set(range(route['expected_segments']))
    expected_label = f"0..{route['expected_segments'] - 1}"
    if not full_rows:
        reasons.append('no full raw rows')
    else:
        by_segment = defaultdict(list)
        for row in full_rows:
            by_segment[row['segment_index']].append(row)
        actual_segments = set(by_segment)
        if actual_segments != expected_segments:
            actual_label = ','.join(str(value) for value in sorted(actual_segments))
            reasons.append(f'full segments expected {expected_label}, got {actual_label}')
        for segment, rows in sorted(by_segment.items()):
            forecast_count = len({row['forecast_time'] for row in rows})
            if forecast_count != route['expected_forecast_times']:
                reasons.append(
                    f'segment {segment} has {forecast_count} forecast times; '
                    f"expected {route['expected_forecast_times']}"
                )
        missing = sorted({
            field for row in full_rows for field in REQUIRED_FIELDS if row.get(field) is None
        })
        if missing:
            reasons.append(f"full rows missing required fields: {', '.join(missing)}")
    if not closest_rows:
        reasons.append('no reconstructed rows')
    else:
        actual_segments = {row['segment_index'] for row in closest_rows}
        if actual_segments != expected_segments:
            actual_label = ','.join(str(value) for value in sorted(actual_segments))
            reasons.append(f'reconstructed segments expected {expected_label}, got {actual_label}')
        declared = {row.get('num_segments') for row in closest_rows}
        if declared != {route['expected_segments']}:
            reasons.append(f'declared segment counts {sorted(declared)} do not match route metadata')
        missing = sorted({
            field for row in closest_rows for field in REQUIRED_FIELDS if row.get(field) is None
        })
        if missing:
            reasons.append(f"reconstructed rows missing required fields: {', '.join(missing)}")
    return reasons


def compare_segments(left, right):
    left_by_segment = {row['segment_index']: row for row in left['segments']}
    right_by_segment = {row['segment_index']: row for row in right['segments']}
    if set(left_by_segment) != set(right_by_segment):
        return False
    return all(
        left_by_segment[segment]['forecast_time'] == right_by_segment[segment]['forecast_time']
        and left_by_segment[segment]['arrival_time'] == right_by_segment[segment]['arrival_time']
        and abs(left_by_segment[segment]['score'] - right_by_segment[segment]['score']) <= 0.01
        for segment in left_by_segment
    )


def average(values):
    return round(mean(values), 3) if values else None


def build_results(params, closest, full_raw, latest, query_metrics, db):
    start_time = parse_time(params['start_time'])
    full_groups = group_vintages(full_raw)
    closest_groups = group_vintages(closest)
    latest_groups = group_latest(latest)
    metrics_by_route = {row['route_id']: row for row in query_metrics['per_route_closest']}
    route_results = []
    exclusions = []

    for route in params['routes']:
        route_id = route['route_id']
        keys = sorted({
            key for key in full_groups if key[0] == route_id
        } | {
            key for key in closest_groups if key[0] == route_id
        })
        points = []
        direct_results = {}
        reconstructed_results = {}
        for _, ingested_at in keys:
            full_rows = full_groups.get((route_id, ingested_at), [])
            closest_rows = closest_groups.get((route_id, ingested_at), [])
            reasons = exclusion_reasons(route, full_rows, closest_rows)
            if reasons:
                exclusions.append({
                    'route_id': route_id,
                    'route_name': route['name'],
                    'ingested_at': ingested_at,
                    'full_row_count': len(full_rows),
                    'closest_row_count': len(closest_rows),
                    'reasons': reasons,
                })
                continue
            direct, direct_ms = score(db, route, full_rows, start_time)
            reconstructed, reconstructed_ms = score(db, route, closest_rows, start_time)
            direct_results[ingested_at] = direct
            reconstructed_results[ingested_at] = reconstructed
            delta = abs(direct['overall_score'] - reconstructed['overall_score'])
            segments_match = compare_segments(direct, reconstructed)
            points.append({
                'ingested_at': ingested_at,
                'score': reconstructed['overall_score'],
                'direct_score': direct['overall_score'],
                'absolute_delta': round(delta, 4),
                'parity_passed': delta <= 0.01 and segments_match,
                'segment_parity_passed': segments_match,
                'segment_count': len(reconstructed['segments']),
                'full_row_count': len(full_rows),
                'closest_row_count': len(closest_rows),
                'direct_scoring_ms': round(direct_ms, 3),
                'reconstruction_scoring_ms': round(reconstructed_ms, 3),
            })
        latest_rows = latest_groups.get(route_id, [])
        latest_result, latest_ms = score(db, route, latest_rows, start_time)
        latest_key = points[-1]['ingested_at'] if points else None
        latest_reconstructed = reconstructed_results.get(latest_key)
        latest_direct = direct_results.get(latest_key)
        latest_delta = (
            abs(latest_result['overall_score'] - latest_reconstructed['overall_score'])
            if latest_reconstructed else None
        )
        staging_delta = (
            abs(latest_result['overall_score'] - latest_direct['overall_score'])
            if latest_direct else None
        )
        latest_segments_match = (
            compare_segments(latest_result, latest_reconstructed)
            if latest_reconstructed else False
        )
        latest_parity = {
            'ingested_at': latest_key,
            'staging_score': latest_result['overall_score'],
            'reconstructed_score': latest_reconstructed['overall_score'] if latest_reconstructed else None,
            'latest_absolute_delta': round(latest_delta, 4) if latest_delta is not None else None,
            'staging_vs_full_raw_delta': round(staging_delta, 4) if staging_delta is not None else None,
            'segment_parity_passed': latest_segments_match,
            'parity_passed': (
                latest_delta is not None and latest_delta <= 0.01
                and staging_delta is not None and staging_delta <= 0.01
                and latest_segments_match
            ),
            'staging_scoring_ms': round(latest_ms, 3),
            'staging_row_count': len(latest_rows),
        }
        scores = [point['score'] for point in points]
        route_results.append({
            **route,
            'points': points,
            'score_min': min(scores) if scores else None,
            'score_max': max(scores) if scores else None,
            'latest_parity': latest_parity,
            'performance': {
                'query': metrics_by_route[route_id],
                'direct_scoring_ms_avg': average([p['direct_scoring_ms'] for p in points]),
                'reconstruction_scoring_ms_avg': average([p['reconstruction_scoring_ms'] for p in points]),
            },
        })

    actual_stages = [
        stage for stage in query_metrics['stages']
        if not stage['stage'].endswith('-dry-run')
    ]
    session_totals = {
        'bytes_processed': sum(
            stage['bytes_processed'] for stage in actual_stages
        ) + sum(row['bytes_processed'] for row in query_metrics['per_route_closest']),
        'bytes_billed': sum(
            stage['bytes_billed'] for stage in actual_stages
        ) + sum(row['bytes_billed'] for row in query_metrics['per_route_closest']),
        'note': 'Includes exploratory, combined, and repeated per-route executions; dry runs are excluded.',
    }
    metrics = dict(query_metrics)
    metrics['session_totals'] = session_totals
    points = [point for route in route_results for point in route['points']]
    results = {
        'issue': 83,
        'status': 'QA data-first spike; no app integration',
        'generated_at': params['extracted_at'],
        'start_time': params['start_time'],
        'ingestion_window': {
            'after': params['ingested_after'],
            'before': params['ingested_before'],
        },
        'summary': {
            'route_count': len(route_results),
            'point_count': len(points),
            'excluded_vintage_count': len(exclusions),
            'parity_passed_count': sum(point['parity_passed'] for point in points),
            'latest_parity_passed_count': sum(
                route['latest_parity']['parity_passed'] for route in route_results
            ),
            'all_parity_passed': all(point['parity_passed'] for point in points),
            'all_latest_parity_passed': all(
                route['latest_parity']['parity_passed'] for route in route_results
            ),
        },
        'routes': route_results,
        'exclusions': exclusions,
        'query_metrics': metrics,
        'self_checks': {},
    }

    sample_route = params['routes'][0]
    sample_key = next(key for key in sorted(full_groups) if key[0] == sample_route['route_id'])
    sample_full = full_groups[sample_key]
    sample_closest = closest_groups[sample_key]
    partial_full = [row for row in sample_full if row['segment_index'] != 0]
    partial_closest = [row for row in sample_closest if row['segment_index'] != 0]
    partial_reasons = exclusion_reasons(sample_route, partial_full, partial_closest)
    assert any('segments expected' in reason for reason in partial_reasons)
    null_full = [dict(row) for row in sample_full]
    null_full[0]['temp_c'] = None
    null_reasons = exclusion_reasons(sample_route, null_full, sample_closest)
    assert any('missing required fields' in reason for reason in null_reasons)
    results['self_checks'] = {
        'partial_vintage_exclusion': 'passed',
        'null_metric_exclusion': 'passed',
    }
    return results


def assert_aggregate_only(value):
    if isinstance(value, dict):
        assert not {'location_lat', 'location_lon', 'coords_json'} & set(value)
        for child in value.values():
            assert_aggregate_only(child)
    elif isinstance(value, list):
        for child in value:
            assert_aggregate_only(child)


def fmt_bytes(value):
    return f'{value / 1_000_000:.1f} MB'


def fmt_num(value, digits=2):
    return 'N/A' if value is None else f'{value:.{digits}f}'


def page(title, body):
    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        f'<title>{escape(title)}</title><style>{CSS}</style></head>'
        f'<body><main>{body}</main></body></html>\n'
    )


def line_chart(points):
    if not points:
        return '<p class="notice">No complete vintages were available for this route.</p>'
    width, height = 760, 320
    left, right, top, bottom = 58, 24, 28, 68
    plot_width = width - left - right
    plot_height = height - top - bottom

    def x_coord(index):
        fraction = index / (len(points) - 1) if len(points) > 1 else 0.5
        return left + fraction * plot_width

    def y_coord(score):
        return top + (10 - score) / 10 * plot_height

    parts = [
        f'<svg viewBox="0 0 {width} {height}" role="img" aria-labelledby="chart-title chart-desc">',
        '<title id="chart-title">RideCast score by ingestion vintage</title>',
        '<desc id="chart-desc">Overall score from zero to ten for each complete forecast ingestion vintage.</desc>',
    ]
    for tick in range(0, 11, 2):
        y = y_coord(tick)
        parts.append(f'<line x1="{left}" y1="{y:.2f}" x2="{width - right}" y2="{y:.2f}" stroke="#d1d9e0"/>')
        parts.append(f'<text x="{left - 10}" y="{y + 4:.2f}" text-anchor="end" font-size="12">{tick}</text>')
    coordinates = [
        f'{x_coord(index):.2f},{y_coord(point["score"]):.2f}'
        for index, point in enumerate(points)
    ]
    if len(coordinates) > 1:
        parts.append(f'<polyline points="{" ".join(coordinates)}" fill="none" stroke="#0969da" stroke-width="3"/>')
    for index, point in enumerate(points):
        x, y = x_coord(index), y_coord(point['score'])
        parts.append(
            f'<circle cx="{x:.2f}" cy="{y:.2f}" r="6" fill="#0969da">'
            f'<title>{escape(point["ingested_at"])}: {point["score"]:.2f}/10</title></circle>'
        )
        if len(points) <= 6 or index in {0, len(points) - 1}:
            label = parse_time(point['ingested_at']).strftime('%d %b %H:%M')
            parts.append(f'<text x="{x:.2f}" y="{height - 34}" text-anchor="middle" font-size="12">{escape(label)}</text>')
    parts.append(f'<text x="{left}" y="{height - 8}" font-size="12">Ingestion time (UTC)</text>')
    parts.append('</svg>')
    return ''.join(parts)


def exclusion_table(rows):
    if not rows:
        return '<p>No partial or schema-incompatible vintages were found in the bounded QA extract.</p>'
    body = ['<table><thead><tr><th>Route</th><th>Ingested at</th><th>Rows</th><th>Exclusion reasons</th></tr></thead><tbody>']
    for row in rows:
        body.append(
            f'<tr><td>{escape(row["route_name"])}<br><code>{escape(row["route_id"])}</code></td>'
            f'<td>{escape(row["ingested_at"])}</td>'
            f'<td>full {row["full_row_count"]}<br>closest {row["closest_row_count"]}</td>'
            f'<td>{escape("; ".join(row["reasons"]))}</td></tr>'
        )
    body.append('</tbody></table>')
    return ''.join(body)


def performance_table(route):
    query = route['performance']['query']
    performance = route['performance']
    return (
        '<table><tbody>'
        f'<tr><th>Closest-row query</th><td>{fmt_bytes(query["bytes_processed"])} processed; '
        f'{fmt_bytes(query["bytes_billed"])} billed; {query["elapsed_ms"]} ms; '
        f'{query["slot_ms"]} slot ms; {query["rows"]} rows</td></tr>'
        f'<tr><th>Dry-run estimate</th><td>{fmt_bytes(query["dry_run_bytes_processed"])}</td></tr>'
        f'<tr><th>Production scoring</th><td>direct avg {fmt_num(performance["direct_scoring_ms_avg"], 3)} ms; '
        f'reconstruction avg {fmt_num(performance["reconstruction_scoring_ms_avg"], 3)} ms; '
        f'latest staging {fmt_num(route["latest_parity"]["staging_scoring_ms"], 3)} ms</td></tr>'
        '</tbody></table>'
    )


def render_route(route, all_exclusions):
    points = route['points']
    latest = route['latest_parity']
    point_rows = ''.join(
        f'<tr><td>{escape(point["ingested_at"])}</td>'
        f'<td class="num">{point["score"]:.2f}</td>'
        f'<td class="num">{point["direct_score"]:.2f}</td>'
        f'<td class="num">{point["absolute_delta"]:.4f}</td>'
        f'<td>{point["segment_count"]}</td>'
        f'<td>{point["full_row_count"]} / {point["closest_row_count"]}</td>'
        f'<td class="{"pass" if point["parity_passed"] else "fail"}">{"PASS" if point["parity_passed"] else "FAIL"}</td></tr>'
        for point in points
    )
    route_exclusions = [row for row in all_exclusions if row['route_id'] == route['route_id']]
    body = f'''
<nav><a href="index.html">← All spike routes</a></nav>
<h1>{escape(route['name'])}</h1>
<p><code>{escape(route['route_id'])}</code> · {route['distance_km']} km · {route['base_speed_kmh']} km/h · {escape(route['speed_confidence'])} confidence</p>
<p class="notice">QA-only reconstruction for a 2026-12-31 09:00 UTC start. Two real vintages are available; this is not yet a populated seven-day trend.</p>
<h2>Score trend</h2>
{line_chart(points)}
<h2>Reconstruction parity</h2>
<table><thead><tr><th>Ingested at (UTC)</th><th>Reconstructed</th><th>Full raw</th><th>Delta</th><th>Segments</th><th>Rows full / closest</th><th>Check</th></tr></thead><tbody>{point_rows}</tbody></table>
<h2>Latest staging parity</h2>
<table><tbody>
<tr><th>Latest vintage</th><td>{escape(latest['ingested_at'] or 'N/A')}</td></tr>
<tr><th>Current staging score</th><td>{fmt_num(latest['staging_score'])}</td></tr>
<tr><th>Latest reconstructed score</th><td>{fmt_num(latest['reconstructed_score'])}</td></tr>
<tr><th>Latest delta / staging vs full raw</th><td>{fmt_num(latest['latest_absolute_delta'], 4)} / {fmt_num(latest['staging_vs_full_raw_delta'], 4)}</td></tr>
<tr><th>Check</th><td class="{'pass' if latest['parity_passed'] else 'fail'}">{'PASS' if latest['parity_passed'] else 'FAIL'}</td></tr>
</tbody></table>
<h2>Coverage and exclusions</h2>
{exclusion_table(route_exclusions)}
<p class="muted">Synthetic self-checks also verify that missing segments and null metrics are excluded. Excluded vintages are never converted to 0.0.</p>
<h2>Performance</h2>
{performance_table(route)}
<footer>Generated by <code>scripts/spikes/issue_83_score_trend.py</code>. Aggregate scores and metadata only; no raw rows or precise coordinates.</footer>
'''
    return page(f"{route['name']} — issue #83 spike", body)


def render_index(results):
    summary = results['summary']
    totals = results['query_metrics']['session_totals']
    route_rows = ''.join(
        f'<tr><td><a href="{escape(route["slug"])}.html">{escape(route["name"])}</a><br>'
        f'<code>{escape(route["route_id"])}</code></td>'
        f'<td class="num">{route["distance_km"]}</td><td class="num">{route["expected_segments"]}</td>'
        f'<td class="num">{len(route["points"])}</td>'
        f'<td class="num">{fmt_num(route["score_min"])}–{fmt_num(route["score_max"])}</td>'
        f'<td class="num">{fmt_num(route["latest_parity"]["staging_score"])}</td>'
        f'<td class="num">{route["performance"]["query"]["elapsed_ms"]} ms</td>'
        f'<td class="num">{fmt_num(route["performance"]["reconstruction_scoring_ms_avg"], 3)} ms</td></tr>'
        for route in results['routes']
    )
    performance_rows = ''.join(
        f'<tr><td>{escape(route["name"])}</td>'
        f'<td class="num">{fmt_bytes(route["performance"]["query"]["dry_run_bytes_processed"])}</td>'
        f'<td class="num">{fmt_bytes(route["performance"]["query"]["bytes_processed"])}</td>'
        f'<td class="num">{route["performance"]["query"]["elapsed_ms"]} ms</td>'
        f'<td class="num">{route["performance"]["query"]["slot_ms"]} ms</td>'
        f'<td class="num">{route["performance"]["query"]["rows"]}</td></tr>'
        for route in results['routes']
    )
    body = f'''
<h1>Issue #83 score-trend spike</h1>
<p class="notice"><strong>QA-only, data-first spike.</strong> No Flutter, API, production dataset, or deployment changes. The selected start is <strong>2026-12-31 09:00 UTC</strong>, with ingestion history bounded to the preceding seven days.</p>
<div class="cards">
<div class="card"><strong>{summary['route_count']}</strong>sample routes</div>
<div class="card"><strong>{summary['point_count']}</strong>real score points</div>
<div class="card"><strong>{summary['excluded_vintage_count']}</strong>excluded vintages</div>
<div class="card"><strong>{summary['parity_passed_count']}/{summary['point_count']}</strong>full-raw parity</div>
<div class="card"><strong>{summary['latest_parity_passed_count']}/{summary['route_count']}</strong>latest parity</div>
</div>
<p>QA currently provides only <strong>two usable vintages per route</strong>. The charts prove reconstruction and rendering, but do not yet show a meaningful seven-day trend. Empty, one-point, and many-point app states still need synthetic fixtures.</p>
<h2>Routes</h2>
<table><thead><tr><th>Route</th><th>km</th><th>Segments</th><th>Points</th><th>Score range</th><th>Latest</th><th>Query</th><th>Score avg</th></tr></thead><tbody>{route_rows}</tbody></table>
<h2>Query performance</h2>
<table><thead><tr><th>Route</th><th>Dry-run estimate</th><th>Actual processed</th><th>Latency</th><th>Slot time</th><th>Rows</th></tr></thead><tbody>{performance_rows}</tbody></table>
<p><strong>Cost finding:</strong> each single-route query processed the same {fmt_bytes(results['routes'][0]['performance']['query']['bytes_processed'])} as the others. Filtering to one route did not reduce the scan, so one bounded multi-route extract is cheaper than repeated per-route queries. Across all exploratory and repeated executions, this spike processed {fmt_bytes(totals['bytes_processed'])} and was billed for {fmt_bytes(totals['bytes_billed'])}; dry runs are excluded.</p>
<h2>Exclusions</h2>
{exclusion_table(results['exclusions'])}
<p class="muted">Synthetic self-checks: {escape(', '.join(f'{key}={value}' for key, value in results['self_checks'].items()))}. Partial vintages are excluded and logged, never converted to 0.0.</p>
<h2>Files</h2>
<ul>
<li><a href="results.json">Aggregate results and query metrics</a></li>
<li><a href="README.md">Findings, reproduction steps, and go/no-go recommendation</a></li>
<li><a href="../../../scripts/spikes/issue_83_score_trend.py">Generator using the production scorer</a></li>
<li><a href="../../../scripts/spikes/issue_83_queries.sql">Bounded QA SQL extracts</a></li>
</ul>
<footer>Generated from bounded <code>secret-compass-181513.strava_qa</code> extracts. Raw forecast rows and precise coordinates are deliberately excluded from committed outputs.</footer>
'''
    return page('Issue #83 score-trend spike', body)


def write_outputs(results, output):
    output.mkdir(parents=True, exist_ok=True)
    assert_aggregate_only(results)
    results['self_checks']['aggregate_only_output'] = 'passed'
    (output / 'results.json').write_text(json.dumps(results, indent=2, ensure_ascii=False) + '\n')
    (output / 'index.html').write_text(render_index(results))
    for route in results['routes']:
        (output / f"{route['slug']}.html").write_text(render_route(route, results['exclusions']))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', type=Path, default=ROOT / '.spike-issue-83-input')
    parser.add_argument('--output', type=Path, default=ROOT / 'docs' / 'spikes' / 'issue-83')
    args = parser.parse_args()
    params = json.loads((args.input / 'params.json').read_text())
    closest = json.loads((args.input / 'closest.json').read_text())
    full_raw = json.loads((args.input / 'full_raw.json').read_text())
    latest = json.loads((args.input / 'latest.json').read_text())
    query_metrics = json.loads((args.input / 'query_metrics.json').read_text())
    db = load_production_scorer()
    results = build_results(params, closest, full_raw, latest, query_metrics, db)
    write_outputs(results, args.output)
    print(json.dumps(results['summary'], indent=2))
    assert results['summary']['all_parity_passed'], 'Full-raw reconstruction parity failed'
    assert results['summary']['all_latest_parity_passed'], 'Latest staging parity failed'


if __name__ == '__main__':
    main()
