"""LLM-generated conditions summary (issue #76).

Decoupled from the ride score path: own endpoint, own cache. Any failure
returns None so the score is never blocked or broken by the LLM.
"""

import json
import os
import time
import urllib.request
from datetime import datetime

from db import get_ride_score

MISTRAL_API_KEY = os.environ.get('MISTRAL_API_KEY', '')
MISTRAL_URL = 'https://api.mistral.ai/v1/chat/completions'
MODEL = os.environ.get('MISTRAL_MODEL', 'mistral-small-latest')
CACHE_TTL_SECONDS = 3 * 3600  # aligned with the 3h pipeline refresh

SYSTEM_PROMPT = (
    'You write cycling weather summaries. Given per-segment forecasts for a bike ride, '
    'write ONE sentence in British English, max 30 words. Cover rain risk and its timing, '
    'temperature and its trend, and wind strength relative to travel direction. '
    'Use only the data provided. No pleasantries, no emoji, no preamble.'
)

# WMO weather interpretation codes -> short text
WMO_CODE = {
    0: 'clear', 1: 'mainly clear', 2: 'partly cloudy', 3: 'overcast',
    45: 'fog', 48: 'freezing fog',
    51: 'light drizzle', 53: 'drizzle', 55: 'heavy drizzle',
    56: 'freezing drizzle', 57: 'freezing drizzle',
    61: 'light rain', 63: 'rain', 65: 'heavy rain',
    66: 'freezing rain', 67: 'freezing rain',
    71: 'light snow', 73: 'snow', 75: 'heavy snow', 77: 'snow grains',
    80: 'light showers', 81: 'showers', 82: 'heavy showers',
    85: 'snow showers', 86: 'snow showers',
    95: 'thunderstorm', 96: 'thunderstorm with hail', 99: 'thunderstorm with hail',
}

# (route_id, start_time, speed_multiplier) -> (cached_at, summary)
# shortcut: per-instance cache; multiple Cloud Run instances each keep their
# own copy — upgrade to a shared cache (Redis/GCS) only if that ever matters
_cache: dict[tuple, tuple[float, str]] = {}


def _build_prompt(score: dict) -> str:
    seg_lines = []
    for seg in score['segments']:
        parts = [seg['arrival_time'][11:16]]  # HH:MM from ISO timestamp
        if seg.get('temp_c') is not None:
            parts.append(f"{seg['temp_c']:.0f}C")
        if seg.get('precip_prob'):
            parts.append(f"rain {seg['precip_prob']}%")
        if seg.get('precip_mm'):
            parts.append(f"{seg['precip_mm']:.1f}mm")
        if seg.get('wind_kmh') is not None:
            wind = f"wind {seg['wind_kmh']:.0f}km/h"
            if seg.get('relative_wind'):
                wind += f" {seg['relative_wind']}"
            parts.append(wind)
        if seg.get('gust_kmh'):
            parts.append(f"gusts {seg['gust_kmh']:.0f}km/h")
        code = seg.get('weather_code')
        if code is not None:
            parts.append(WMO_CODE.get(code, f'code {code}'))
        seg_lines.append(', '.join(parts))
    return (
        f"Ride duration {score['total_duration_hours']}h, "
        f"overall score {score['overall_score']}/10.\n"
        'Segments (arrival time, conditions):\n' + '\n'.join(seg_lines)
    )


def _call_mistral(prompt: str) -> str | None:
    if not MISTRAL_API_KEY:
        return None
    body = json.dumps({
        'model': MODEL,
        'messages': [
            {'role': 'system', 'content': SYSTEM_PROMPT},
            {'role': 'user', 'content': prompt},
        ],
        'max_tokens': 100,
        'temperature': 0.3,
    }).encode()
    req = urllib.request.Request(
        MISTRAL_URL,
        data=body,
        headers={
            'Authorization': f'Bearer {MISTRAL_API_KEY}',
            'Content-Type': 'application/json',
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read())
        return data['choices'][0]['message']['content'].strip()
    except Exception:
        return None


def get_conditions_summary(
    route_id: str,
    start_time: datetime,
    speed_multiplier: float = 1.0,
) -> dict:
    key = (route_id, start_time.isoformat(), speed_multiplier)
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < CACHE_TTL_SECONDS:
        return {'summary': hit[1]}

    summary = None
    try:
        score = get_ride_score(route_id, start_time, speed_multiplier)
        if score.get('segments'):
            summary = _call_mistral(_build_prompt(score))
    except Exception:
        summary = None

    # Cache successes only — a transient LLM failure retries on next request.
    if summary:
        if len(_cache) > 500:
            now = time.time()
            for k in [k for k, v in _cache.items() if now - v[0] >= CACHE_TTL_SECONDS]:
                del _cache[k]
        _cache[key] = (time.time(), summary)
    return {'summary': summary}
