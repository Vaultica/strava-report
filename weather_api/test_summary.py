"""Assert-based self-check for summary.py. Run: python test_summary.py"""

import time
from datetime import datetime, timezone
from unittest.mock import patch

import summary

SCORE = {
    'route_id': 'r1',
    'total_duration_hours': 1.6,
    'overall_score': 6.0,
    'segments': [
        {
            'arrival_time': '2026-12-28T09:00:00+00:00',
            'temp_c': 9.0, 'precip_prob': 10, 'precip_mm': 0.0,
            'wind_kmh': 12.0, 'gust_kmh': 18.0, 'relative_wind': 'headwind',
            'weather_code': 3,
        },
        {
            'arrival_time': '2026-12-28T10:02:00+00:00',
            'temp_c': 8.0, 'precip_prob': 60, 'precip_mm': 0.3,
            'wind_kmh': 14.0, 'gust_kmh': 22.0, 'relative_wind': 'crosswind',
            'weather_code': 61,
        },
    ],
}

# Prompt building: includes time, temp, rain, wind classification, WMO text
prompt = summary._build_prompt(SCORE)
assert '09:00' in prompt and '10:02' in prompt
assert '9C' in prompt and 'rain 60%' in prompt and '0.3mm' in prompt
assert 'wind 12km/h headwind' in prompt
assert 'overcast' in prompt and 'light rain' in prompt
assert '1.6h' in prompt and '6.0/10' in prompt

# Unknown WMO code degrades gracefully
seg = dict(SCORE['segments'][0], weather_code=999)
p = summary._build_prompt({**SCORE, 'segments': [seg]})
assert 'code 999' in p

start = datetime(2026, 12, 28, 9, 0, tzinfo=timezone.utc)

# No API key -> None, and nothing cached (key can be added without restart)
summary._cache.clear()
with patch.object(summary, 'MISTRAL_API_KEY', ''), \
     patch.object(summary, 'get_ride_score', return_value=SCORE):
    assert summary.get_conditions_summary('r1', start) == {'summary': None}
    assert summary._cache == {}

# Success is cached; second call doesn't re-hit the LLM or the DB
summary._cache.clear()
calls = []
def fake_mistral(prompt):
    calls.append(prompt)
    return 'Dry and cold with rain later, headwind all the way.'
with patch.object(summary, 'MISTRAL_API_KEY', 'test-key'), \
     patch.object(summary, 'get_ride_score', return_value=SCORE), \
     patch.object(summary, '_call_mistral', side_effect=fake_mistral):
    r1 = summary.get_conditions_summary('r1', start)
    r2 = summary.get_conditions_summary('r1', start)
    assert r1 == r2 == {'summary': 'Dry and cold with rain later, headwind all the way.'}
    assert len(calls) == 1  # second call served from cache

# Cached entry expires after TTL
summary._cache.clear()
with patch.object(summary, 'MISTRAL_API_KEY', 'test-key'), \
     patch.object(summary, 'get_ride_score', return_value=SCORE), \
     patch.object(summary, '_call_mistral', return_value='sunny'):
    summary.get_conditions_summary('r1', start)
    key = next(iter(summary._cache))
    summary._cache[key] = (time.time() - summary.CACHE_TTL_SECONDS - 1, 'sunny')
    assert summary.get_conditions_summary('r1', start) == {'summary': 'sunny'}
    assert len(summary._cache) == 1  # re-cached, not duplicated

# LLM failure -> None, not cached (retries next time)
summary._cache.clear()
with patch.object(summary, 'MISTRAL_API_KEY', 'test-key'), \
     patch.object(summary, 'get_ride_score', return_value=SCORE), \
     patch.object(summary, '_call_mistral', return_value=None):
    assert summary.get_conditions_summary('r1', start) == {'summary': None}
    assert summary._cache == {}

# DB error -> None, no exception propagates
summary._cache.clear()
with patch.object(summary, 'get_ride_score', side_effect=Exception('bq down')):
    assert summary.get_conditions_summary('r1', start) == {'summary': None}

print('all summary.py checks passed')
