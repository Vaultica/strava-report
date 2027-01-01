# Time-Aware Route Scoring — Tech Spec

> Issue: #50
> Status: Planning — not yet implemented
> Branch: `feature/time-aware-scoring`

## Problem

Current scoring gives all routes similar scores because:
- One forecast point per route (midpoint if >50km) — misses elevation changes, microclimates
- 3h slot aggregation uses MAX(worst hour) — penalizes rides that miss the bad weather
- No duration modeling — a 6h ride spans multiple slots but scores don't account for when you're where
- Routes within ~11km grid cell share identical forecast data

## Goal

Answer: *"If I start this ride at time T, what conditions will I actually face?"*

---

## 1. Speed Inference (dbt — foundation)

### `user_speed_profile.sql`
Bucket rides by distance (0-30, 30-50, 50-80, 80-120, 120+ km) and elevation (0-300, 300-800, 800-1500, 1500+ m). Compute median speed per bucket. Require >=3 rides per bucket. Fall back to global median for sparse buckets.

### `route_predicted_speed.sql`
Join routes to speed profile on distance + elevation buckets. Output: `predicted_speed_kmh`, `speed_confidence` (high/medium/low).

**Effort:** Small — 2 new dbt models.

---

## 2. Speed Override (app + API)

- App: +/- buttons on route detail to adjust speed multiplier (0.8x – 1.2x)
- API: `GET /routes?speed_multiplier=1.1` query param
- db.py: scale `predicted_speed_kmh` at query time

**Effort:** Small — app UI + one API param.

---

## 3. Multi-Point Sampling (ingestion)

**`get_weather_forecasts.py` changes:**
- Sample 5 points per route: start, 25%, 50%, 75%, end
- Add `segment_index INT64` column to `raw_hourly_forecast`
- Fetch forecast for each point (~5x more API calls)
- Migration: ALTER TABLE to add segment_index column

**Effort:** Medium — ingestion script + schema migration.

---

## 4. Time-Aware Scoring (API / BigQuery)

**New endpoint:** `GET /routes/{id}/ride_score?start_time=2026-03-15T08:00:00Z&speed_multiplier=1.0`

**Query logic:**
1. Load route segments with predicted speed
2. For each segment, compute `hours_to_segment_start` from ride start time
3. Look up forecast at `start_time + hours_to_segment_start` for that segment
4. Score each segment individually
5. Weight by `hours_in_segment` → overall ride score
6. Return per-segment breakdown for app display

**Effort:** Large — complex BigQuery SQL, new API endpoint.

---

## 5. App UI Changes

- Route detail: "Best start time" picker instead of 3h slot list
- Segment breakdown visualization (timeline with per-segment conditions)
- Speed override +/- control
- Ride score prominently displayed

**Effort:** Medium — new UI components.

---

## Implementation Order

1. Speed inference dbt models (foundation, unblocks everything)
2. Multi-point ingestion + schema migration
3. Time-aware scoring query + new API endpoint
4. App UI for start time picker + segment breakdown
5. Speed override (can ship independently anytime)

## Dependencies

- Migration on `raw_hourly_forecast` (add `segment_index` column)
- Backfill: re-run ingestion for all routes with multi-point sampling
- Open-Meteo API: ~5x current call volume (still within free tier)
