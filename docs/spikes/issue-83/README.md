# Issue #83 score-trend spike

[Issue #83](https://github.com/Vaultica/strava-report/issues/83) asks for the overall RideCast score to be shown against forecast ingestion time. This is a **QA-only, data-first spike**. It does not change the API, Flutter app, production data, or deployment configuration, and it does not close the feature issue.

## Open the results

- [Chart index](index.html)
- [Col de Siu](col-de-siu.html)
- [Voiron Loop](voiron-loop.html)
- [Tour of Sussex](tour-of-sussex.html)
- [Aggregate results and query metrics](results.json)
- [Generator](../../../scripts/spikes/issue_83_score_trend.py)
- [Bounded QA SQL](../../../scripts/spikes/issue_83_queries.sql)

The HTML files are generated; edit the generator rather than hand-editing them.

## Fixed scope

| Input | Value |
| --- | --- |
| Dataset | `secret-compass-181513.strava_qa` only |
| Ride start | `2026-12-31 09:00:00 UTC` |
| Ingestion window | `2026-12-23 21:13:45 UTC` through `2026-12-30 21:13:45 UTC` |
| History filter | `ingested_at`, not `forecast_time` |
| Reconstruction | Current route metadata, current predicted speed, multiplier `1.0` |
| Routes | Col de Siu (40.2 km), Voiron Loop (44.4 km), Tour of Sussex (339.6 km) |
| Scoring | Existing `weather_api/db.py:get_ride_score` |

The dynamic `forecast_time` bounds retain partition pruning. The seven-day `ingested_at` predicate is a history filter, not partition pruning, because the table is partitioned by `forecast_time`.

## Method

1. Bound raw rows by route, ride start, route duration plus two hours, and the fixed ingestion window.
2. Check each route/vintage for expected segment indices, expected forecast-time counts, and null scoring fields. Exclude and log incomplete or schema-incompatible vintages; never turn them into `0.0`.
3. Reconstruct one row per segment and vintage in SQL. Arrival fractions use the current segment count and predicted speed, matching the production scorer. Ties use the earlier `forecast_time`.
4. Pass both the reconstructed rows and the full raw rows through the **actual production `get_ride_score` function**. A stubbed `db.query` supplies rows; the RideCast formula is not copied into the spike.
5. Compare every reconstructed vintage with direct full-raw scoring, including per-segment arrival time, selected forecast time, and score. Compare the latest reconstruction with current `stg_weather__hourly` scoring.
6. Export only aggregate scores, coverage, parity, and performance metadata. Raw rows and precise coordinates remain in a temporary input directory and are not committed.

## Findings

### Parity and coverage

- **6/6** reconstructed points exactly match direct full-raw scores and segment selections.
- **3/3** latest reconstructions exactly match current staging scores; current staging also matches direct scoring of the latest full raw vintage.
- All observed deltas are **0.0000**, within the allowed `0.01` rounding tolerance.
- QA contains only **two usable vintages per route** for this target. These are real charts, but not yet a meaningful seven-day trend.
- **0** partial or schema-incompatible vintages were present in the bounded extract. Synthetic self-checks confirm that missing segments and null metrics are excluded and logged.
- Voiron Loop's older **0.00** is a genuine clamped RideCast score for a complete vintage, not a missing-data fallback.

| Route | 2026-12-27 15:38 UTC | 2026-12-29 11:15 UTC | Change |
| --- | ---: | ---: | ---: |
| Col de Siu | 3.38 | 0.55 | -2.83 |
| Voiron Loop | 0.00 | 2.14 | +2.14 |
| Tour of Sussex | 2.82 | 1.92 | -0.90 |

### Performance

Single-route closest-row queries were dry-run first and then run sequentially. Local scoring timings are single-run measurements, not benchmarks.

| Route | Dry-run estimate | Actual processed | Query latency | Slot time | Rows | Direct score avg | Reconstruction avg | Latest staging |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Col de Siu | 188.9 MB | 182.2 MB | 1359 ms | 275 ms | 8 | 0.141 ms | 0.066 ms | 0.043 ms |
| Voiron Loop | 188.9 MB | 182.2 MB | 1289 ms | 214 ms | 10 | 0.052 ms | 0.040 ms | 0.046 ms |
| Tour of Sussex | 188.9 MB | 182.2 MB | 1577 ms | 288 ms | 68 | 0.427 ms | 0.231 ms | 0.474 ms |

Combined extracts avoided repeating that scan per route:

| Extract | Rows | Processed | Billed | Slot time | Elapsed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Closest rows, all routes/vintages | 86 | 188.9 MB | 189.8 MB | 770 ms | 1724 ms |
| Full raw rows, all routes/vintages | 1228 | 182.2 MB | 182.5 MB | 506 ms | 2135 ms |
| Latest staging rows | 614 | 182.2 MB | 182.5 MB | 435 ms | Not isolated |

**Cost finding:** filtering the closest-row query to one route still processed about 182 MB for every route. The route filter did not reduce this scan, so a production design should use one bounded multi-route request or a precomputed aggregate, not an N+1 query per route.

Across all exploratory, combined, and repeated per-route executions, the spike processed **1,309,524,942 bytes** and was billed for **1,334,837,248 bytes**. Dry runs are excluded. This total includes repeated measurements and should not be mistaken for the cost of one optimized request.

## Recommendation

**Conditional go for a shared, bounded endpoint design; no-go for immediate feature rollout.** Reconstruction is correct and local scoring is sub-millisecond even for 34 segments. The remaining risks are data history, query cost, and unverified app behavior.

Before production implementation:

1. Extract a scoring-core function that accepts supplied rows, with characterization tests, instead of relying on the spike's query stub.
2. Design one bounded multi-route `score-trend` request with `start_time` and `speed_multiplier`, explicit coverage/exclusion metadata, byte guards, and caching or precomputation. Return aggregates, not raw rows or coordinates.
3. Collect more real ingestion vintages and add synthetic empty, one-point, many-point, partial, and null-metric fixtures.
4. Add the Dart client/model and a score-versus-ingestion chart above the map. Keep it distinct from PR #104's weather-versus-arrival chart and protect against stale async responses.
5. Run Flutter and on-device verification; neither was performed in this spike.
6. Handle the separate 0°C scoring bug independently. `weather_api/db.py` currently uses `closest.get('temp_c') or 20.0`, which incorrectly treats 0°C as missing; this spike deliberately did not change it.

## Reproduce

Requirements: Python 3 and read-only access to the QA dataset. The generator uses only the Python standard library and stubs the unavailable BigQuery client module; it never creates a BigQuery client.

1. Run the five statements in `scripts/spikes/issue_83_queries.sql` individually, in file order: params, coverage, closest rows, full raw rows, latest staging rows. Dry-run the expensive statements first and record bytes, slot time, elapsed time, and row counts.
2. Create `.spike-issue-83-input/` with these files:
   - `closest.json`, `full_raw.json`, and `latest.json`: JSON arrays of row objects from the third, fourth, and fifth statements.
   - `params.json`: an object containing `extracted_at`, `start_time`, `ingested_after`, `ingested_before`, and a `routes` array. Each route needs `route_id`, `slug`, `name`, `distance_km`, `base_speed_kmh`, `speed_confidence`, `total_hours`, and `upper_seconds` from the params result, plus `expected_segments` and `expected_forecast_times` from coverage.
   - `query_metrics.json`: an object with `stages` and `per_route_closest` arrays containing the measured fields shown in `results.json`.
3. Run:

   ```bash
   python scripts/spikes/issue_83_score_trend.py \
     --input .spike-issue-83-input \
     --output docs/spikes/issue-83
   ```

4. The script exits nonzero if full-raw or latest-staging parity fails. It also asserts that coordinate and raw geometry fields are absent from aggregate output.
5. Delete `.spike-issue-83-input/` after generation. Do not commit it or any other raw forecast extract.

## Verification and limits

- `python -m py_compile scripts/spikes/issue_83_score_trend.py weather_api/*.py` — passed.
- `python scripts/spikes/issue_83_score_trend.py` — passed; 6/6 full-raw parity and 3/3 latest-staging parity.
- Standard-library structural checks — passed for four HTML files, local links, inline assets, empty/one/eight-point SVG generation, five read-only QA SQL statements, and aggregate-only output.
- BigQuery statements were read-only `SELECT` queries against QA with fixed bounds and labels. Production was not queried or modified.
- Query elapsed times include connector overhead. Local scoring timings exclude JSON parsing and are not a substitute for HTTP latency measurements.
- No Flutter, HTTP endpoint, browser, or on-device check was performed. Empty/one/many-point rendering remains to be tested with fixtures when app integration begins.
