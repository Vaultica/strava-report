# Test plan — route sync/enrich pipeline

Status: **plan** — the prerequisite enabler below is **not yet implemented**.
Prepared for PR #42 (sync/enrich operations, source selection, fetch-all, `enrich_routes.py`).

Goal: validate the pipeline changes with good scenario coverage and a large enough
sample **without re-fetching/re-enriching everything from scratch**. Route enrichment
(Overpass surface + Nominatim geocode) is slow and rate-limited, so the plan is built
to avoid paying for it except in one small, bounded live sample.

## Core principle
Test **deltas against a snapshot**, and never pay for enrichment you don't need.

1. **Snapshot, don't re-fetch** — copy the prod landing tables into a QA dataset with a
   BigQuery table copy (free; no source API call, no enrichment).
2. **Seed scenarios, don't wait for them** — mint tiny variants that *force* each case
   (bump an `updated_at` to simulate an edit, set `surface=NULL` to simulate a deferred
   route, insert a synthetic id to simulate a new route).
3. **Stub or cap enrichment** — unit tests mock `enrich_route_surface` / `reverse_geocode`;
   integration runs cap `--max-enrich` to a tiny number or stub the helpers, so
   Overpass/Nominatim cost stays bounded.

## Prerequisite enabler (NOT yet implemented)
The pipeline currently **cannot** be pointed at a QA dataset safely:

- `PROJECT_ID` is hardcoded in `data_pipeline/strava_auth.py`.
- The three fetchers share a single `BQ_DESTINATION_TABLE` env var (a latent collision
  bug — setting it would make all three write to one table).
- `enrich_routes.py` hardcodes `SOURCE_TABLES`.

Add a per-source dataset/table override (e.g. a `ROUTES_DATASET` env var defaulting to
`strava`) so tests can target `strava_qa.*` instead of prod. ~10 lines.
**Do not run the pipeline against a QA dataset until this exists** — otherwise QA runs
read/write the prod tables.

## QA dataset setup (one-time, cheap)
```bash
bq mk --dataset secret-compass-181513:strava_qa
# Snapshot = table copy: no re-fetch, no enrichment
bq cp strava.new_routes      strava_qa.new_routes
bq cp strava.rwgps_routes    strava_qa.rwgps_routes
bq cp strava.komoot_routes   strava_qa.komoot_routes
```
Then mint scenario variants with small `UPDATE`/`INSERT` statements against `strava_qa.*`
(bump one route's `updated_at`, null out another's `surface`, insert a synthetic new id).
Each scenario gets its own seeded row — you never wait for a real edit.
(Commands are illustrative; run from an authenticated environment with bq access.)

## Test layers (cheap → expensive)
| Layer | What it proves | Cost | Enrichment paid? |
|---|---|---|---|
| **L1 Unit** (mocked) | protection matrix, change-detection, caps, dispatch, fetch-all pagination | free, ms | no (mocked) |
| **L2 QA integration** | BigQuery read/write round-trip, append schema, skip-vs-append deltas, source routing | low (BQ copy + queries) | stubbed or `--max-enrich 2` |
| **L3 Live smoke** | real Overpass/Nominatim outcomes look sane | bounded | yes — tiny sample only |

## Scenario matrix → cheapest method that covers it
| Scenario (from PR #42) | Method | Live enrichment? |
|---|---|---|
| fetch-all returns every route (no cap) | L1: mock paginated responses, assert count = full | no |
| unchanged route skipped (no new row) | L2: seed matching `updated_at`, run, assert no append / `fetched_at` unchanged | no |
| new route enriched + appended | L2: seed synthetic id, stub enrichment, assert one append | stubbed |
| edited route (`updated_at` bumped) re-enriched | L2: seed bumped `updated_at`, assert new row appended | stubbed |
| deferred (`surface NULL`) retried | L2: seed `surface=NULL`, assert it is picked up | stubbed |
| `--replace` full reprocess | L1/L2 on QA only — **never prod** | stubbed |
| `--source` all/single/subset + legacy `routes`/`all` | L1 dispatch test | no |
| `enrich --type location / surface / both` | L2 on QA snapshot (reads stored coords — **no source fetch**) | stubbed/capped |
| komoot surface **rejected** | L1 + L2 assert non-zero exit and zero writes | no |
| rwgps surface **fill-NULL only** (native preserved) | L2: seed a native-surface row + a NULL row, assert only the NULL is filled | stubbed |
| strava surface **recomputed** | L2: seed an existing surface, assert it is overwritten | stubbed |
| `--max-enrich` cap defers | L1 | no |
| only-changed rows appended (no-op → no append) | L2: run twice, assert 2nd run appends 0 | no |
| append uses correct schema (round-trip) | L2: assert appended row reads back with same types | no |
| entrypoint bad flag rejected | L1 | no |

## Sample size ("large enough" without the cost)
- **Deterministic logic** (skip/append, routing, protection, change-detection, schema):
  run against the **full QA snapshot** (~138+ routes). Cheap because enrichment is stubbed
  or routes are seeded as "unchanged" (the reuse path skips enrichment). Full set = full
  confidence at ~zero enrichment cost.
- **Non-deterministic live enrichment** (L3): a **stratified sample of ~12 routes** —
  3 surface classes (paved / mixed / mostly_unpaved) × 2 sources (strava, rwgps) ×
  with/without coords, plus 1–2 rural routes (Overpass coverage is thin there). Bounds the
  expensive calls while covering the outcome space (~1–2s throttle each → under a minute).

## Pass / fail criteria
- **L1:** all unit tests green; run on every change.
- **L2:** for each seeded scenario assert the **delta** — *which* rows gained a new
  `fetched_at` and *which fields* changed — not a full re-read. Idempotency: a second
  identical run appends **0** rows.
- **L3:** sampled routes return a non-null `surface_class` where OSM coverage exists and
  `city`/`country` populate; failures degrade to `(None, None)` without crashing.

## Suggested build order (for the next agent)
1. Dataset-override enabler (prerequisite above).
2. `scripts/qa_seed.sh` — snapshot prod → `strava_qa` and mint the scenario variants.
3. L2 harness `test_enrich_integration.py` that runs against `strava_qa` with enrichment stubbed.
4. L3 stratified live smoke (manual, capped).

## Coverage already on this branch
- `test_enrich_routes.py` (13 tests): protection matrix, change-detection, native-surface
  preservation, coords parsing, `--max-enrich` cap.
- `test_get_strava_routes.py` (17 tests): fetch-all pagination, reuse/skip, edited-route
  re-enrichment, deferral.
- `entrypoint.sh` dispatch smoke-tested with stubbed `python`/`dbt`.

## Known pre-existing failures (NOT introduced by this PR)
- `data_pipeline`: `test_get_ridewithgps_routes.TestMainFlow.test_main_pipeline_flow`
  (expects `load_to_bigquery(df)`; code calls `load_to_bigquery(df, replace=False)`).
- `report/`: `test_app_helpers.py` — 2 environmental errors (e.g. missing `flask`).
Both reproduce identically on pristine `main`; leave them unless separately asked.
