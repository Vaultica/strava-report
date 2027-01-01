# Changelog

All notable changes to this project are documented here.

## [Unreleased]

### Added — Bookmarked score-trend QA prototype (Issue #83)

**Date:** 2026-12-30

- On-demand seven-day RideCast score history above the route map for device-local bookmarked routes
- Raw-vintage coverage exclusions, a 15-minute per-process API cache, and stale-request protection in Flutter
- QA prototype only: the shared-key API has no user identity and cannot verify bookmarks, so starred-only gating is controlled by the Flutter UI; no scheduler or production deployment is included

### Added — Route conditions chart (Issue #74)

**Date:** 2026-12-30

- Line chart below segment conditions with temperature, wind and rain-probability chips
- Elapsed-time axis with local-time labels, raw units and missing-data states

### Added — Weather Window Watch (Phase 1)

**Date:** 2026-12-22

#### Backend Pipeline
- New `weather-pipeline-job` Cloud Run job for Open-Meteo weather ingestion
- New BQ tables: `raw_hourly_forecast`, `route_weather_windows`, `weather_alerts`
- New ingestion script: `data_pipeline/get_weather_forecasts.py`
- New dbt models: `stg_weather__hourly`, `route_weather_windows`, `weather_alerts`
- Cloud Scheduler: `weather-ingestion-scheduler` (every 3h at :00 UTC)

#### Read API
- New `weather-api` Cloud Run service (FastAPI)
- Endpoints: `/windows`, `/routes`, `/routes/{id}/windows`, `/alerts`, `/health`
- Auth: `X-API-Key` header (secret in Secret Manager)
- API key stored in macOS Keychain: `strava-report/weather-api-key`

#### CI/CD
- GitHub Actions workflows with Workload Identity Federation (WIF):
  - `deploy-weather.yml` — weather pipeline + API deployment
  - `deploy-strava.yml` — main pipeline + dashboard deployment
- WIF pool: `github-pool`, provider: `github-provider`
- Service account: `github-actions@secret-compass-181513.iam.gserviceaccount.com`
- No stored GCP credentials in GitHub secrets

#### Schema Changes
- Migration `009_weather_tables.sql` — creates 3 weather tables (QA + prod)
- `sources.yml` — added `raw_hourly_forecast` source
- `schema.yml` — added weather model descriptions

#### Infrastructure
- Artifact Registry repo: `strava-repo/weather-pipeline`
- Cloud Build configs: `cloudbuild.weather.yaml`, `cloudbuild.yaml`
- IAM: `iamcredentials.googleapis.com` API enabled

## [Previous]

### PR #45 — Enrichment Efficiency & Bug Fixes (merged 2026-12-22)
- `fetch_existing_enrichment` dedup fix
- `enrich_routes.py` efficiency improvements + progress logging
- `qa_seed.sh` — added `new_activities` to snapshot

### PR #42 — Pipeline Operations (merged 2026-12-22)
- Sync/enrich pipeline operations with per-source selection
- `enrich_routes.py` for re-enrichment from stored geometry
- L2/L3 integration tests
