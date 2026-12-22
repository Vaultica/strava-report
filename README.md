# strava-report
My Strava activities reporting

## Status & Current State: Activity Photos (Deferred)
- **OAuth Scope:** Fetching activity photos via Strava API v3 requires tokens generated with the `activity:read_all` (or `read_all`) scope.
- **Pipeline & BigQuery:** The data pipeline (`get_strava_activities.py`) and dbt models (`activities_features`) support serializing photo URLs into `photos_json`.
- **UI & Display:** Photo carousels and view toggles are implemented in `app.py`, but full UI display debugging has been deferred for future iterations.

# CI/CD test
