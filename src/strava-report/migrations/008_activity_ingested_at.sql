-- One-off: adds ingested_at TIMESTAMP to the activity landing tables.
--
-- The append-only pipeline re-fetches the last 30 activities every night, so
-- new_activities holds one row per activity per sync, all sharing an identical
-- start_date_local. The dbt dedup (activities_features) needs ingested_at to
-- pick the newest ingest deterministically; without it, an arbitrary duplicate
-- wins, which is how a single failed photo fetch wiped photos from the report
-- (see 2026-12 photos regression).
--
-- Order matters: run the prod step BEFORE deploying the updated pipeline —
-- pandas-gbq appends with the new schema column and fails against the old table.
-- Idempotent.

-- Step 1: QA schema change.
ALTER TABLE `secret-compass-181513.strava_qa.new_activities`
  ADD COLUMN IF NOT EXISTS ingested_at TIMESTAMP;

-- Step 2: Prod schema change (before the next pipeline execution).
ALTER TABLE `secret-compass-181513.strava.new_activities`
  ADD COLUMN IF NOT EXISTS ingested_at TIMESTAMP;

-- No dbt rebuild required: activities_features uses ingested_at only as a
-- dedup tiebreaker and does not expose it. Rows appended before this migration
-- have ingested_at NULL, which the dedup sorts last, so the first post-migration
-- sync wins for every recently re-fetched activity.
