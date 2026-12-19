#!/bin/bash
# Deploy the app service and/or the nightly pipeline job from a clean
# origin/main checkout, so a job image can never silently go stale.
# Usage: scripts/deploy.sh [service|job|all]
set -euo pipefail

REPO="$(cd "$(dirname "$0")/.." && pwd)"
PROJECT=secret-compass-181513
REGION=europe-west2
SERVICE=strava-report
JOB=strava-pipeline-job
ROUTES_JOB=strava-routes-job
MODE="${1:-all}"
case "$MODE" in service|job|routes|all) ;; *) echo "Unknown mode: $MODE" >&2; exit 2 ;; esac

TMP=$(mktemp -d)
trap 'git -C "$REPO" worktree remove --force "$TMP"' EXIT
git -C "$REPO" fetch origin main -q
git -C "$REPO" worktree add --detach "$TMP" origin/main >/dev/null
SRC="$TMP/src/strava-report"

if [ "$MODE" = all ] || [ "$MODE" = service ]; then
  echo "=== Deploying service $SERVICE ==="
  gcloud run deploy "$SERVICE" --project "$PROJECT" --region "$REGION" --source "$SRC"
fi

if [ "$MODE" = all ] || [ "$MODE" = job ]; then
  echo "=== Deploying job $JOB ==="
  gcloud run jobs deploy "$JOB" --project "$PROJECT" --region "$REGION" --source "$SRC" \
    --args activities \
    --service-account "strava-runner-sa@$PROJECT.iam.gserviceaccount.com" \
    --cpu 1 --memory 1Gi --max-retries 1 --task-timeout 3600
fi

if [ "$MODE" = all ] || [ "$MODE" = routes ]; then
  echo "=== Deploying job $ROUTES_JOB ==="
  gcloud run jobs deploy "$ROUTES_JOB" --project "$PROJECT" --region "$REGION" --source "$SRC" \
    --args routes \
    --service-account "strava-runner-sa@$PROJECT.iam.gserviceaccount.com" \
    --cpu 1 --memory 1Gi --max-retries 3 --task-timeout 3600
fi
