#!/bin/bash
set -euo pipefail

REPO="$(cd "$(dirname "$0")/.." && pwd)"
PROJECT="secret-compass-181513"
REGION="europe-west2"
SERVICE="weather-api-qa"
DATASET="strava_qa"
EXPECTED_BRANCH="vibe/route-card-redesign-62d2d8"
BRANCH="$(git -C "$REPO" branch --show-current)"
HEAD="$(git -C "$REPO" rev-parse --short HEAD)"

if [[ "$BRANCH" != "$EXPECTED_BRANCH" ]]; then
  echo "Refusing: expected $EXPECTED_BRANCH, found ${BRANCH:-detached HEAD}." >&2
  exit 1
fi

if [[ "${CONFIRM_QA_DEPLOY:-}" != "yes" ]]; then
  echo "Refusing to deploy without CONFIRM_QA_DEPLOY=yes."
  echo "Target: $SERVICE / $DATASET from $BRANCH@$HEAD"
  exit 2
fi

if [[ -n "$(git -C "$REPO" status --porcelain)" ]]; then
  echo "Refusing: the checkout has uncommitted changes." >&2
  git -C "$REPO" status --short >&2
  exit 1
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
git -C "$REPO" archive HEAD weather_api | tar -x -C "$TMP"

echo "Deploying $BRANCH@$HEAD to $SERVICE using $DATASET"
gcloud run deploy "$SERVICE" \
  --source "$TMP/weather_api" \
  --project "$PROJECT" \
  --region "$REGION" \
  --set-env-vars="ROUTES_DATASET=$DATASET" \
  --set-secrets="WEATHER_API_KEY=weather-api-key:latest,MISTRAL_API_KEY=mistral-api-key:latest"
