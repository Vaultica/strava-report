# DevOps Runbook

Infrastructure commands for rebuilding or modifying the GCP environment.
Commands that are part of GHA workflows (build, deploy) are excluded — see `.github/workflows/`.

---

## Workload Identity Federation (WIF) Setup

WIF allows GitHub Actions to authenticate to GCP via OIDC tokens without stored credentials.

### 1. Create Workload Identity Pool

```bash
gcloud iam workload-identity-pools create github-pool \
  --project=secret-compass-181513 \
  --location=global \
  --display-name="GitHub Actions Pool"
```

### 2. Create GitHub OIDC Provider

```bash
gcloud iam workload-identity-pools providers create-oidc github-provider \
  --project=secret-compass-181513 \
  --location=global \
  --workload-identity-pool=github-pool \
  --issuer-uri="https://token.actions.githubusercontent.com" \
  --allowed-audiences="https://iam.googleapis.com/projects/759946514926/locations/global/workloadIdentityPools/github-pool/providers/github-provider" \
  --attribute-mapping="google.subject=assertion.sub,attribute.repository=assertion.repository,attribute.ref=assertion.ref" \
  --attribute-condition="attribute.repository == 'Vaultica/strava-report'"
```

### 3. Create GitHub Actions Service Account

```bash
gcloud iam service-accounts create github-actions \
  --display-name="GitHub Actions Deployment" \
  --project=secret-compass-181513
```

### 4. Grant IAM Roles to github-actions SA

```bash
# Cloud Run Admin
gcloud projects add-iam-policy-binding secret-compass-181513 \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/run.admin"

# Cloud Build Editor
gcloud projects add-iam-policy-binding secret-compass-181513 \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/cloudbuild.builds.editor"

# Artifact Registry Writer
gcloud projects add-iam-policy-binding secret-compass-181513 \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/artifactregistry.writer"

# BigQuery Job User
gcloud projects add-iam-policy-binding secret-compass-181513 \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/bigquery.jobUser"

# Secret Manager Secret Accessor
gcloud projects add-iam-policy-binding secret-compass-181513 \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/secretmanager.secretAccessor"

# Storage Admin (for Cloud Build bucket)
gcloud projects add-iam-policy-binding secret-compass-181513 \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/storage.admin"

# Service Usage Consumer
gcloud projects add-iam-policy-binding secret-compass-181513 \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/serviceusage.serviceUsageConsumer"
```

### 5. Allow WIF Provider to Impersonate Service Account

```bash
gcloud iam service-accounts add-iam-policy-binding \
  github-actions@secret-compass-181513.iam.gserviceaccount.com \
  --member="principalSet://iam.googleapis.com/projects/759946514926/locations/global/workloadIdentityPools/github-pool/attribute.repository/Vaultica/strava-report" \
  --role="roles/iam.workloadIdentityUser"
```

### 6. Grant actAs on Job/Service Service Accounts

```bash
# For strava-routes-job (uses strava-runner-sa)
gcloud iam service-accounts add-iam-policy-binding \
  strava-runner-sa@secret-compass-181513.iam.gserviceaccount.com \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/iam.serviceAccountUser"

# For weather-api prod (dedicated runtime SA)
gcloud iam service-accounts add-iam-policy-binding \
  weather-api-runtime@secret-compass-181513.iam.gserviceaccount.com \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/iam.serviceAccountUser"

# For weather-api QA (dedicated runtime SA)
gcloud iam service-accounts add-iam-policy-binding \
  weather-api-qa-runtime@secret-compass-181513.iam.gserviceaccount.com \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/iam.serviceAccountUser"

# For dashboard app (default compute SA)
gcloud iam service-accounts add-iam-policy-binding \
  759946514926-compute@developer.gserviceaccount.com \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/iam.serviceAccountUser"
```

### 7. Enable Required APIs

```bash
gcloud services enable iamcredentials.googleapis.com --project=secret-compass-181513
```

### 8. Grant Storage Access to Cloud Build Bucket

```bash
gcloud storage buckets add-iam-policy-binding gs://secret-compass-181513_cloudbuild \
  --member="serviceAccount:github-actions@secret-compass-181513.iam.gserviceaccount.com" \
  --role="roles/storage.objectAdmin"
```

---

## Cloud Run Jobs

### Weather Pipeline Job

```bash
# Create
# NOTE: 4 CPU / 16Gi is required — the pipeline accumulates ~1.35M rows in
# memory before loading (512Mi OOMs around cell 141/2144). Memory is capped
# at 4Gi per CPU, hence 4 CPU for 16Gi. Timeout 3600s covers slow runs.
 gcloud run jobs create weather-pipeline-job \
  --image=europe-west2-docker.pkg.dev/secret-compass-181513/strava-repo/weather-pipeline:latest \
  --project=secret-compass-181513 \
  --region=europe-west2 \
  --set-env-vars="ROUTES_DATASET=strava" \
  --max-retries=1 \
  --cpu=4 \
  --memory=16Gi \
  --task-timeout=3600s

# Update image
 gcloud run jobs update weather-pipeline-job \
  --image=europe-west2-docker.pkg.dev/secret-compass-181513/strava-repo/weather-pipeline:latest \
  --project=secret-compass-181513 \
  --region=europe-west2

# Update resources (memory is capped at 4Gi per CPU)
 gcloud run jobs update weather-pipeline-job \
  --cpu=4 --memory=16Gi --task-timeout=3600s \
  --project=secret-compass-181513 \
  --region=europe-west2

# Execute manually
 gcloud run jobs execute weather-pipeline-job \
  --project=secret-compass-181513 \
  --region=europe-west2
```

### Cloud Scheduler

```bash
# IAM prerequisites (both were missing and caused silent failures):

# 1. Invoker on the job for the caller SA
gcloud run jobs add-iam-policy-binding weather-pipeline-job \
  --member="serviceAccount:759946514926-compute@developer.gserviceaccount.com" \
  --role="roles/run.invoker" \
  --project=secret-compass-181513 \
  --region=europe-west2

# 2. Token minter: the Cloud Scheduler service agent needs permission to
#    mint tokens as the caller SA
gcloud iam service-accounts add-iam-policy-binding \
  759946514926-compute@developer.gserviceaccount.com \
  --member="serviceAccount:service-759946514926@gcp-sa-cloudscheduler.iam.gserviceaccount.com" \
  --role="roles/iam.serviceAccountTokenCreator" \
  --project=secret-compass-181513

# Create scheduler (every 3h at :00 UTC)
# NOTE: uses OAuth access tokens, NOT OIDC — the run.googleapis.com admin
# endpoint rejected OIDC ID tokens (401) regardless of audience. The URI must
# be the v2 format; the older apis/run.v1/namespaces/... path returns 404.
gcloud scheduler jobs create http weather-ingestion-scheduler \
  --schedule="0 */3 * * *" \
  --uri="https://run.googleapis.com/v2/projects/secret-compass-181513/locations/europe-west2/jobs/weather-pipeline-job:run" \
  --http-method=POST \
  --oauth-service-account-email="759946514926-compute@developer.gserviceaccount.com" \
  --oauth-token-scope="https://www.googleapis.com/auth/cloud-platform" \
  --project=secret-compass-181513 \
  --location=europe-west2

# Trigger manually (exercises the same chain as the schedule)
gcloud scheduler jobs run weather-ingestion-scheduler \
  --project=secret-compass-181513 \
  --location=europe-west2

# Troubleshooting: check the last attempt result and the executions log
# (log name: cloudscheduler.googleapis.com/executions).
# status.code 5 = NOT_FOUND (wrong URI); UNAUTHENTICATED = auth/IAM config.
gcloud scheduler jobs describe weather-ingestion-scheduler \
  --project=secret-compass-181513 --location=europe-west2
```

---

## Cloud Run Services

### Weather API

```bash
# Deploy
cd weather_api
gcloud run deploy weather-api \
  --source . \
  --project=secret-compass-181513 \
  --region=europe-west2 \
  --service-account=weather-api-runtime@secret-compass-181513.iam.gserviceaccount.com \
  --allow-unauthenticated \
  --set-env-vars="ROUTES_DATASET=strava" \
  --set-secrets="WEATHER_API_KEY=weather-api-key:latest,MISTRAL_API_KEY=mistral-api-key:latest"

# Update env vars
gcloud run services update weather-api \
  --set-env-vars="ROUTES_DATASET=strava" \
  --project=secret-compass-181513 \
  --region=europe-west2
```

### Weather API (QA)

Runs as `weather-api-qa-runtime@` (BigQuery READER on `strava_qa` only, jobUser,
secretAccessor on its two secrets) — never the default compute SA.

```bash
cd weather_api
gcloud run deploy weather-api-qa \
  --source . \
  --project=secret-compass-181513 \
  --region=europe-west2 \
  --service-account=weather-api-qa-runtime@secret-compass-181513.iam.gserviceaccount.com \
  --allow-unauthenticated \
  --set-env-vars="ROUTES_DATASET=strava_qa" \
  --set-secrets="WEATHER_API_KEY=weather-api-key:latest,MISTRAL_API_KEY=mistral-api-key:latest"
```

### Dashboard App

```bash
cd src/strava-report/report
gcloud run deploy strava-report \
  --source . \
  --project=secret-compass-181513 \
  --region=europe-west2 \
  --allow-unauthenticated
```

---

## Secret Manager

```bash
# Create weather API key secret
echo -n "<api-key>" | gcloud secrets create weather-api-key \
  --data-file=- \
  --project=secret-compass-181513

# Grant access to default compute SA
gcloud secrets add-iam-policy-binding weather-api-key \
  --member="serviceAccount:759946514926-compute@developer.gserviceaccount.com" \
  --role="roles/secretmanager.secretAccessor" \
  --project=secret-compass-181513
```

---

## BigQuery Tables

Weather tables are created via migration:

```bash
# QA (STEP 1 of 009_weather_tables.sql)
bq --project_id=secret-compass-181513 query --use_legacy_sql=false < src/strava-report/migrations/009_weather_tables.sql

# Prod (STEP 2 — only after QA passes)
# Run the CREATE TABLE statements for strava dataset manually or via bq query
```

---

## Artifact Registry

```bash
# List repositories
gcloud artifacts repositories list \
  --project=secret-compass-181513 \
  --location=europe-west2

# Build and push weather pipeline image
# Build from a clean origin/main checkout (see scripts/deploy.sh) so the
# image can never silently go stale vs the deployed code.
cd src/strava-report
gcloud builds submit --config cloudbuild.weather.yaml \
  --project=secret-compass-181513 \
  --timeout=600s

# Build and push main pipeline image
cd src/strava-report
gcloud builds submit --config cloudbuild.yaml \
  --project=secret-compass-181513 \
  --timeout=600s
```
