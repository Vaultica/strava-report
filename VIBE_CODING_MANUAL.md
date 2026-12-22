# Vibe Coding Agent Manual

A quick-reference developer guide for vibe coding on **strava-report**, preserving **Conceptual Integrity** and optimizing token costs.

---

## 1. The Vibe Coding Delivery Loop

To move fast while preserving architectural integrity across pipelines, dbt models, and APIs, follow the four-step delivery loop:

1. **Explore & Plan (Workhorse):** Align on schema, API contracts, and pipeline boundaries before writing code.
2. **Build & Iterate (Workhorse):** Implement surgical changes inside `data_pipeline/`, `models/strava/`, or `weather_api/`.
3. **Audit & Verify:** Run `dbt test --target qa` and pipeline tests. Review `git diff` before committing.
4. **Ship & Close:** Trigger GHA workflow for deployment. Update `CHANGELOG.md` when finishing a build session.

---

## 2. Model Tiering & Cost Strategy

| Tier | Model | When to Use in strava-report |
| :--- | :--- | :--- |
| **Ultra-Budget** | Cheap/fast model | • Running dbt tests & pipeline tests<br>• Updating markdown docs & code formatting |
| **Workhorse (Default)** | Standard model | • Writing pipeline scripts (`data_pipeline/*.py`)<br>• Crafting dbt models (`models/strava/*.sql`)<br>• Building FastAPI endpoints (`weather_api/*.py`) |
| **Deep Reasoning** | Pro model | • Architectural redesigns & multi-pipeline refactors<br>• Scoring formula calibration & algorithm design<br>• Complex BigQuery partition optimization |

> **Note:** Model names are intentionally generic. Adjust to your available Vibe/Mistral models.

---

## 3. Dynamic Model Switching

```bash
# Switch to cheap model for routine edits:
/model set <cheap-model-id>

# Switch back to workhorse model for feature coding:
/model set <workhorse-model-id>

# Persist default model across restarts:
/model set <workhorse-model-id> --persist
```

---

## 4. Parallel Spec-Driven Builds (Git Worktrees)

When running multiple autonomous agents in parallel (see `AGENT_WORKFLOW_GUARDRAILS.md`):

1. **Spin Up One Worktree per Feature:**
   ```bash
   git worktree add ../strava-report-weather -b feat/weather-scoring-v2
   git worktree add ../strava-report-api -b feat/api-cache-layer
   ```

2. **Isolate Feature Environment & Ports:**
   - Use distinct local ports (e.g., 8899, 8900) for API testing.
   - Never commit version bumps or shared config changes in parallel branches.

---

## 5. Context Hygiene (`.vibeignore`)

`.vibeignore` excludes `.venv/`, `__pycache__/`, `.git/`, `.env`, `target/`, and temporary artifacts so file searches stay fast and cheap. Restart Vibe after editing `.vibeignore`.

---

## 6. Fast Developer Cheatsheet

```bash
# Run dbt tests against QA:
cd src/strava-report && ../../.venv/bin/dbt test --target qa

# Run a single dbt model:
cd src/strava-report && ../../.venv/bin/dbt run --target qa --select route_weather_windows

# Run weather ingestion locally (QA):
cd src/strava-report && ROUTES_DATASET=strava_qa ../../.venv/bin/python data_pipeline/get_weather_forecasts.py --max-routes 5

# Run weather API locally:
cd weather_api && ROUTES_DATASET=strava_qa WEATHER_API_KEY=test-key ../../.venv/bin/python -m uvicorn main:app --port 8899

# Inspect uncommitted changes:
git status && git diff HEAD
```
