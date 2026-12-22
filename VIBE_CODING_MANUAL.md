# Vibe Coding Agent Manual

A quick-reference developer guide for vibe coding on **strava-report**, preserving **Conceptual Integrity**, optimizing token costs, dynamically switching models, and orchestrating specialized subagents.

---

## 1. The Vibe Coding Delivery Loop

To move fast while preserving architectural integrity across pipelines, dbt models, and APIs, follow the four-step delivery loop:

1. **Explore & Plan (Workhorse):** Align on schema, API contracts, and pipeline boundaries before writing code.
2. **Build & Iterate (Workhorse):** Implement surgical changes inside `data_pipeline/`, `models/strava/`, or `weather_api/`.
3. **Audit & Verify (Ultra-Budget Subagents):** Run `@reviewer` (architectural invariant check) → `@tester` (run dbt tests + pipeline tests) → `@scribe` (in-session specs & local commit).
4. **Ship & Close (Gated Subagents):** Run `@deploy_assistant` (triggers GHA workflow, pauses for human approval) and `@session_closer` when finishing a build session.

---

## 2. Model Tiering & Cost Strategy

| Tier | Model | When to Use in strava-report |
| :--- | :--- | :--- |
| **Ultra-Budget** | Cheap/fast model | • All specialized subagents (`@reviewer`, `@tester`, `@scribe`, `@deploy_assistant`, `@session_closer`)<br>• Running dbt tests & pipeline tests<br>• Updating markdown docs & code formatting |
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

## 4. Specialized Project Subagents (`.vibe/agents/`)

Subagents execute in isolated context loops on a cheap model so long test tracebacks, build logs, and diffs never bloat your main session context.

| Subagent | Role & Gate | Example Prompt |
| :--- | :--- | :--- |
| **`@reviewer`** | Audits `git diff` against `AGENTS.md` invariants, pipeline boundaries, and model docstrings. | `@reviewer audit my uncommitted changes before I run dbt` |
| **`@tester`** | Runs `dbt test --target qa` and pipeline unit tests, diagnoses tracebacks. | `@tester run dbt tests and verify weather scoring` |
| **`@scribe`** | Updates `CHANGELOG.md` or `docs/` and creates local Conventional Commits (never pushes). | `@scribe update CHANGELOG.md and stage/commit my changes` |
| **`@deploy_assistant`** | Triggers GHA workflow, **pauses for human sign-off**, verifies deployment. | `@deploy_assistant trigger weather pipeline deployment` |
| **`@session_closer`** | Triggered by **"close the build session"**: verifies `CHANGELOG.md` is up to date, **pauses before `git push`**. | `close the build session` |

---

## 5. Parallel Spec-Driven Builds (Git Worktrees)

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

## 6. Context Hygiene (`.vibeignore`)

`.vibeignore` excludes `.venv/`, `__pycache__/`, `.git/`, `.env`, `target/`, and temporary artifacts so file searches stay fast and cheap. Restart Vibe after editing `.vibeignore`.

---

## 7. Fast Developer Cheatsheet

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
