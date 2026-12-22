# strava-report: Multi-Agent & Autonomous Build Guardrails

Operational constitution for running single or parallel coding agents in spec-driven, non-interactive sessions on **strava-report** without stepping on shared files, live databases, or production infrastructure.

---

## 1. Core Execution Rules for Autonomous / Non-Interactive Sessions

1. **Spec-Driven Entry:** Every coding session must bind to an explicit feature or ticket defined in `CHANGELOG.md` or the project roadmap.
2. **Hard Command Prohibitions (Never Execute Unattended):**
   - **Live Deployments:** `gcloud run deploy`, `gcloud run jobs update`, `gcloud scheduler jobs ...` (use GHA workflows instead)
   - **Remote Git Mutations:** `git push`, `git push --force`, branch deletion on `origin`
   - **Destructive / Production Data Mutations:** `bq rm`, `DROP TABLE`, `TRUNCATE TABLE`, unbatched `DELETE`/`MERGE` on production `strava.*` tables
3. **Mandatory Local Validation:** Before reporting completion or opening a PR, the agent MUST pass:
   ```bash
   cd src/strava-report && ../../.venv/bin/dbt test --target qa
   ```

---

## 2. Parallel Worktree & File Ownership Discipline

When running multiple autonomous agents simultaneously:

1. **Git Worktree Isolation:**
   - Each agent operates in its own dedicated git worktree and branch:
     ```bash
     git worktree add ../strava-report-<feature-id> -b feat/<feature-id>-<slug>
     ```
2. **Forbidden Files in Feature Branches:**
   - Parallel branches **MUST NOT** modify shared release artifacts or global configuration files to prevent merge conflicts:
     - `CHANGELOG.md`
     - `.github/workflows/*.yml`
     - `src/strava-report/profiles.yml`
   - Changelog synchronization and workflow changes are strictly reserved for the final integration/session closure phase.

---

## 3. Data, Schema & Cache Namespacing

To prevent parallel test runs or pipeline jobs from corrupting production BigQuery tables:

1. **BigQuery Tables:**
   - Experimental pipelines, schema migrations, or backfills must write to QA dataset (`strava_qa`) or feature-suffixed tables rather than production (`strava`).
2. **dbt Targets:**
   - Always use `--target qa` for testing. Never run `dbt run` without a target against prod.

---

## 4. Integration & Merge Protocol

1. **Rebase Before PR:**
   - Before requesting review or merging, rebase feature branches against `origin/main`:
     ```bash
     git fetch origin && git rebase origin/main
     ```
2. **Verification Gate:**
   - Run the full dbt test suite (`dbt test --target qa`) after rebasing and before signaling completion.

---

## 5. Session Closure Audit

1. **Mandatory Checklist Reconciliation:**
   - During session closure (`@session_closer`), agents **MUST** audit `CHANGELOG.md` and recent git commits against the project roadmap.
   - Every feature completed during the session must have its corresponding entry added to `CHANGELOG.md` before commit and push.
