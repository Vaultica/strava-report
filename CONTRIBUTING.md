# Contributing to strava-report

Thank you for considering a contribution. This project contains data pipelines,
dbt models, a FastAPI weather API, and a Flutter application. Keep changes
focused and include enough evidence for a reviewer to verify them.

## Start with an issue

- Open a bug report or enhancement issue before starting nontrivial work.
- Small documentation and typo fixes may go directly to a pull request.
- Link the issue from the PR, using `Closes #123` when the PR resolves it.
- Address one problem per PR. Avoid unrelated formatting or refactoring.

## Development workflow

1. Fork the repository and create a topic branch from `main`.
2. Use a descriptive branch name, such as `fix/windows-date-bound`.
3. Make the smallest complete change, including affected callers, tests,
   fixtures, and documentation.
4. Do not commit virtual environments, credentials, local tokens, build output,
   coverage reports, or other generated artifacts.
5. Request review when the change and its verification are complete.

Do not push directly to upstream `main`, rewrite shared branches, or merge your
own PR.

## Pull request descriptions

Include the following information in every PR:

- **Summary:** the problem and the change made.
- **Issue:** the linked issue, or `N/A` for a small documentation fix.
- **AI assistance:** whether AI tools were used, the human review performed,
  generated files or dependencies, and known limitations.
- **Verification:** exact commands and results, plus any checks not run and why.
- **Security and data impact:** credential, privacy, infrastructure, or data
  effects, or `N/A`.
- **Deployment and rollback:** deployment requirements and rollback notes, or
  `N/A`.

Delete guidance comments, but do not omit required sections. Write `N/A` with a
reason when a section does not apply.

## Verification

Run the checks appropriate to the files you changed and report the exact
commands and results in the PR.

### Weather API

```bash
python -m py_compile weather_api/*.py
(cd weather_api && python test_summary.py)
```

Changes to `weather_api/db.py` must also include focused query or regression
tests. Tests involving dates and times must use a fixed clock rather than the
current wall-clock time.

### Flutter application

```bash
cd mobile/weather_watch
flutter pub get
flutter test
```

### Pipeline and dbt changes

Use the project's QA target and never run tests or migrations against
production:

```bash
cd src/strava-report
../../.venv/bin/dbt test --target qa
```

External contributors without Google Cloud credentials should run all available
local checks and identify the integration checks that remain. Maintainers or
protected CI must run the required QA integration checks before merging.

Never claim that a check passed unless you actually ran it. If a check was not
run, say so and explain why.

## AI-assisted contributions

AI-assisted code and documentation are allowed, but the contributor remains
responsible for the complete submission.

When AI tools are used:

- Disclose that assistance in the PR and identify the tool or workflow used.
- Review every changed line and every generated file.
- Understand the change well enough to explain and maintain it.
- Run the relevant checks yourself or have CI run them; do not copy claimed
  results from an AI session without verification.
- List known limitations and unverified behavior.
- Do not place secrets, credentials, private data, or confidential material in
  prompts, logs, code, or PR descriptions.
- Do not use AI-generated changes to bypass review, merge, or deployment
  controls.

AI detection is not a substitute for human review.

## Data, security, and deployment

- Use QA datasets and non-production credentials for development and testing.
- Never run destructive or unbatched mutations against production tables.
- Do not deploy to Cloud Run, update Cloud Run jobs, or modify schedulers from
  a contributor branch. Deployment is performed by maintainers through
  protected workflows.
- Changes to authentication, workflows, infrastructure, dependencies, or data
  migrations require particularly careful review.
- Do not commit API keys, OAuth tokens, service-account keys, `.env` files, or
  personal activity data.

## Third-party material and licensing

- Confirm that you have the right to submit every part of the contribution.
- Do not copy third-party code or assets without recording their source,
  license, and compatibility with this repository.
- Do not change or remove existing copyright or license notices.
- See `LICENSE` for the license applicable to the repository and contributions.
- This document does not grant additional relicensing or commercial-licensing
  rights.

## Review and merge

A maintainer may request changes or additional tests. A PR is ready to merge
only when:

- Its scope and issue linkage are clear.
- AI assistance, if any, is disclosed.
- Required checks pass.
- Any unrun checks are explicitly identified and accepted by a maintainer.
- Required maintainer reviews are complete.
- No secrets, unrelated files, or generated artifacts are included.

## Vulnerability reports

Report suspected vulnerabilities privately to the maintainers. Do not open a
public issue or include exploit details, credentials, or private data in a PR.
