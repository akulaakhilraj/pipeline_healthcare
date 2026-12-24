# Contributing



## Setup

```bash
git clone https://github.com/akulaakhilraj/pipeline-doctor
cd pipeline-doctor
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pipeline-doctor demo        # builds ./demo with four broken runs
pytest -q && ruff check src tests
```

## Good first contributions

- **A new failure pattern.** Add a regex to `PATTERNS` in `runs.py`, a handler in `doctor.py`,
  a broken run in `demo.py`, and an expected answer in `eval/incidents.yml`.
- **A new check type** in `checks.py` (for example `accepted_values` or `row_count_change`).
- **A real incident.** Break a dbt project in a new way, save the artifacts (see `docs/real-data.md`),
  write the expected answer *before* running the diagnosis, and report the score, even if it's wrong.
- **A new log source.** dbt artifacts work (`import-dbt`). A reader for the Airflow REST API is next.

## Rules of thumb

- Tools stay read-only. Anything that writes to a warehouse belongs in the "Fix" text, not in code.
- Every diagnosis needs evidence the user can check: a log line, a check result or a query.
- Add a test with every change. Keep the demo eval at 4/4 and the real dbt evals passing (`scripts/jaffle_shop_incidents.sh`).
- Never tune the code on the held-out incidents. If a change is made because of one, move it out of the held-out set.
