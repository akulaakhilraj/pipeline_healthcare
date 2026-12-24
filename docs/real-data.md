# Running pipeline-doctor on real dbt data

This walks through the exact steps used to test pipeline-doctor on real dbt runs, using
[dbt-labs/jaffle_shop_duckdb](https://github.com/dbt-labs/jaffle_shop_duckdb). It's a real dbt
project that runs on your laptop, with no cloud account needed.

On Linux or macOS, `bash scripts/jaffle_shop_incidents.sh` does everything below in one go.
The manual steps are written for **Windows PowerShell**, because that's where they were first run.

## 1. Set up

Run one line at a time. PowerShell 5 doesn't accept `&&`.

```powershell
mkdir $HOME\pd-real
cd $HOME\pd-real
python -m venv .venv
.venv\Scripts\Activate.ps1          # if blocked: Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
pip install dbt-duckdb
git clone https://github.com/dbt-labs/jaffle_shop_duckdb.git
cd jaffle_shop_duckdb
dbt build --profiles-dir .          # should end with PASS=28
```

## 2. Save a healthy run

Every run needs four files: the console log, `run_results.json`, `manifest.json` and the warehouse.
Save the warehouse too, because dbt rebuilds it on every run.

```powershell
mkdir ..\incidents\00_healthy
dbt build --profiles-dir . --full-refresh | Tee-Object ..\incidents\00_healthy\console.log
Copy-Item target\run_results.json, target\manifest.json, jaffle_shop.duckdb ..\incidents\00_healthy
```

## 3. Break it, one incident at a time

For each incident: make the change, then run the same three commands with the incident's folder name,
then `git checkout -- seeds` to undo the change.

| Folder | Change (PowerShell) | What dbt reports |
|---|---|---|
| `01_schema_change` | `$c = Get-Content seeds\raw_payments.csv; $c[0] = $c[0] -replace 'amount', 'amount_cents'; $c \| Set-Content seeds\raw_payments.csv` | ERROR in `stg_payments` |
| `02_duplicates` | `$rows = Get-Content seeds\raw_orders.csv \| Select-Object -Skip 1 -First 20; Add-Content seeds\raw_orders.csv $rows` | FAIL 20 `unique_stg_orders_order_id` |
| `03_null_keys` | `$c = Get-Content seeds\raw_orders.csv; for ($i = 1; $i -le 10; $i++) { $p = $c[$i].Split(','); $p[1] = ''; $c[$i] = $p -join ',' }; $c \| Set-Content seeds\raw_orders.csv` | FAIL 10 `not_null_orders_customer_id` |
| `04_bad_values` | `(Get-Content seeds\raw_orders.csv) -replace ',shipped$', ',shippped' \| Set-Content seeds\raw_orders.csv` | FAIL `accepted_values_stg_orders_status...` |
| `05_orphans` | `Add-Content seeds\raw_orders.csv "100,9999,2018-04-10,placed"` and the same for order `101` | 6 tests fail |

### Gotchas found along the way

- **Always use `--full-refresh`.** Without it, dbt empties the existing seed table and reloads it by
  column position, so a renamed column is silently ignored and the build passes. The same thing
  happens to real pipelines, which is one reason schema changes slip through unnoticed.
- **Don't read and write a file in the same pipeline** (`Get-Content f | ... | Add-Content f`).
  Windows locks the file. Read into a variable first.
- **Edits made in Notepad may not save.** Check with `Get-Content seeds\raw_payments.csv -TotalCount 1`
  before running dbt.

## 4. Import and diagnose

```powershell
pip install -e C:\path\to\pipeline-doctor
pipeline-doctor import-dbt ..\incidents --out ..\projects
pipeline-doctor --project ..\projects\05_orphans diagnose 05_orphans
pipeline-doctor eval --projects-root ..\projects --incidents C:\path\to\pipeline-doctor\eval\jaffle_shop_incidents.yml
```

`import-dbt` uses the run where everything passed as the **baseline**. Each raw table's columns in that
run become `expected_columns` checks, and dbt's own `not_null`/`unique` tests become checks too.
Console logs saved by PowerShell 5 are UTF-16, and the importer reads either encoding.

## What the real data changed

| | Demo incidents | Real dbt: first 5 | Real dbt: held-out 5 |
|---|---|---|---|
| Before dbt support | 4/4 | **0/5** | not run |
| After | 4/4 | 5/5 | **5/5** |

The first five exposed five gaps:
1. DuckDB's real "missing column" error wasn't recognized.
2. The search stopped at the staging model, because `user_id` is renamed to `customer_id` there.
3. There was no handling for `accepted_values` or `relationships` tests.
4. Duplicates couldn't be explained without load timestamps.
5. Six failing tests from one cause were reported as six incidents.

The fixes were written to be general:
- missing-column patterns for DuckDB, Postgres, Snowflake and BigQuery
- following `x as y` renames from model SQL
- typo detection that doesn't call a genuinely new value a typo
- an exact-copy check for duplicates
- grouping failures by the primary keys of the failing rows

The held-out five were created **after** that code was written, with expected answers written first,
and were never tuned on. They cover different tables, a new value that isn't a typo, and a deleted parent row.

Ten incidents on one small project is still a small sample. The way to keep this honest is to add more,
from different projects, and report the score you get.
