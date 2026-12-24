pipeline-doctor
A tool that figures out why a data pipeline run failed and writes up the incident: root cause, the evidence behind it, what's affected downstream, and how to fix it.
The first hour of most pipeline incidents looks the same. Read the failed task's log, run a few counts, walk upstream to find where the bad data came in, check which dashboards depend on it, then write it up for the team. I wanted to see how much of that could be automated, and where an LLM actually helps versus where plain rules are enough.
It runs three ways:
`pipeline-doctor diagnose <run>`: rule-based diagnosis. No API key, no LLM.
`pipeline-doctor serve`: an MCP server with 8 read-only tools, so Claude Desktop, Claude Code or any MCP client can investigate a run itself.
`pipeline-doctor investigate <run>`: a Claude agent that uses those same MCP tools in a loop. It starts from the rule-based answer and checks it with its own queries.
It reads real dbt artifacts (`run_results.json`, `manifest.json`) and works against DuckDB warehouses today.
Example
A real dbt run where 6 tests failed at once (jaffle_shop, two orders added for a customer that doesn't exist):
```
$ pipeline-doctor --project projects/05_orphans diagnose 05_orphans

## relationships test failed on orders.customer_id (2 rows) (+5 related test failures)
Type: relationships_failure | Confidence: high

Root cause: `raw_orders.user_id` has 2 rows that reference 9999, which doesn't exist in
`raw_customers`. Records arrived for a parent that was never loaded (or the parent's load
is behind), so every model that joins them is affected.

Evidence
- orders.customer_id values with no match in customers.customer_id: 9999 (2 rows)
- raw_orders.user_id: 2 rows reference 9999
- raw_customers.id has no rows for 9999
- the same 2 row(s) (100, 101) also fail: not_null_orders_credit_card_amount, not_null_orders_bank_transfer_amount, ...
```
dbt reports six failures. There's one cause, and the null `amount` columns are just a side effect: those orders have no payments.
How it works
Read the failed task. For dbt runs, the test's model, column and arguments come straight from the manifest. For other logs, a few regex patterns cover missing columns (DuckDB, Postgres, Snowflake, BigQuery), rate limits and timeouts.
Walk upstream through the lineage to the first table where the problem shows up. Column renames in model SQL (`user_id as customer_id`) are followed, so the answer points at the raw column, not the staging model where the test happened to run.
Collect evidence by running read-only queries against the warehouse: null counts, duplicate keys, values outside the accepted list, orphan keys, missing columns compared with a healthy run.
Group failures. If several tests fail on exactly the same rows (by primary key), they're reported as one incident.
Write the report: root cause, evidence, affected models and dashboards, numbered fixes.
```
runs.py      read errors out of task logs
lineage.py   upstream / downstream walks over the manifest
checks.py    not_null, unique, freshness, expected_columns
doctor.py    the diagnosis logic (the interesting part)
import_dbt.py  dbt artifacts -> project folders
mcp_server.py  8 read-only MCP tools over the same functions
agent.py     Claude tool-use loop, talking to the MCP server through a real MCP client
```
Testing it on real dbt data
I started with a demo warehouse and four synthetic incidents. The rules got all four right, which doesn't say much, since I wrote both.
So I ran dbt-labs/jaffle_shop_duckdb locally, broke it five different ways (renamed column, duplicate rows, null keys, a typo in a status value, orders for a missing customer), and saved the real dbt artifacts from each run.
The first result on real data was 0 out of 5. The gaps were:
DuckDB's actual error for a missing column is different from what I'd assumed.
The upstream walk stopped at `stg_orders`, because `user_id` becomes `customer_id` there.
There was no handling for `accepted_values` or `relationships` tests at all.
The duplicate logic relied on load timestamps, which seed data doesn't have.
Six failing tests from one cause came out as six separate incidents.
After fixing those, I created five new incidents on different tables, wrote down the expected answers first, and ran them once without changing any code:
Incident set	Result
Demo, 4 synthetic incidents	4/4
Real dbt, first 5, before the fixes	0/5
Real dbt, first 5, after the fixes	5/5 (tuned on these, so not a fair score)
Real dbt, 5 held-out incidents	5/5
The held-out set included one case I was watching for: a new payment method `paypal`. It's a legitimate new value, not a typo, and the report doesn't call it one. A status of `shippped` does get called a typo of `shipped`.
Ten incidents on one small project is still a small sample. `bash scripts/jaffle_shop_incidents.sh` recreates all ten with dbt and prints the scores, and CI runs it on every push. docs/real-data.md has the exact steps, including Windows PowerShell, plus a few things that tripped me up. The main one: without `--full-refresh`, dbt reloads a seed into the existing table and silently ignores a renamed column.
Safety
The agent and MCP clients can look but can't change anything:
The DuckDB connection is opened read-only.
Queries go through a guard that allows a single SELECT / WITH / DESCRIBE / SHOW / SUMMARIZE statement, strips comments before checking, and caps results at 200 rows.
All MCP tools are marked `read_only_hint`.
A blocked query comes back to the model as a tool error it can read and recover from, not a crash. There's a test where the agent tries a `DELETE`, gets refused, and carries on.
Fixes are suggestions in the report. Nothing executes them.
Setup
```bash
pip install -e ".[dev]"

pipeline-doctor demo
pipeline-doctor runs
pipeline-doctor diagnose daily_orders__2026-12-22


pipeline-doctor import-dbt saved_runs/ --out projects/
pipeline-doctor --project projects/<run> diagnose <run>
```
The importer uses the run where everything passed as a baseline. Its raw table columns become `expected_columns` checks, which is how a renamed source column gets caught.
With an API key:
```bash
export ANTHROPIC_API_KEY=...
pipeline-doctor investigate daily_orders__2026-12-23 --show-steps
```
For Claude Desktop or Claude Code, add this to the MCP config:
```json
{
  "mcpServers": {
    "pipeline-doctor": {
      "command": "pipeline-doctor",
      "args": ["--project", "/absolute/path/to/project", "serve"]
    }
  }
}
```
There's also a Dockerfile: `docker build -t pipeline-doctor .`, then `docker run --rm -i pipeline-doctor` for the MCP server.
Tests
```bash
pytest -q        # 53 tests, no API key needed
ruff check src tests
```
The agent tests use a scripted fake Claude, so they check the loop itself: tool calls, error handling and the step limit. No API calls.
The MCP tests go through a real in-memory MCP client, not direct function calls. That's how I found that errors weren't reaching the model the right way.
The importer tests use small artifacts in dbt's real file format, including a UTF-16 console log, which is what PowerShell 5 writes.
Known gaps
DuckDB only for now. Snowflake, BigQuery and Postgres would sit behind the same read-only interface.
Run logs come from saved files, not live from Airflow or dbt Cloud.
I haven't published a score for the Claude agent yet. `eval --agent` runs it, but it's kept out of CI so the tests don't depend on a paid API.
Rename tracking only understands simple `column as alias` in model SQL, not expressions or macros.
Roadmap
Read Airflow runs from its REST API
Snowflake / BigQuery / Postgres support
More failure types: row-count drops, late-arriving data, out-of-memory
Post the report to Slack when a run fails
More real incidents from other projects
License
MIT