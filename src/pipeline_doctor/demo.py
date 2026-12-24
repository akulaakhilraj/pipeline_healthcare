
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

import duckdb

CHECKS_YML = """\
# Data quality checks, one block per table.
raw_orders:
  not_null: [order_id, customer_id]
  unique: [order_id]
  freshness: {column: _loaded_at, max_age_hours: 30}
raw_customers:
  not_null: [customer_id]
  unique: [customer_id]
  freshness: {column: _loaded_at, max_age_hours: 30}
raw_payments:
  expected_columns: [payment_id, order_id, amount, method, _loaded_at]
  not_null: [payment_id]
stg_orders:
  not_null: [customer_id]
fct_orders:
  unique: [order_id]
"""

START = datetime(2026, 12, 15, 2, 0)
DAYS = 9  # 15th to 23rd


def _manifest() -> dict:
    def node(kind, name, deps=(), task=None):
        key = f"{kind}.{name}"
        return key, {"name": name, "resource_type": kind, "depends_on": list(deps), "task_id": task}

    nodes = dict([
        node("source", "raw_customers", task="extract_customers"),
        node("source", "raw_orders", task="extract_orders"),
        node("source", "raw_payments", task="extract_payments"),
        node("model", "stg_customers", ["source.raw_customers"], "dbt_run"),
        node("model", "stg_orders", ["source.raw_orders"], "dbt_run"),
        node("model", "stg_payments", ["source.raw_payments"], "dbt_run"),
        node("model", "fct_orders", ["model.stg_orders", "model.stg_customers", "model.stg_payments"], "dbt_run"),
        node("exposure", "revenue_dashboard", ["model.fct_orders"]),
        node("exposure", "churn_model", ["model.fct_orders", "model.stg_customers"]),
    ])
    return {"metadata": {"project": "shop_analytics"}, "nodes": nodes}


def _task(task_id, state, log, model=None):
    return {"task_id": task_id, "state": state, "try_number": 1, "model": model, "log": log}


OK = "INFO - Task finished successfully"


def _runs() -> list[dict]:
    def run(day, tasks):
        started = START.replace(day=day)
        return {"run_id": f"daily_orders__2026-12-{day}", "dag_id": "daily_orders",
                "started_at": started.isoformat(), "tasks": tasks}

    return [
        run(19, [_task(t, "success", OK) for t in
                 ("extract_customers", "extract_orders", "extract_payments", "dbt_run", "dbt_test")]),
        run(20, [
            _task("extract_customers", "success", OK),
            _task("extract_orders", "success", OK),
            _task("extract_payments", "success", "INFO - Loaded 1104 rows into raw_payments\n" + OK),
            _task("dbt_run", "failed", (
                "INFO - 1 of 4 START sql view model analytics.stg_payments\n"
                "ERROR - Database Error in model stg_payments (models/staging/stg_payments.sql)\n"
                "  Binder Error: Referenced column \"amount\" not found in FROM clause!\n"
                "  Candidate bindings: \"amount_cents\"\n"
                "ERROR - 1 of 4 ERROR creating sql view model analytics.stg_payments"), model="stg_payments"),
            _task("dbt_test", "upstream_failed", ""),
        ]),
        run(21, [
            _task("extract_customers", "failed", (
                "INFO - GET https://api.crm.example.com/v2/customers?page=38\n"
                "WARNING - 429 Too Many Requests, sleeping 60s (attempt 3/3)\n"
                "ERROR - requests.exceptions.HTTPError: 429 Client Error: Too Many Requests\n"
                "ERROR - Retries exhausted for extract_customers")),
            _task("extract_orders", "success", OK),
            _task("extract_payments", "success", OK),
            _task("dbt_run", "upstream_failed", ""),
            _task("dbt_test", "upstream_failed", ""),
        ]),
        run(22, [
            _task("extract_customers", "success", OK),
            _task("extract_orders", "success", OK),
            _task("extract_payments", "success", OK),
            _task("dbt_run", "success", OK),
            _task("dbt_test", "failed", (
                "INFO - 7 of 9 START test not_null_stg_orders_customer_id\n"
                "ERROR - 7 of 9 FAIL 312 not_null_stg_orders_customer_id\n"
                "INFO - Finished running 9 tests: 8 passed, 1 failed"), model="stg_orders"),
        ]),
        run(23, [
            _task("extract_customers", "success", OK),
            _task("extract_orders", "success", (
                "INFO - Appending batch 2026-12-23 to raw_orders (1250 rows)\n"
                "WARNING - Connection reset by peer while committing, retry 2 of 3\n"
                "INFO - Appending batch 2026-12-23 to raw_orders (1250 rows)\n" + OK)),
            _task("extract_payments", "success", OK),
            _task("dbt_run", "success", OK),
            _task("dbt_test", "failed", (
                "INFO - 9 of 9 START test unique_fct_orders_order_id\n"
                "ERROR - 9 of 9 FAIL 1250 unique_fct_orders_order_id"), model="fct_orders"),
        ]),
    ]


def _load_tables(con: duckdb.DuckDBPyConnection, rng: random.Random) -> None:
    con.execute("create table raw_customers (customer_id integer, email varchar, created_at timestamp, _loaded_at timestamp)")
    con.execute("create table raw_orders (order_id integer, customer_id integer, status varchar, ordered_at timestamp, _loaded_at timestamp)")
    # amount was renamed to amount_cents by the source team on the 20th -> stg_payments breaks
    con.execute("create table raw_payments (payment_id integer, order_id integer, amount_cents integer, method varchar, _loaded_at timestamp)")

    customers, orders, payments = [], [], []
    for cid in range(1, 4001):
        created = START - timedelta(days=rng.randint(1, 400))
        # no load on the 21st: the CRM extract failed that night
        loaded = START.replace(day=(15, 16, 17, 18, 19, 20, 22, 23)[cid % 8], hour=2, minute=10)
        customers.append((cid, f"user{cid}@example.com", created, loaded))

    order_id, payment_id = 100000, 500000
    for d in range(DAYS):
        day = START + timedelta(days=d)
        loaded = day.replace(hour=2, minute=5)
        batch = []
        for _ in range(1250):
            order_id += 1
            cust = rng.randint(1, 4000)
            if day.day == 22 and len([b for b in batch if b[1] is None]) < 312:
                cust = None  # upstream app release stopped sending customer_id
            status = rng.choice(["placed", "shipped", "delivered", "returned"])
            batch.append((order_id, cust, status, day - timedelta(hours=rng.randint(1, 20)), loaded))
            payment_id += 1
            payments.append((payment_id, order_id, rng.randint(500, 25000), rng.choice(["card", "paypal", "gift_card"]), loaded))
        orders.extend(batch)
        if day.day == 23:
            # the retry in extract_orders appended the same batch a second time
            orders.extend((o[0], o[1], o[2], o[3], loaded + timedelta(minutes=4)) for o in batch)

    con.executemany("insert into raw_customers values (?, ?, ?, ?)", customers)
    con.executemany("insert into raw_orders values (?, ?, ?, ?, ?)", orders)
    con.executemany("insert into raw_payments values (?, ?, ?, ?, ?)", payments)

    con.execute("create view stg_customers as select customer_id, lower(email) as email, created_at from raw_customers")
    con.execute("create view stg_orders as select order_id, customer_id, status, ordered_at, _loaded_at from raw_orders")
    con.execute("""
        create view fct_orders as
        select o.order_id, o.customer_id, o.status, o.ordered_at, p.order_total
        from stg_orders o
        left join (
            select order_id, sum(amount_cents) / 100.0 as order_total from raw_payments group by 1
        ) p using (order_id)
    """)


def build_demo(target: Path, seed: int = 7) -> Path:
    target = Path(target)
    (target / "runs").mkdir(parents=True, exist_ok=True)
    db = target / "warehouse.duckdb"
    db.unlink(missing_ok=True)
    with duckdb.connect(str(db)) as con:
        _load_tables(con, random.Random(seed))
    (target / "manifest.json").write_text(json.dumps(_manifest(), indent=2))
    (target / "checks.yml").write_text(CHECKS_YML)
    for r in _runs():
        (target / "runs" / f"{r['run_id']}.json").write_text(json.dumps(r, indent=2))
    # "now" for freshness checks, so the demo gives the same answers whatever day you run it
    (target / "project.yml").write_text("name: shop_analytics\nas_of: '2026-12-23T06:00:00'\n")
    return target
