"""A tiny dbt project's artifacts, in the same shape dbt 1.x writes them (manifest v12, run_results v6).

raw_orders(id, user_id, status) -> stg_orders(order_id, customer_id, status) -> orders
raw_customers(id, name)         -> stg_customers(customer_id, name)          -/
"""
import json
from pathlib import Path

import duckdb

ROWS_ORDERS = [(1, 1, "placed"), (2, 2, "shipped"), (3, 3, "completed"), (4, 1, "shipped")]
ROWS_CUSTOMERS = [(1, "Ann"), (2, "Bo"), (3, "Cy")]


def _node(uid, rtype, name, deps=(), raw_code=""):
    return {"unique_id": uid, "resource_type": rtype, "name": name, "raw_code": raw_code,
            "depends_on": {"macros": [], "nodes": list(deps)}}


def _test(name, test, model, column, **kwargs):
    uid = f"test.shop.{name}.abc123"
    return uid, {"unique_id": uid, "resource_type": "test", "name": name, "column_name": column,
                 "attached_node": f"model.shop.{model}", "depends_on": {"nodes": [f"model.shop.{model}"]},
                 "test_metadata": {"name": test, "kwargs": {"column_name": column, "model": "{{ get_where_subquery(ref('x')) }}",
                                                           **kwargs}}}


TESTS = dict([
    _test("unique_orders_order_id", "unique", "orders", "order_id"),
    _test("not_null_orders_customer_id", "not_null", "orders", "customer_id"),
    _test("unique_stg_orders_order_id", "unique", "stg_orders", "order_id"),
    _test("accepted_values_stg_orders_status__placed__shipped__completed", "accepted_values", "stg_orders", "status",
          values=["placed", "shipped", "completed"]),
    _test("relationships_orders_customer_id__customer_id__ref_customers_", "relationships", "orders", "customer_id",
          to="ref('customers')", field="customer_id"),
])


def manifest() -> dict:
    nodes = {
        "seed.shop.raw_orders": {"unique_id": "seed.shop.raw_orders", "resource_type": "seed", "name": "raw_orders"},
        "seed.shop.raw_customers": {"unique_id": "seed.shop.raw_customers", "resource_type": "seed", "name": "raw_customers"},
        "model.shop.stg_orders": _node("model.shop.stg_orders", "model", "stg_orders", ["seed.shop.raw_orders"],
                                       "select id as order_id, user_id as customer_id, status from {{ ref('raw_orders') }}"),
        "model.shop.stg_customers": _node("model.shop.stg_customers", "model", "stg_customers", ["seed.shop.raw_customers"],
                                          "select id as customer_id, name from {{ ref('raw_customers') }}"),
        "model.shop.customers": _node("model.shop.customers", "model", "customers", ["model.shop.stg_customers"]),
        "model.shop.orders": _node("model.shop.orders", "model", "orders", ["model.shop.stg_orders"]),
        **TESTS,
    }
    return {"metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json", "project_name": "shop"},
            "nodes": nodes, "sources": {}, "exposures": {}}


def _warehouse(path: Path, orders, customers):
    con = duckdb.connect(str(path))
    con.execute("create table raw_orders (id integer, user_id integer, status varchar)")
    con.execute("create table raw_customers (id integer, name varchar)")
    con.executemany("insert into raw_orders values (?, ?, ?)", orders)
    con.executemany("insert into raw_customers values (?, ?)", customers)
    con.execute("create view stg_orders as select id as order_id, user_id as customer_id, status from raw_orders")
    con.execute("create view stg_customers as select id as customer_id, name from raw_customers")
    con.execute("create table customers as select * from stg_customers")
    con.execute("create table orders as select * from stg_orders")
    con.close()


def write_run(folder: Path, orders=ROWS_ORDERS, customers=ROWS_CUSTOMERS, failures: dict | None = None,
              errors: dict | None = None, console: str = "", encoding: str = "utf-8"):
    """failures: {test name: failing count}; errors: {model name: error message}."""
    folder.mkdir(parents=True, exist_ok=True)
    _warehouse(folder / "shop.duckdb", orders, customers)
    failures, errors = failures or {}, errors or {}
    results = []
    for uid, n in manifest()["nodes"].items():
        if n["name"] in errors:
            results.append({"unique_id": uid, "status": "error", "failures": None, "message": errors[n["name"]]})
        elif n["name"] in failures:
            results.append({"unique_id": uid, "status": "fail", "failures": failures[n["name"]],
                            "message": f"Got {failures[n['name']]} results, configured to fail if != 0"})
        else:
            results.append({"unique_id": uid, "status": "pass" if n["resource_type"] == "test" else "success",
                            "failures": 0, "message": None})
    (folder / "run_results.json").write_text(json.dumps({"metadata": {"generated_at": "2026-12-24T11:00:00Z",
                                                                      "invocation_started_at": "2026-12-24T10:59:50Z"},
                                                         "results": results}))
    (folder / "manifest.json").write_text(json.dumps(manifest()))
    if console:
        # "utf-16" writes a byte-order mark first, exactly like PowerShell 5's Tee-Object
        (folder / "console.log").write_bytes(console.encode(encoding))
    return folder
