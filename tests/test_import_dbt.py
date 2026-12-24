import json

import duckdb
import pytest
from dbt_fixture import ROWS_CUSTOMERS, ROWS_ORDERS, manifest, write_run

from pipeline_doctor.doctor import Doctor
from pipeline_doctor.import_dbt import column_renames, convert_manifest, import_dbt, read_text_any
from pipeline_doctor.runs import read_error


def diagnose(tmp_path, name, **run):
    write_run(tmp_path / "runs" / "00_healthy")
    write_run(tmp_path / "runs" / name, **run)
    import_dbt(tmp_path / "runs", tmp_path / "projects")
    return Doctor.open(tmp_path / "projects" / name).diagnose(name)


def test_column_renames_from_model_sql():
    sql = "select id as order_id, user_id as customer_id, amount / 100 as amount, status from x"
    assert column_renames(sql) == {"order_id": "id", "customer_id": "user_id"}


def test_manifest_seeds_become_sources_and_tests_keep_their_arguments():
    m = convert_manifest(manifest())
    assert m["nodes"]["seed.shop.raw_orders"]["resource_type"] == "source"
    assert m["nodes"]["model.shop.stg_orders"]["depends_on"] == ["seed.shop.raw_orders"]
    rel = next(t for t in m["tests"].values() if t["test"] == "relationships")
    assert rel["model"] == "orders" and rel["kwargs"]["to"] == "customers" and rel["kwargs"]["field"] == "customer_id"


def test_powershell_utf16_log_is_readable(tmp_path):
    (tmp_path / "console.log").write_bytes("\x1b[0m10:00  FAIL 2 unique_orders_order_id\r\n".encode("utf-16"))
    assert read_text_any(tmp_path / "console.log") == "10:00  FAIL 2 unique_orders_order_id\n"


@pytest.mark.parametrize("log", [
    'Binder Error: Column "amount" referenced that exists in the SELECT clause - but this column cannot be referenced',
    "SQL compilation error: error line 3 at position 4 invalid identifier 'AMOUNT'",
    "Unrecognized name: amount at [3:5]",
    'column "amount" does not exist',
])
def test_missing_column_errors_from_each_warehouse(log):
    err = read_error(log)
    assert err.kind == "schema_change" and err.details["column"] == "amount"


def test_import_writes_one_project_per_incident_and_learns_checks_from_baseline(tmp_path):
    write_run(tmp_path / "runs" / "00_healthy")
    write_run(tmp_path / "runs" / "01_bad", failures={"unique_stg_orders_order_id": 1})
    done = import_dbt(tmp_path / "runs", tmp_path / "projects")
    assert [d["run_id"] for d in done] == ["01_bad"]  # the healthy run is the baseline, not an incident
    proj = tmp_path / "projects" / "01_bad"
    assert (proj / "shop.duckdb").exists() and "warehouse: shop.duckdb" in (proj / "project.yml").read_text()
    assert "expected_columns:\n  - id\n  - user_id\n  - status" in (proj / "checks.yml").read_text()
    run = json.loads((proj / "runs" / "01_bad.json").read_text())
    task = next(t for t in run["tasks"] if t["task_id"] == "unique_stg_orders_order_id")
    assert task["state"] == "failed" and task["test"]["column"] == "order_id" and task["log"].startswith("FAIL 1")


def test_schema_change_found_in_the_raw_table(tmp_path):
    write_run(tmp_path / "runs" / "00_healthy")
    folder = write_run(tmp_path / "runs" / "01_rename",
                       errors={"stg_orders": 'Binder Error: Referenced column "status" not found in FROM clause!'})
    with duckdb.connect(str(folder / "shop.duckdb")) as con:  # the source renamed status -> order_status
        con.execute("drop view stg_orders")
        con.execute("alter table raw_orders rename column status to order_status")
    import_dbt(tmp_path / "runs", tmp_path / "projects")
    d = Doctor.open(tmp_path / "projects" / "01_rename").diagnose("01_rename")[0]
    assert d.category == "schema_change" and d.confidence == "high"
    assert "raw_orders" in d.root_cause and "order_status" in d.root_cause


def test_nulls_are_traced_through_a_renamed_column(tmp_path):
    orders = [(1, None, "placed"), (2, None, "shipped"), (3, 3, "completed")]
    d = diagnose(tmp_path, "02_nulls", orders=orders, failures={"not_null_orders_customer_id": 2})[0]
    assert d.category == "not_null_failure"
    assert "raw_orders.user_id" in d.root_cause and any("raw_orders: 2 null" in e for e in d.evidence)


def test_exact_copy_duplicates_explained_without_load_timestamps(tmp_path):
    orders = ROWS_ORDERS + ROWS_ORDERS[:2]
    d = diagnose(tmp_path, "03_dupes", orders=orders, failures={"unique_stg_orders_order_id": 2})[0]
    assert d.confidence == "high" and "raw_orders" in d.root_cause and "exact copy" in d.root_cause


def test_typo_is_called_a_typo(tmp_path):
    orders = [(1, 1, "shippped"), (2, 2, "placed")]
    d = diagnose(tmp_path, "04_typo", orders=orders,
                 failures={"accepted_values_stg_orders_status__placed__shipped__completed": 1})[0]
    assert "raw_orders.status" in d.root_cause and "typo of 'shipped'" in d.root_cause


def test_new_value_is_not_called_a_typo(tmp_path):
    orders = [(1, 1, "refunded"), (2, 2, "placed")]
    d = diagnose(tmp_path, "05_new", orders=orders,
                 failures={"accepted_values_stg_orders_status__placed__shipped__completed": 1})[0]
    assert "'refunded'" in d.root_cause and "typo" not in d.root_cause


def test_tests_failing_on_the_same_rows_become_one_incident(tmp_path):
    # an order for customer 9 who doesn't exist -> relationships fails; customer_id is also null-free,
    # so add a second symptom on the same row: a status outside the accepted list
    orders = ROWS_ORDERS + [(5, 9, "lost")]
    diags = diagnose(tmp_path, "06_orphan", orders=orders, customers=ROWS_CUSTOMERS, failures={
        "relationships_orders_customer_id__customer_id__ref_customers_": 1,
        "accepted_values_stg_orders_status__placed__shipped__completed": 1})
    assert len(diags) == 1
    d = diags[0]
    assert d.category == "relationships_failure" and "+1 related test failure" in d.summary
    assert "raw_orders.user_id" in d.root_cause and "9" in d.root_cause and "raw_customers" in d.root_cause
