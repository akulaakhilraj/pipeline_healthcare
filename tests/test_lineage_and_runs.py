import pytest

from pipeline_doctor.runs import read_error, split_test_target


def test_downstream_reaches_dashboards(doctor):
    assert doctor.lineage.downstream("raw_payments") == ["stg_payments", "fct_orders", "revenue_dashboard", "churn_model"]


def test_sources_of_a_mart(doctor):
    assert sorted(doctor.lineage.sources_of("fct_orders")) == ["raw_customers", "raw_orders", "raw_payments"]


def test_unknown_node(doctor):
    with pytest.raises(KeyError):
        doctor.lineage.upstream("not_a_model")


def test_reads_schema_error_with_hint():
    err = read_error('Binder Error: Referenced column "amount" not found in FROM clause!\nCandidate bindings: "amount_cents"')
    assert err.kind == "schema_change" and err.details == {"column": "amount", "candidate": "amount_cents"}


def test_reads_dbt_test_failure():
    err = read_error("ERROR - 7 of 9 FAIL 312 not_null_stg_orders_customer_id")
    assert err.kind == "test_failure" and err.details["count"] == "312" and err.details["test"] == "not_null"


def test_reads_rate_limit():
    assert read_error("ERROR - HTTPError: 429 Client Error: Too Many Requests").kind == "source_unavailable"


def test_unknown_error_keeps_last_error_line():
    err = read_error("INFO - start\nERROR - something odd\nERROR - task failed")
    assert err.kind == "unknown" and err.message == "ERROR - task failed"


def test_split_test_target_prefers_longest_model_name():
    assert split_test_target("stg_orders_customer_id", ["stg_orders", "stg"]) == ("stg_orders", "customer_id")
    assert split_test_target("fct_orders_order_id", ["fct_orders", "fct_orders_order"]) == ("fct_orders_order", "id")
