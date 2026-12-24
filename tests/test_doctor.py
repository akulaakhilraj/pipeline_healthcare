from pipeline_doctor.doctor import Doctor
from pipeline_doctor.report import to_markdown


def first(doctor, run_id):
    diags = doctor.diagnose(run_id)
    assert len(diags) == 1
    return diags[0]


def test_healthy_run_has_nothing_to_diagnose(doctor):
    assert doctor.diagnose("daily_orders__2026-12-19") == []
    assert to_markdown([]) == "No failed tasks in this run."


def test_schema_change(doctor):
    d = first(doctor, "daily_orders__2026-12-20")
    assert d.category == "schema_change" and d.confidence == "high"
    assert "raw_payments" in d.root_cause and "amount_cents" in d.root_cause
    assert "amount_cents / 100.0" in d.fix[0]
    assert "revenue_dashboard" in d.affected_exposures


def test_rate_limited_extract_is_a_one_day_gap(doctor):
    d = first(doctor, "daily_orders__2026-12-21")
    assert d.category == "source_unavailable" and d.confidence == "high"
    assert "429" in d.root_cause and "one-day gap" in d.root_cause
    assert any("no rows loaded on 2026-12-21" in e for e in d.evidence)


def test_nulls_traced_back_to_the_source_load(doctor):
    d = first(doctor, "daily_orders__2026-12-22")
    assert d.category == "not_null_failure" and d.confidence == "high"
    assert "raw_orders.customer_id" in d.root_cause and "2026-12-22" in d.root_cause
    assert any("matches dbt (312" in e for e in d.evidence)


def test_duplicates_traced_to_the_retry(doctor):
    d = first(doctor, "daily_orders__2026-12-23")
    assert d.category == "unique_failure" and d.confidence == "high"
    assert "retried" in d.root_cause and "raw_orders" in d.root_cause
    assert "02:09:00" in d.fix[0]


def test_unknown_error_is_low_confidence(demo_dir, tmp_path):
    import json
    import shutil
    proj = tmp_path / "p"
    shutil.copytree(demo_dir, proj)
    run = {"run_id": "odd", "dag_id": "x", "started_at": "2026-12-23T02:00:00",
           "tasks": [{"task_id": "dbt_run", "state": "failed", "model": None, "log": "ERROR - weird thing happened"}]}
    (proj / "runs" / "odd.json").write_text(json.dumps(run))
    d = first(Doctor.open(proj), "odd")
    assert d.confidence == "low" and d.evidence == ["log: ERROR - weird thing happened"]


def test_report_has_all_sections(doctor):
    md = to_markdown(doctor.diagnose("daily_orders__2026-12-23"))
    for part in ("**Root cause:**", "**Evidence**", "**Impact**", "**Fix**"):
        assert part in md
