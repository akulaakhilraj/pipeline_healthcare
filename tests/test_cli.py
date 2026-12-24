from pipeline_doctor.cli import main


def test_demo_then_diagnose_to_file(tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    proj = tmp_path / "demo"
    assert main(["demo", str(proj)]) == 0
    out = tmp_path / "report.md"
    assert main(["--project", str(proj), "diagnose", "daily_orders__2026-12-20", "--out", str(out)]) == 0
    assert "amount_cents" in out.read_text()
    assert main(["--project", str(proj), "investigate", "daily_orders__2026-12-21"]) == 0
    assert "rule-based diagnosis instead" in capsys.readouterr().out


def test_bad_input_is_a_clean_error(demo_dir, capsys):
    assert main(["--project", str(demo_dir), "query", "drop table raw_orders"]) == 2
    assert main(["--project", str(demo_dir), "diagnose", "nope"]) == 2
    out = capsys.readouterr().out
    assert "error: only SELECT" in out and "error: no run called 'nope'" in out


def test_check_exit_code_signals_failures(demo_dir):
    assert main(["--project", str(demo_dir), "check", "raw_payments"]) == 1
