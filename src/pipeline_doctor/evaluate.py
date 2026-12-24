
from pathlib import Path

import yaml

from .doctor import Doctor


def score_text(text: str, expected: dict) -> dict:
    missing = [m for m in expected["must_mention"] if str(m).lower() not in text.lower()]
    return {"mentions_ok": not missing, "missing": missing}


def _score_rules(doctor: Doctor, expected: dict) -> list[dict]:
    rows = []
    for run_id, exp in expected.items():
        diags = doctor.diagnose(run_id)
        d = diags[0] if diags else None
        text = f"{d.root_cause} {' '.join(d.evidence)}" if d else ""
        rows.append({"run_id": run_id, "category": d.category if d else None,
                     "category_ok": bool(d) and d.category == exp["category"],
                     "confidence": d.confidence if d else None, **score_text(text, exp)})
    return rows


def _summary(rows: list[dict]) -> dict:
    return {"incidents": len(rows), "correct": sum(r["category_ok"] and r["mentions_ok"] for r in rows), "results": rows}


def eval_rules(doctor: Doctor, incidents_path: Path) -> dict:
    return _summary(_score_rules(doctor, yaml.safe_load(Path(incidents_path).read_text())))


def eval_rules_many(projects_root: Path, incidents_path: Path) -> dict:
    """Same scoring for imported dbt incidents, where every incident is its own project folder."""
    expected = yaml.safe_load(Path(incidents_path).read_text())
    rows = []
    for run_id, exp in expected.items():
        rows += _score_rules(Doctor.open(Path(projects_root) / run_id), {run_id: exp})
    return _summary(rows)


def eval_agent(investigator, incidents_path: Path) -> dict:
    expected = yaml.safe_load(Path(incidents_path).read_text())
    rows = []
    for run_id, exp in expected.items():
        result = investigator.investigate(run_id)
        rows.append({"run_id": run_id, "tool_calls": len(result.steps), **score_text(result.report, exp)})
    return {"incidents": len(rows), "correct": sum(r["mentions_ok"] for r in rows), "results": rows}
