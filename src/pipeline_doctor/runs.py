
import json
import re
from dataclasses import dataclass
from pathlib import Path


@dataclass
class LogError:
    kind: str           # schema_change, source_unavailable, test_failure, resource, unknown
    message: str        # the line that explains it
    details: dict


PATTERNS = [
    # Postgres / DuckDB: column "x" does not exist, Referenced column "x" not found
    ("schema_change", re.compile(r'(?:Referenced column|column) "?(?P<column>\w+)"? (?:not found|does not exist)', re.I)),
    # DuckDB when the missing column is also an output alias (`amount / 100 as amount`)
    ("schema_change", re.compile(r'Column "(?P<column>\w+)" referenced that exists in the SELECT clause', re.I)),
    # Snowflake: invalid identifier 'AMOUNT'   BigQuery: Unrecognized name: amount
    ("schema_change", re.compile(r"invalid identifier '(?:\w+\.)?(?P<column>\w+)'|Unrecognized name: (?P<column2>\w+)", re.I)),
    ("test_failure", re.compile(r"FAIL (?P<count>\d+) (?P<test>not_null|unique|accepted_values|relationships)_(?P<target>\w+)")),
    ("source_unavailable", re.compile(r"\b(429|5\d\d)\b.*(Too Many Requests|Server Error|Unavailable)|Retries exhausted|timed out", re.I)),
    ("resource", re.compile(r"MemoryError|Out of Memory|Killed|No space left", re.I)),
]


def read_error(log: str) -> LogError:
    for kind, pattern in PATTERNS:
        for line in log.splitlines():
            m = pattern.search(line)
            if m:
                details = {k: v for k, v in m.groupdict().items() if v}
                if "column2" in details:
                    details["column"] = details.pop("column2")
                if "column" in details and details["column"].isupper():
                    details["column"] = details["column"].lower()  # Snowflake upper-cases identifiers
                if kind == "schema_change":
                    hint = re.search(r'Candidate bindings: "?(\w+)"?', log)
                    if hint:
                        details["candidate"] = hint.group(1)
                return LogError(kind, line.strip(), details)
    errors = [ln.strip() for ln in log.splitlines() if "ERROR" in ln]
    return LogError("unknown", errors[-1] if errors else "", {})


def split_test_target(target: str, known_models: list[str]) -> tuple[str, str]:
    """dbt test names glue model and column together (stg_orders_customer_id). Split on the longest model name."""
    for model in sorted(known_models, key=len, reverse=True):
        if target.startswith(model + "_"):
            return model, target[len(model) + 1:]
    model, _, column = target.rpartition("_")
    return model, column


class RunStore:
    def __init__(self, runs_dir: Path):
        self.runs_dir = Path(runs_dir)

    def all(self) -> list[dict]:
        return [json.loads(p.read_text()) for p in sorted(self.runs_dir.glob("*.json"))]

    def get(self, run_id: str) -> dict:
        path = self.runs_dir / f"{run_id}.json"
        if not path.exists():
            raise KeyError(f"no run called {run_id!r}")
        return json.loads(path.read_text())

    def summary(self) -> list[dict]:
        out = []
        for run in self.all():
            failed = [t["task_id"] for t in run["tasks"] if t["state"] == "failed"]
            out.append({"run_id": run["run_id"], "started_at": run["started_at"],
                        "status": "failed" if failed else "success", "failed_tasks": failed})
        return out

    def task_log(self, run_id: str, task_id: str) -> str:
        for task in self.get(run_id)["tasks"]:
            if task["task_id"] == task_id:
                return task["log"]
        raise KeyError(f"{run_id} has no task {task_id!r}")
