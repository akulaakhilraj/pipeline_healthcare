
import functools
import json
from dataclasses import asdict

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from .doctor import Doctor
from .report import to_markdown
from .sql import UnsafeQuery

READ_ONLY = ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True)

INSTRUCTIONS = """Tools for investigating failed data pipeline runs.
Start with list_runs, then diagnose_run for a quick read, then confirm or dig deeper with
get_task_log, run_checks, get_lineage, load_history and query_warehouse.
Everything is read-only."""


def _plain(data):
    # dates and decimals from DuckDB -> plain JSON values
    return json.loads(json.dumps(data, default=str))


def _friendly_errors(fn):
    # A wrong table name or a blocked query is the agent's mistake to fix, not a server crash:
    # turn it into a tool error the model can read and correct.
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except UnsafeQuery as e:
            raise ToolError(f"query rejected: {e}") from e
        except (KeyError, FileNotFoundError) as e:
            raise ToolError(e.args[0] if e.args else str(e)) from e
    return wrapper


def build_server(doctor: Doctor) -> MCPServer:
    server = MCPServer("pipeline-doctor", instructions=INSTRUCTIONS)

    def tool(fn):
        return server.tool(annotations=READ_ONLY)(_friendly_errors(fn))

    @tool
    def list_runs() -> dict:
        """List pipeline runs with their status and which tasks failed."""
        return {"runs": doctor.list_runs()}

    @tool
    def get_task_log(run_id: str, task_id: str) -> dict:
        """Get the full log of one task in one run."""
        return {"run_id": run_id, "task_id": task_id, "log": doctor.task_log(run_id, task_id)}

    @tool
    def run_checks(tables: list[str] | None = None) -> dict:
        """Run the data quality checks from checks.yml (all tables, or only the ones listed)."""
        results = doctor.check(tables)
        return _plain({"failed": [r for r in results if not r["passed"]],
                       "passed": [f"{r['table']}.{r['check']}" + (f"({r['column']})" if r["column"] else "")
                                  for r in results if r["passed"]]})

    @tool
    def get_lineage(name: str) -> dict:
        """Upstream sources/models and downstream models/dashboards for a table or model."""
        return doctor.lineage_of(name)

    @tool
    def describe_table(table: str) -> dict:
        """Columns and row count of a warehouse table."""
        return doctor.describe(table)

    @tool
    def load_history(table: str) -> dict:
        """Rows loaded per day (from _loaded_at). Gaps and spikes here usually explain a failure."""
        return _plain({"table": table, "loads": doctor.load_history(table)})

    @tool
    def query_warehouse(sql: str) -> dict:
        """Run one read-only SQL query (DuckDB dialect). Returns at most 200 rows."""
        rows = doctor.query(sql)
        return _plain({"rows": rows, "row_count": len(rows)})

    @tool
    def diagnose_run(run_id: str) -> dict:
        """Rule-based root-cause analysis of a failed run, with evidence and suggested fixes."""
        diags = doctor.diagnose(run_id)
        return _plain({"diagnoses": [asdict(d) for d in diags], "report": to_markdown(diags)})

    return server
