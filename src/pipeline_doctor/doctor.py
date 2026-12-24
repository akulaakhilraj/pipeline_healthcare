
import difflib
import json
import re
from collections import deque
from dataclasses import asdict, dataclass, field
from datetime import datetime

from .checks import CheckResult, expected_columns, load_config, not_null, run_checks, unique
from .lineage import Lineage
from .project import Project, load_project
from .runs import LogError, RunStore, read_error, split_test_target
from .sql import Warehouse


@dataclass
class Diagnosis:
    run_id: str
    task_id: str
    category: str
    summary: str
    root_cause: str
    confidence: str  # high / medium / low
    evidence: list[str] = field(default_factory=list)
    affected_models: list[str] = field(default_factory=list)
    affected_exposures: list[str] = field(default_factory=list)
    fix: list[str] = field(default_factory=list)
    # primary keys of the rows that fail, used to spot several tests failing for one reason
    failing_keys: list = field(default_factory=list, repr=False)


TEST_PRIORITY = {"relationships": 0, "accepted_values": 1, "unique": 2, "not_null": 3}
CONFIDENCE_RANK = {"high": 0, "medium": 1, "low": 2}


def _lit(v) -> str:
    return str(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else "'" + str(v).replace("'", "''") + "'"


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


class Doctor:
    def __init__(self, project: Project):
        self.project = project
        self.wh = Warehouse(project.warehouse)
        self.lineage = Lineage.from_file(project.manifest)
        self.tests = json.loads(project.manifest.read_text()).get("tests", {})  # only in imported dbt projects
        self.runs = RunStore(project.runs_dir)
        self.config = load_config(project.checks)

    @classmethod
    def open(cls, root) -> "Doctor":
        return cls(load_project(root))

    # ---- small tools (shared by the CLI, MCP server and agent) ----

    def list_runs(self) -> list[dict]:
        return self.runs.summary()

    def task_log(self, run_id: str, task_id: str) -> str:
        return self.runs.task_log(run_id, task_id)

    def check(self, tables: list[str] | None = None) -> list[dict]:
        return [asdict(r) for r in run_checks(self.wh, self.config, self.project.now(), tables)]

    def query(self, sql: str) -> list[dict]:
        return self.wh.query(sql)

    def describe(self, table: str) -> dict:
        return {"table": table, "columns": self.wh.columns(table),
                "rows": self.wh.scalar(f'select count(*) from "{table}"')}

    def lineage_of(self, name: str) -> dict:
        return {"name": name, "type": self.lineage.kind(name),
                "upstream": self.lineage.upstream(name), "downstream": self.lineage.downstream(name)}

    def load_history(self, table: str) -> list[dict]:
        if "_loaded_at" not in self.wh.columns(table):
            return []
        return self.wh.query(f'select cast(_loaded_at as date) as load_date, count(*) as rows '
                             f'from "{table}" group by 1 order by 1')

    # ---- diagnosis ----

    def diagnose(self, run_id: str) -> list[Diagnosis]:
        run = self.runs.get(run_id)
        results = []
        for task in run["tasks"]:
            if task["state"] != "failed":
                continue  # upstream_failed tasks are a symptom, not a cause
            err = self._test_from_metadata(task) if task.get("test") else read_error(task["log"])
            handler = {
                "schema_change": self._schema_change,
                "source_unavailable": self._source_unavailable,
                "test_failure": self._test_failure,
            }.get(err.kind, self._unknown)
            diag = handler(run, task, err)
            self._add_impact(diag, task.get("model") or self.lineage.source_for_task(task["task_id"]))
            results.append(diag)
        return self._group(results)

    def _test_from_metadata(self, task: dict) -> LogError:
        """Imported dbt runs carry the test's model, column and arguments, so nothing has to be guessed from its name."""
        t = task["test"]
        m = re.search(r"FAIL (\d+)", task["log"])
        first = task["log"].splitlines()[0] if task["log"] else ""
        return LogError("test_failure", first, {"test": t["test"], "count": m.group(1) if m else "0",
                                                 "model": task["model"], "column": t["column"], "kwargs": t.get("kwargs", {})})

    def _group(self, diags: list[Diagnosis]) -> list[Diagnosis]:
        """Several tests failing on exactly the same rows are one incident, not several."""
        by_keys: dict[frozenset, list[Diagnosis]] = {}
        for d in diags:
            if d.failing_keys:
                by_keys.setdefault(frozenset(map(str, d.failing_keys)), []).append(d)
        merged_away = set()
        for group in by_keys.values():
            if len(group) < 2:
                continue
            group.sort(key=lambda d: (CONFIDENCE_RANK.get(d.confidence, 3), TEST_PRIORITY.get(d.category.removesuffix("_failure"), 9)))
            primary, others = group[0], group[1:]
            keys = ", ".join(map(str, primary.failing_keys[:5]))
            primary.evidence.append(f"the same {len(primary.failing_keys)} row(s) ({keys}) also fail: "
                                    + ", ".join(o.task_id for o in others))
            primary.summary += f" (+{len(others)} related test failure{'s' if len(others) > 1 else ''})"
            merged_away.update(id(o) for o in others)
        kept = [d for d in diags if id(d) not in merged_away]
        return sorted(kept, key=lambda d: CONFIDENCE_RANK.get(d.confidence, 3))

    def _trace(self, model: str, column: str) -> list[tuple[str, str]]:
        """(table, column) pairs from the model up to the raw tables, following renames like `user_id as customer_id`."""
        tables = set(self.wh.tables())
        out, seen, queue = [], set(), deque([(model, column)])
        while queue:
            name, col = queue.popleft()
            if (name, col) in seen:
                continue
            seen.add((name, col))
            if name in tables and col in self.wh.columns(name):
                out.append((name, col))
            try:
                node = self.lineage.nodes[self.lineage.key(name)]
            except KeyError:
                continue
            parent_col = node.get("renames", {}).get(col, col)
            for dep in node["depends_on"]:
                queue.append((self.lineage.nodes[dep]["name"], parent_col))
        return out

    def _primary_key(self, model: str) -> str | None:
        return next((t["column"] for t in self.tests.values() if t["model"] == model and t["test"] == "unique"), None)

    def _failing_keys(self, model: str, condition: str) -> list:
        pk = self._primary_key(model)
        if not pk or model not in self.wh.tables():
            return []
        return [r["k"] for r in self.wh.query(f"select distinct {_q(pk)} as k from {_q(model)} where {condition} order by 1")]

    def _add_impact(self, diag: Diagnosis, node: str | None):
        if not node:
            return
        try:
            down = self.lineage.downstream(node)
        except KeyError:
            return
        diag.affected_models = [n for n in down if self.lineage.kind(n) == "model"]
        diag.affected_exposures = [n for n in down if self.lineage.kind(n) == "exposure"]

    def _schema_change(self, run, task, err: LogError) -> Diagnosis:
        model, col = task.get("model"), err.details.get("column")
        diag = Diagnosis(run["run_id"], task["task_id"], "schema_change",
                         f"{model} failed: column `{col}` is gone", "", "medium", [f"log: {err.message}"])
        if err.details.get("candidate"):
            diag.evidence.append(f"database suggests `{err.details['candidate']}` instead")
        for source in self.lineage.sources_of(model) if model else []:
            expected = self.config.get(source, {}).get("expected_columns")
            if not expected or col not in expected:
                continue
            res = expected_columns(self.wh, source, expected)
            if col in res.details["missing"]:
                added = res.details["added"]
                diag.confidence = "high"
                diag.evidence.append(f"schema check: {res.message}")
                diag.root_cause = (f"The `{source}` source changed shape: `{col}` was removed"
                                   + (f" and `{', '.join(added)}` appeared" if added else "")
                                   + f". `{model}` still selects `{col}`, so the build fails.")
                new = added[0] if added else "the new column"
                diag.fix = [
                    f"Update `{model}` to read `{new}`"
                    + (" and convert units (e.g. `amount_cents / 100.0 as amount`)" if new.endswith("_cents") else ""),
                    f"Confirm with the owner of `{source}` that the rename is permanent and when it happened",
                    f"Keep the `expected_columns` check on `{source}` so the next rename is caught at load time, not in dbt",
                ]
                return diag
        diag.root_cause = f"`{model}` references `{col}`, which no longer exists upstream."
        diag.fix = [f"Compare `{model}` with the current source columns (describe_table) and update the select"]
        return diag

    def _source_unavailable(self, run, task, err: LogError) -> Diagnosis:
        source = self.lineage.source_for_task(task["task_id"])
        run_day = datetime.fromisoformat(run["started_at"]).date()
        diag = Diagnosis(run["run_id"], task["task_id"], "source_unavailable",
                         f"{task['task_id']} could not reach its source", "", "medium",
                         [f"log: {line.strip()}" for line in task["log"].splitlines() if "ERROR" in line][:3])
        skipped = [t["task_id"] for t in run["tasks"] if t["state"] == "upstream_failed"]
        if skipped:
            diag.evidence.append(f"skipped because of it: {', '.join(skipped)}")
        if source:
            loads = {str(r["load_date"]): r["rows"] for r in self.load_history(source)}
            if str(run_day) not in loads:
                diag.confidence = "high"
                diag.evidence.append(f"`{source}` has no rows loaded on {run_day}")
            later = sorted(d for d in loads if d > str(run_day))
            gap = (f" Loads resumed on {later[0]}, so this is a one-day gap to backfill, not an ongoing outage."
                   if later else " No load has succeeded since, so the source may still be down.")
        else:
            gap = ""
        api = "rate limited (HTTP 429)" if "429" in task["log"] else "unavailable"
        diag.root_cause = (f"The API behind `{task['task_id']}` was {api} and retries ran out, so nothing was "
                           f"loaded{f' into `{source}`' if source else ''} for {run_day}.{gap}")
        diag.fix = [
            f"Backfill: re-run `{task['task_id']}` for {run_day}, then the downstream dbt tasks",
            "Respect the Retry-After header and use exponential backoff with more attempts",
            "Lower the page size or spread requests out so the extract stays under the rate limit",
        ]
        return diag

    def _test_failure(self, run, task, err: LogError) -> Diagnosis:
        d = err.details
        test, failing = d["test"], int(d.get("count", 0))
        if d.get("model"):
            model, column = d["model"], d["column"]
        else:
            model, column = split_test_target(d["target"], [n["name"] for n in self.lineage.nodes.values()])
        unit = "values" if test == "accepted_values" else "rows"
        diag = Diagnosis(run["run_id"], task["task_id"], f"{test}_failure",
                         f"{test} test failed on {model}.{column} ({failing} {unit})", "", "medium",
                         [f"log: {err.message}"])
        if test == "accepted_values":
            return self._explain_bad_values(diag, model, column, d.get("kwargs", {}).get("values", []))
        if test == "relationships":
            kw = d.get("kwargs", {})
            return self._explain_orphans(diag, model, column, kw.get("to"), kw.get("field"))
        check = {"not_null": not_null, "unique": unique}.get(test)
        if not check:
            diag.root_cause = f"{test} failed on {model}.{column}; no automatic follow-up for this test type yet."
            return diag
        # check the model and every upstream table that carries the same column (under any name)
        results: list[CheckResult] = [check(self.wh, t, c) for t, c in self._trace(model, column)]
        for r in results:
            if not r.passed:
                diag.evidence.append(f"{r.table}: {r.message}")
        origin = next((r for r in reversed(results) if not r.passed), None)  # the most upstream failure
        if origin is None:
            diag.root_cause = f"The warehouse no longer shows the problem dbt reported on {model}.{column}; it may have been fixed by a later load."
            diag.confidence = "low"
            return diag
        if test == "not_null":
            diag.failing_keys = self._failing_keys(model, f"{_q(column)} is null")
            return self._explain_nulls(diag, origin, failing, model)
        return self._explain_duplicates(diag, origin, run, failing)

    def _explain_bad_values(self, diag: Diagnosis, model: str, column: str, allowed: list) -> Diagnosis:
        allowed_sql = ", ".join(_lit(str(v)) for v in allowed)
        origin = None
        for t, c in self._trace(model, column):
            bad = self.wh.query(f"select cast({_q(c)} as varchar) as value, count(*) as n from {_q(t)} "
                                f"where {_q(c)} is not null and cast({_q(c)} as varchar) not in ({allowed_sql}) "
                                f"group by 1 order by 2 desc", limit=20)
            if bad:
                origin = (t, c, bad)
                diag.evidence.append(f"{t}.{c}: " + ", ".join(f"'{b['value']}' ({b['n']} rows)" for b in bad))
        if origin is None:
            diag.root_cause = f"The warehouse no longer shows unexpected values in {model}.{column}."
            diag.confidence = "low"
            return diag
        t, c, bad = origin
        hints = []
        for b in bad:
            close = difflib.get_close_matches(b["value"], [str(v) for v in allowed], n=1, cutoff=0.8)
            if close:
                hints.append(f"'{b['value']}' looks like a typo of '{close[0]}'")
        values = ", ".join(f"'{b['value']}'" for b in bad)
        from_source = self.lineage.kind(t) == "source" if t in self.lineage.by_name else False
        diag.confidence = "high" if from_source else "medium"
        diag.root_cause = (f"`{t}.{c}` contains {values} ({sum(b['n'] for b in bad)} rows), which "
                           f"{'is' if len(bad) == 1 else 'are'} not in the accepted list."
                           + (f" {'; '.join(hints)}." if hints else "")
                           + (" The bad value comes from the source data, not from the dbt model." if from_source else ""))
        diag.failing_keys = self._failing_keys(
            model, f"{_q(column)} is not null and cast({_q(column)} as varchar) not in ({allowed_sql})")
        diag.fix = [
            f"Fix the value at the source, or map it in the staging model (e.g. `case when {c} = '{bad[0]['value']}' then ...`)",
            f"Add an accepted_values test on `{t}.{c}` so bad values are caught when they land",
            "If the new value is legitimate, add it to the accepted list and to any downstream logic that branches on it",
        ]
        return diag

    def _explain_orphans(self, diag: Diagnosis, model: str, column: str, to: str | None, field_: str | None) -> Diagnosis:
        if not to or not field_ or to not in self.wh.tables():
            diag.root_cause = f"relationships test failed on {model}.{column}; the referenced model isn't in the warehouse."
            return diag
        orphans = self.wh.query(f"select {_q(column)} as value, count(*) as n from {_q(model)} where {_q(column)} is not null "
                                f"and {_q(column)} not in (select {_q(field_)} from {_q(to)}) group by 1 order by 2 desc", limit=20)
        if not orphans:
            diag.root_cause = f"The warehouse no longer shows orphan values in {model}.{column}."
            diag.confidence = "low"
            return diag
        vals = [o["value"] for o in orphans]
        vals_sql = ", ".join(_lit(v) for v in vals)
        listed = ", ".join(str(v) for v in vals[:10])
        diag.evidence.append(f"{model}.{column} values with no match in {to}.{field_}: "
                             + ", ".join(f"{o['value']} ({o['n']} rows)" for o in orphans))
        child = None
        for t, c in self._trace(model, column):
            n = self.wh.scalar(f"select count(*) from {_q(t)} where {_q(c)} in ({vals_sql})")
            if n:
                child = (t, c, n)
        parent_missing = None
        for t, c in self._trace(to, field_):
            n = self.wh.scalar(f"select count(*) from {_q(t)} where {_q(c)} in ({vals_sql})")
            if n == 0:
                parent_missing = (t, c)
        if child:
            t, c, n = child
            diag.evidence.append(f"{t}.{c}: {n} rows reference {listed}")
        if parent_missing:
            diag.evidence.append(f"{parent_missing[0]}.{parent_missing[1]} has no rows for {listed}")
        where = f"`{child[0]}.{child[1]}`" if child else f"`{model}.{column}`"
        missing_in = f"`{parent_missing[0]}`" if parent_missing else f"`{to}`"
        diag.confidence = "high" if child and parent_missing else "medium"
        diag.root_cause = (f"{where} has {child[2] if child else sum(o['n'] for o in orphans)} rows that reference {listed}, "
                           f"which doesn't exist in {missing_in}. Records arrived for a parent that was never loaded "
                           f"(or the parent's load is behind), so every model that joins them is affected.")
        diag.failing_keys = self._failing_keys(model, f"{_q(column)} in ({vals_sql})")
        diag.fix = [
            f"Check whether {missing_in} is missing a load, or whether {listed} is a test/placeholder value upstream",
            "Until it's resolved, quarantine the orphan rows, or join to an 'unknown' member instead of dropping them",
            f"Add a relationships test on {where} so orphans are caught when they land",
        ]
        return diag

    def _explain_nulls(self, diag: Diagnosis, origin: CheckResult, failing: int, model: str | None = None) -> Diagnosis:
        by_load = origin.details.get("by_load", [])
        found = origin.details["null_rows"]
        if found == failing:
            diag.evidence.append(f"warehouse count matches dbt ({found} rows)")
        if by_load:
            first = str(by_load[0]["load_date"])
            loads = ", ".join(f"{r['load_date']}: {r['null_rows']}" for r in by_load)
            diag.evidence.append(f"nulls by load date in {origin.table}: {loads}")
            clean_before = len(self.load_history(origin.table)) > len(by_load)
            diag.confidence = "high" if clean_before else "medium"
            diag.root_cause = (f"`{origin.table}.{origin.column}` started arriving empty in the {first} load"
                               + (" (earlier loads were clean)" if clean_before else "")
                               + ". The problem comes from the source system, not from the dbt model.")
        elif origin.table == model:
            keys = ", ".join(map(str, diag.failing_keys[:10]))
            diag.root_cause = (f"The nulls are created inside `{model}` itself: every upstream column is complete. "
                               f"Usually a join found no match for these rows" + (f" ({keys})" if keys else "") + ".")
            diag.fix = [f"Find which join in `{model}` has no match for these rows, and why (late or missing upstream data)",
                        "Decide whether those rows should default to 0 / 'unknown' or be excluded, and make the model say so"]
            return diag
        else:
            diag.root_cause = f"`{origin.table}.{origin.column}` has {found} null values coming from upstream."
        diag.fix = [
            f"Ask the owner of `{origin.table}` what changed on that date (a release or a new form often drops a field)",
            f"Until it's fixed, filter or quarantine rows with null `{origin.column}` so reports don't lose them silently",
            f"Add a not_null check on `{origin.table}.{origin.column}` so this fails at load time next time",
        ]
        return diag

    def _explain_duplicates(self, diag: Diagnosis, origin: CheckResult, run: dict, failing: int) -> Diagnosis:
        loads = origin.details.get("loaded_at", [])
        per_key = origin.details.get("loads_per_key", [])
        if origin.details["duplicate_keys"] == failing:
            diag.evidence.append(f"warehouse count matches dbt ({failing} duplicate keys)")
        if per_key and all(r["n_loads"] >= 2 for r in per_key):
            diag.evidence.append(f"every duplicated key was loaded more than once: {', '.join(loads)}")
        extract = self.lineage.nodes.get(f"source.{origin.table}", {}).get("task_id")
        retried = False
        if extract:
            log = self.runs.task_log(run["run_id"], extract)
            retry_lines = [ln.strip() for ln in log.splitlines() if "retry" in ln.lower()]
            if retry_lines:
                retried = True
                diag.evidence.append(f"{extract} log: {retry_lines[0]}")
        exact = None
        if not loads:
            exact = self.wh.scalar(f"select count(*) from (select * from {_q(origin.table)} group by all having count(*) > 1)")
            if exact == origin.details["duplicate_keys"]:
                diag.evidence.append(f"all {exact} duplicated keys are exact copies of other rows (every column identical)")
        if len(loads) >= 2 and retried:
            diag.confidence = "high"
            diag.root_cause = (f"`{extract}` hit a connection error and retried, and the retry appended the same "
                               f"batch to `{origin.table}` again (loads at {loads[0]} and {loads[1]}). "
                               f"The load is append-only, so it isn't safe to retry.")
        elif exact and exact == origin.details["duplicate_keys"]:
            diag.confidence = "high"
            diag.root_cause = (f"`{origin.table}` has {exact} `{origin.column}` values loaded twice, and every duplicate is an "
                               f"exact copy of another row. The same records were appended twice (a re-run or an "
                               f"overlapping extract), not two different versions of a record.")
        else:
            diag.root_cause = f"`{origin.table}.{origin.column}` contains {origin.details['duplicate_keys']} duplicate keys from upstream."
        diag.fix = [
            f"Clean up: delete the second copy (`delete from {origin.table} where _loaded_at = '{loads[-1]}'`"
            f" after checking the counts)" if loads else f"Deduplicate `{origin.table}` on `{origin.column}`",
            f"Make the load idempotent: MERGE on `{origin.column}`, or delete-then-insert by batch date",
            f"Add a unique check on `{origin.table}.{origin.column}` so duplicates are caught before dbt runs",
        ]
        return diag

    def _unknown(self, run, task, err: LogError) -> Diagnosis:
        return Diagnosis(run["run_id"], task["task_id"], err.kind, f"{task['task_id']} failed",
                         "No known pattern matched this error. Read the log and check recent changes.",
                         "low", [f"log: {err.message}"] if err.message else [],
                         fix=["Open the full task log", "Check what changed since the last successful run"])
