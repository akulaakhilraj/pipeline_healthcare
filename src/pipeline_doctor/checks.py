
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import yaml

from .sql import Warehouse


@dataclass
class CheckResult:
    table: str
    check: str
    column: str | None
    passed: bool
    message: str
    details: dict = field(default_factory=dict)


def load_config(path: Path) -> dict:
    return yaml.safe_load(Path(path).read_text()) or {}


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def not_null(wh: Warehouse, table: str, column: str) -> CheckResult:
    nulls = wh.scalar(f"select count(*) from {_q(table)} where {_q(column)} is null")
    details = {"null_rows": nulls}
    if nulls and "_loaded_at" in wh.columns(table):
        # which loads brought the nulls in - usually the fastest clue
        details["by_load"] = wh.query(
            f"select cast(_loaded_at as date) as load_date, count(*) as null_rows from {_q(table)} "
            f"where {_q(column)} is null group by 1 order by 1")
    return CheckResult(table, "not_null", column, nulls == 0, f"{nulls} null values in {table}.{column}", details)


def unique(wh: Warehouse, table: str, column: str) -> CheckResult:
    dupes = wh.scalar(
        f"select count(*) from (select {_q(column)} from {_q(table)} where {_q(column)} is not null "
        f"group by 1 having count(*) > 1)")
    details = {"duplicate_keys": dupes}
    if dupes and "_loaded_at" in wh.columns(table):
        # same key loaded at two different times = something re-ran and appended
        details["loads_per_key"] = wh.query(
            f"select n_loads, count(*) as keys from (select {_q(column)}, count(distinct _loaded_at) as n_loads "
            f"from {_q(table)} group by 1 having count(*) > 1) group by 1 order by 1")
        details["loaded_at"] = [str(r["_loaded_at"]) for r in wh.query(
            f"select distinct _loaded_at from {_q(table)} where {_q(column)} in (select {_q(column)} from {_q(table)} "
            f"group by 1 having count(*) > 1) order by 1", limit=10)]
    return CheckResult(table, "unique", column, dupes == 0, f"{dupes} duplicate keys in {table}.{column}", details)


def freshness(wh: Warehouse, table: str, column: str, max_age_hours: float, now: datetime) -> CheckResult:
    latest = wh.scalar(f"select max({_q(column)}) from {_q(table)}")
    if latest is None:
        return CheckResult(table, "freshness", column, False, f"{table} is empty", {})
    age = (now - latest).total_seconds() / 3600
    return CheckResult(table, "freshness", column, age <= max_age_hours,
                       f"{table} last loaded {age:.0f}h ago (limit {max_age_hours:g}h)",
                       {"latest": str(latest), "age_hours": round(age, 1), "max_age_hours": max_age_hours})


def expected_columns(wh: Warehouse, table: str, expected: list[str]) -> CheckResult:
    actual = wh.columns(table)
    missing = [c for c in expected if c not in actual]
    added = [c for c in actual if c not in expected]
    msg = "schema matches" if not missing else f"{table} is missing {missing}; new columns: {added}"
    return CheckResult(table, "expected_columns", None, not missing, msg, {"missing": missing, "added": added})


def run_checks(wh: Warehouse, config: dict, now: datetime, tables: list[str] | None = None) -> list[CheckResult]:
    results = []
    existing = set(wh.tables())
    for table, rules in config.items():
        if tables and table not in tables:
            continue
        if table not in existing:
            results.append(CheckResult(table, "exists", None, False, f"{table} does not exist in the warehouse"))
            continue
        for col in rules.get("not_null", []):
            results.append(not_null(wh, table, col))
        for col in rules.get("unique", []):
            results.append(unique(wh, table, col))
        if "freshness" in rules:
            f = rules["freshness"]
            results.append(freshness(wh, table, f["column"], f["max_age_hours"], now))
        if "expected_columns" in rules:
            results.append(expected_columns(wh, table, rules["expected_columns"]))
    return results
