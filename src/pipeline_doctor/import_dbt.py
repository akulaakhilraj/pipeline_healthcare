"""Turn real dbt artifacts into pipeline-doctor projects.

Point it at a folder saved after a `dbt build` (or a folder of such folders):

    incidents/
      00_healthy/      run_results.json  manifest.json  <name>.duckdb  console.log (optional)
      01_schema_change/ ...

Each incident becomes its own project, because each one has its own warehouse snapshot:

    project/01_schema_change/  manifest.json  checks.yml  project.yml  runs/01_schema_change.json  <name>.duckdb

A folder where every node passed is used as the baseline: its table shapes become
`expected_columns` checks, so a renamed column shows up as a schema change.
"""
import json
import re
import shutil
from pathlib import Path

import duckdb
import yaml

STATE = {"success": "success", "pass": "success", "warn": "success", "skipped": "upstream_failed",
         "error": "failed", "fail": "failed", "runtime error": "failed"}
RAW_TYPES = {"seed", "source"}  # tables data lands in; treated as sources for lineage
LINEAGE_TYPES = {"seed", "source", "model", "snapshot", "exposure"}
ANSI = re.compile(r"\x1b\[[0-9;]*m")
RENAME = re.compile(r"\b([A-Za-z_]\w*)\s+as\s+([A-Za-z_]\w*)\b", re.IGNORECASE)
REF = re.compile(r"""ref\(\s*['"](\w+)['"]\s*\)""")


def read_text_any(path: Path) -> str:
    """dbt logs saved by PowerShell 5 (`Tee-Object`, `>`) are UTF-16; everything else is UTF-8."""
    raw = Path(path).read_bytes()
    if raw[:2] in (b"\xff\xfe", b"\xfe\xff"):
        text = raw.decode("utf-16")
    else:
        text = raw.decode("utf-8-sig", errors="replace")
    return ANSI.sub("", text).replace("\r\n", "\n")


def column_renames(sql: str) -> dict[str, str]:
    """`id as order_id` -> {"order_id": "id"}. Lets the diagnosis follow a column through staging models."""
    out = {}
    for src, dst in RENAME.findall(sql or ""):
        if src.lower() != dst.lower() and not src.isdigit() and src.lower() not in {"select", "with", "from"}:
            out.setdefault(dst, src)
    return out


def convert_manifest(manifest: dict) -> dict:
    """dbt manifest -> the small lineage format pipeline-doctor reads (plus test metadata)."""
    everything = {**manifest.get("nodes", {}), **manifest.get("sources", {}), **manifest.get("exposures", {})}
    nodes = {}
    for uid, n in everything.items():
        rtype = n.get("resource_type")
        if rtype not in LINEAGE_TYPES:
            continue
        deps = n.get("depends_on", {}).get("nodes", []) if isinstance(n.get("depends_on"), dict) else []
        nodes[uid] = {
            "name": n.get("identifier") if rtype == "source" and n.get("identifier") else n["name"],
            "resource_type": "source" if rtype in RAW_TYPES else rtype,
            "dbt_type": rtype,
            "depends_on": [d for d in deps if d in everything and everything[d].get("resource_type") in LINEAGE_TYPES],
            "renames": column_renames(n.get("raw_code", "")) if rtype in {"model", "snapshot"} else {},
        }
    tests = {}
    for uid, n in manifest.get("nodes", {}).items():
        if n.get("resource_type") != "test" or not n.get("test_metadata"):
            continue
        attached = n.get("attached_node") or next(iter(n.get("depends_on", {}).get("nodes", [])), None)
        kwargs = {k: v for k, v in n["test_metadata"].get("kwargs", {}).items() if k != "model"}
        if isinstance(kwargs.get("to"), str):
            m = REF.search(kwargs["to"])
            kwargs["to"] = m.group(1) if m else kwargs["to"]
        tests[uid] = {"name": n["name"], "test": n["test_metadata"]["name"],
                      "model": everything.get(attached, {}).get("name"),
                      "column": n.get("column_name") or kwargs.get("column_name"), "kwargs": kwargs}
    return {"metadata": {"project": manifest.get("metadata", {}).get("project_name", ""), "from": "dbt"},
            "nodes": nodes, "tests": tests}


def build_run(run_id: str, results: dict, manifest: dict, console: str) -> dict:
    """run_results.json (+ console log) -> one pipeline-doctor run, one task per dbt node."""
    everything = {**manifest.get("nodes", {}), **manifest.get("sources", {})}
    converted = convert_manifest(manifest)
    console_lines = console.splitlines()
    tasks = []
    for r in results.get("results", []):
        uid = r["unique_id"]
        node = everything.get(uid, {})
        name = node.get("name", uid.split(".")[-1])
        state = STATE.get(str(r.get("status", "")).lower(), "failed")
        lines = [ln.strip() for ln in console_lines if re.search(rf"\b{re.escape(name)}\b", ln)]
        task = {"task_id": name, "state": state, "try_number": 1, "model": None, "dbt_type": node.get("resource_type")}
        msg = (r.get("message") or "").strip()
        if uid in converted["tests"]:
            t = converted["tests"][uid]
            task["model"] = t["model"]
            task["test"] = {k: t[k] for k in ("test", "column", "kwargs")}
            head = f"FAIL {r.get('failures') or 0} {name}" if state == "failed" else f"PASS {name}"
            task["log"] = "\n".join([head, *lines, msg]).strip()
        else:
            if node.get("resource_type") in {"model", "snapshot"}:
                task["model"] = name
            task["log"] = "\n".join([*lines, f"ERROR - {msg}" if state == "failed" else msg]).strip()
        tasks.append(task)
    started = results.get("metadata", {}).get("invocation_started_at") or results["metadata"]["generated_at"]
    return {"run_id": run_id, "dag_id": "dbt build", "started_at": started[:19], "source": "dbt", "tasks": tasks}


def baseline_checks(warehouse: Path, manifest: dict) -> dict:
    """Checks from a healthy run: the columns every raw table had, plus dbt's own not_null/unique tests."""
    converted = convert_manifest(manifest)
    raw = sorted({n["name"] for n in converted["nodes"].values() if n["resource_type"] == "source"})
    checks: dict[str, dict] = {}
    with duckdb.connect(str(warehouse), read_only=True) as con:
        tables = {r[0] for r in con.execute("show tables").fetchall()}
        for t in raw:
            if t in tables:
                cols = [r[0] for r in con.execute(f'describe "{t}"').fetchall()]
                checks.setdefault(t, {})["expected_columns"] = cols
    for t in converted["tests"].values():
        if t["test"] in {"not_null", "unique"} and t["model"] and t["column"]:
            checks.setdefault(t["model"], {}).setdefault(t["test"], [])
            if t["column"] not in checks[t["model"]][t["test"]]:
                checks[t["model"]][t["test"]].append(t["column"])
    return checks


def _incident_dirs(src: Path) -> list[Path]:
    if (src / "run_results.json").exists():
        return [src]
    return sorted(p for p in src.iterdir() if p.is_dir() and (p / "run_results.json").exists())


def _all_passed(folder: Path) -> bool:
    results = json.loads(read_text_any(folder / "run_results.json"))["results"]
    return all(STATE.get(str(r.get("status", "")).lower()) == "success" for r in results)


def import_dbt(src: Path, out: Path, baseline: Path | None = None) -> list[dict]:
    src, out = Path(src), Path(out)
    folders = _incident_dirs(src)
    if not folders:
        raise FileNotFoundError(f"no run_results.json under {src}")
    if baseline is None:
        baseline = next((f for f in folders if _all_passed(f)), None)
    checks: dict = {}
    if baseline is not None:
        base_wh = next(Path(baseline).glob("*.duckdb"), None)
        if base_wh:
            checks = baseline_checks(base_wh, json.loads(read_text_any(Path(baseline) / "manifest.json")))
    imported = []
    for folder in folders:
        if baseline is not None and folder.resolve() == Path(baseline).resolve():
            continue
        wh = next(folder.glob("*.duckdb"), None)
        if wh is None:
            raise FileNotFoundError(f"{folder} has no .duckdb warehouse file")
        manifest = json.loads(read_text_any(folder / "manifest.json"))
        results = json.loads(read_text_any(folder / "run_results.json"))
        console = read_text_any(folder / "console.log") if (folder / "console.log").exists() else ""
        run = build_run(folder.name, results, manifest, console)
        proj = out / folder.name
        (proj / "runs").mkdir(parents=True, exist_ok=True)
        # keep the original file name: dbt-duckdb views refer to the database by it
        shutil.copy2(wh, proj / wh.name)
        (proj / "manifest.json").write_text(json.dumps(convert_manifest(manifest), indent=2))
        (proj / "checks.yml").write_text("# generated from the healthy baseline run by `pipeline-doctor import-dbt`\n"
                                         + yaml.safe_dump(checks, sort_keys=False))
        (proj / "project.yml").write_text(yaml.safe_dump({"name": folder.name, "warehouse": wh.name,
                                                          "as_of": run["started_at"]}, sort_keys=False))
        (proj / "runs" / f"{folder.name}.json").write_text(json.dumps(run, indent=2))
        failed = [t["task_id"] for t in run["tasks"] if t["state"] == "failed"]
        imported.append({"run_id": folder.name, "project": str(proj), "failed": failed})
    return imported
