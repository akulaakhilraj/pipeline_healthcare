
import argparse
import json
import os
from pathlib import Path

from .demo import build_demo
from .doctor import Doctor
from .report import to_markdown
from .sql import UnsafeQuery

DEFAULT_PROJECT = os.getenv("PIPELINE_DOCTOR_PROJECT", "demo")


def _print_json(data):
    print(json.dumps(data, indent=2, default=str))


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="pipeline-doctor", description="Find out why a data pipeline failed.")
    p.add_argument("--project", default=DEFAULT_PROJECT, help="project folder (default: ./demo)")
    sub = p.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("demo", help="create a demo project with four broken runs")
    d.add_argument("path", nargs="?", default=None)
    sub.add_parser("runs", help="list runs and their status")
    c = sub.add_parser("check", help="run data quality checks")
    c.add_argument("tables", nargs="*")
    ln = sub.add_parser("lineage", help="upstream and downstream of a table or model")
    ln.add_argument("name")
    q = sub.add_parser("query", help="run a read-only SQL query")
    q.add_argument("sql")
    dg = sub.add_parser("diagnose", help="rule-based root cause for a run (no API key needed)")
    dg.add_argument("run_id")
    dg.add_argument("--out", type=Path, help="also save the report as markdown")
    inv = sub.add_parser("investigate", help="let Claude investigate a run with the MCP tools")
    inv.add_argument("run_id")
    inv.add_argument("--show-steps", action="store_true")
    sub.add_parser("serve", help="start the MCP server on stdio")
    ev = sub.add_parser("eval", help="score diagnoses against eval/incidents.yml")
    ev.add_argument("--incidents", type=Path, default=Path("eval/incidents.yml"))
    ev.add_argument("--agent", action="store_true", help="evaluate the Claude agent instead of the rules")
    ev.add_argument("--projects-root", type=Path, help="folder of imported incidents (one project per incident)")
    im = sub.add_parser("import-dbt", help="turn saved dbt runs (run_results.json, manifest.json, .duckdb) into projects")
    im.add_argument("src", type=Path, help="a saved run folder, or a folder of them")
    im.add_argument("--out", type=Path, required=True, help="where to write the projects")
    im.add_argument("--baseline", type=Path, help="healthy run to learn table shapes from (default: the one where everything passed)")

    args = p.parse_args(argv)

    if args.cmd == "import-dbt":
        from .import_dbt import import_dbt
        try:
            done = import_dbt(args.src, args.out, args.baseline)
        except FileNotFoundError as e:
            print(f"error: {e}")
            return 2
        for d in done:
            print(f"{d['run_id']:<20} failed: {', '.join(d['failed']) or '-'}")
        print(f"\n{len(done)} incident(s) imported into {args.out}")
        print(f"Try: pipeline-doctor --project {args.out / done[0]['run_id']} diagnose {done[0]['run_id']}" if done else "")
        return 0
    if args.cmd == "eval" and args.projects_root:
        from .evaluate import eval_rules_many
        _print_json(eval_rules_many(args.projects_root, args.incidents))
        return 0

    if args.cmd == "demo":
        path = build_demo(Path(args.path or args.project))
        print(f"Demo project created in {path}\nTry: pipeline-doctor --project {path} runs")
        return 0

    try:
        return _run(args)
    except (UnsafeQuery, KeyError, FileNotFoundError) as e:
        print(f"error: {e.args[0] if e.args else e}")
        return 2


def _run(args) -> int:
    doc = Doctor.open(args.project)

    if args.cmd == "runs":
        for r in doc.list_runs():
            failed = f"  failed: {', '.join(r['failed_tasks'])}" if r["failed_tasks"] else ""
            print(f"{r['run_id']:<28} {r['status']:<8}{failed}")
    elif args.cmd == "check":
        results = doc.check(args.tables or None)
        for r in results:
            print(f"{'PASS' if r['passed'] else 'FAIL'}  {r['table']:<14} {r['check']:<17} {r['message']}")
        return 1 if any(not r["passed"] for r in results) else 0
    elif args.cmd == "lineage":
        _print_json(doc.lineage_of(args.name))
    elif args.cmd == "query":
        _print_json(doc.query(args.sql))
    elif args.cmd == "diagnose":
        report = to_markdown(doc.diagnose(args.run_id))
        print(report)
        if args.out:
            args.out.write_text(report)
    elif args.cmd == "investigate":
        if not os.getenv("ANTHROPIC_API_KEY"):
            print("ANTHROPIC_API_KEY is not set, so here is the rule-based diagnosis instead.\n")
            print(to_markdown(doc.diagnose(args.run_id)))
            return 0
        from .agent import Investigator
        result = Investigator(doc).investigate(args.run_id)
        if args.show_steps:
            for i, s in enumerate(result.steps, 1):
                print(f"{i:>2}. {s['tool']}({json.dumps(s['input'])}){'  <- error' if s['error'] else ''}")
            print()
        print(result.report)
    elif args.cmd == "serve":
        from .mcp_server import build_server
        build_server(doc).run("stdio")
    elif args.cmd == "eval":
        if args.agent:
            from .agent import Investigator
            from .evaluate import eval_agent
            _print_json(eval_agent(Investigator(doc), args.incidents))
        else:
            from .evaluate import eval_rules
            _print_json(eval_rules(doc, args.incidents))
    return 0

