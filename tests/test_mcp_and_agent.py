import asyncio
import json

from conftest import ScriptedClaude, text, tool_use
from mcp import Client

from pipeline_doctor.agent import Investigator
from pipeline_doctor.mcp_server import build_server

EXPECTED_TOOLS = {"list_runs", "get_task_log", "run_checks", "get_lineage", "describe_table",
                  "load_history", "query_warehouse", "diagnose_run"}


def over_mcp(doctor, method, *args):
    """Talk to the server through a real MCP client, the way Claude Desktop would."""
    async def go():
        async with Client(build_server(doctor)) as client:
            return await getattr(client, method)(*args)
    return asyncio.run(go())


def test_server_exposes_read_only_tools(doctor):
    tools = over_mcp(doctor, "list_tools").tools
    assert {t.name for t in tools} == EXPECTED_TOOLS
    assert all(t.annotations.read_only_hint for t in tools)


def test_tool_call_returns_json(doctor):
    res = over_mcp(doctor, "call_tool", "load_history", {"table": "raw_customers"})
    loads = json.loads(res.content[0].text)["loads"]
    assert "2026-12-21" not in [row["load_date"] for row in loads]


def test_unsafe_sql_comes_back_as_a_tool_error(doctor):
    res = over_mcp(doctor, "call_tool", "query_warehouse", {"sql": "drop table raw_orders"})
    assert res.is_error and "rejected" in res.content[0].text


def test_unknown_table_is_a_tool_error_not_a_crash(doctor):
    res = over_mcp(doctor, "call_tool", "describe_table", {"table": "nope"})
    assert res.is_error and "unknown table" in res.content[0].text


def test_agent_uses_tools_and_returns_report(doctor):
    claude = ScriptedClaude([
        [text("Starting with the rule-based read."), tool_use("t1", "diagnose_run", {"run_id": "daily_orders__2026-12-23"})],
        [tool_use("t2", "query_warehouse", {"sql": "delete from raw_orders"}),
         tool_use("t3", "query_warehouse", {"sql": "select count(*) as n from raw_orders where _loaded_at = '2026-12-23 02:09:00'"})],
        [text("## Root cause\nThe extract_orders retry appended the batch twice into raw_orders.")],
    ])
    result = Investigator(doctor, client=claude, model="test").investigate("daily_orders__2026-12-23")

    assert result.report.startswith("## Root cause") and not result.stopped_early
    assert [s["tool"] for s in result.steps] == ["diagnose_run", "query_warehouse", "query_warehouse"]
    assert [s["error"] for s in result.steps] == [False, True, False]
    # the tool results really went back to Claude
    tool_results = claude.sent[2]["messages"][-1]["content"]
    assert tool_results[0]["is_error"] is True
    assert '"n": 1250' in tool_results[1]["content"]
    assert {t["name"] for t in claude.sent[0]["tools"]} == EXPECTED_TOOLS


def test_agent_stops_at_step_limit(doctor):
    loop = [[tool_use(f"t{i}", "list_runs", {})] for i in range(3)]
    result = Investigator(doctor, client=ScriptedClaude(loop), model="test", max_steps=3).investigate("x")
    assert result.stopped_early and len(result.steps) == 3
