import asyncio
import json
import os
from dataclasses import dataclass, field

from mcp import Client

from .doctor import Doctor
from .mcp_server import build_server

MODEL = os.getenv("ANTHROPIC_MODEL", "claude-sonnet-5-5")
MAX_TOOL_OUTPUT = 6000

SYSTEM_PROMPT = """You are the on-call data engineer. A pipeline run failed and you need to find out why.

How to work:
- Start with diagnose_run for a first read, then check it yourself. Don't just repeat it.
- Back every claim with something you saw: a log line, a check result, a query result.
- Use query_warehouse to confirm counts, dates and examples. Keep queries small.
- If two explanations fit, say which one the evidence supports and why.
- You can't change anything. Recommend fixes, including SQL, but don't claim you ran them.

Finish with a short report in markdown with these sections:
## Root cause
## Evidence
## Impact (which models and dashboards)
## Fix (numbered, most urgent first)
## Confidence (high / medium / low, and what would raise it)"""


@dataclass
class AgentResult:
    report: str
    steps: list[dict] = field(default_factory=list)
    stopped_early: bool = False


def _block_to_dict(block) -> dict:
    if block.type == "text":
        return {"type": "text", "text": block.text}
    if block.type == "tool_use":
        return {"type": "tool_use", "id": block.id, "name": block.name, "input": block.input}
    return {"type": block.type}


class Investigator:
    def __init__(self, doctor: Doctor, client=None, model: str = MODEL, max_steps: int = 12):
        if client is None:
            import anthropic
            client = anthropic.Anthropic()
        self.client = client
        self.model = model
        self.max_steps = max_steps
        self.server = build_server(doctor)

    @staticmethod
    async def _tools(mcp: Client) -> list[dict]:
        listed = await mcp.list_tools()
        return [{"name": t.name, "description": t.description or "", "input_schema": t.input_schema}
                for t in listed.tools]

    @staticmethod
    async def _call(mcp: Client, name: str, args: dict) -> tuple[str, bool]:
        try:
            result = await mcp.call_tool(name, args)
        except Exception as e:  # protocol-level failure, e.g. an unknown tool name
            return f"error: {e}", True
        text = "\n".join(c.text for c in result.content if getattr(c, "type", "") == "text")
        if len(text) > MAX_TOOL_OUTPUT:
            text = text[:MAX_TOOL_OUTPUT] + "\n... (truncated, narrow the query)"
        return text, bool(result.is_error)

    async def _investigate(self, run_id: str) -> AgentResult:
        async with Client(self.server) as mcp:
            return await self._loop(mcp, run_id)

    async def _loop(self, mcp: Client, run_id: str) -> AgentResult:
        tools = await self._tools(mcp)
        messages = [{"role": "user", "content": f"Investigate the failed pipeline run `{run_id}`."}]
        steps = []
        for _ in range(self.max_steps):
            resp = self.client.messages.create(model=self.model, max_tokens=2000, system=SYSTEM_PROMPT,
                                               tools=tools, messages=messages)
            content = [_block_to_dict(b) for b in resp.content]
            messages.append({"role": "assistant", "content": content})
            calls = [b for b in content if b["type"] == "tool_use"]
            if resp.stop_reason != "tool_use" or not calls:
                report = "\n".join(b["text"] for b in content if b["type"] == "text").strip()
                return AgentResult(report, steps)
            results = []
            for call in calls:
                output, is_error = await self._call(mcp, call["name"], call["input"])
                steps.append({"tool": call["name"], "input": call["input"], "error": is_error})
                results.append({"type": "tool_result", "tool_use_id": call["id"], "content": output,
                                "is_error": is_error})
            messages.append({"role": "user", "content": results})
        return AgentResult("Stopped after the step limit without a final report. Tool calls so far:\n"
                           + json.dumps(steps, indent=2), steps, stopped_early=True)

    def investigate(self, run_id: str) -> AgentResult:
        return asyncio.run(self._investigate(run_id))
