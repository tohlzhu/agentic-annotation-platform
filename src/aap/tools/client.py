"""MCP client side of the bag tools, used by the agent activities.

AAP_TOOLS_URL points at the streamable-HTTP endpoint of aap.tools.mcp_server
(e.g. http://bag-tools:8080/mcp). When it is unset the tools are served in-process, which is what
local runs and tests use.
"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from mcp import Client

from aap import telemetry

_local_server = None
_specs: list[dict] | None = None


def _target():
    global _local_server
    url = os.environ.get("AAP_TOOLS_URL")
    if url:
        return url
    if _local_server is None:
        from aap.tools.mcp_server import build_server

        _local_server = build_server()
    return _local_server


@asynccontextmanager
async def session() -> AsyncIterator[Client]:
    async with Client(_target()) as c:
        yield c


async def call(c: Client, name: str, args: dict) -> tuple[bool, dict | str]:
    """(True, result dict) or (False, error message the model can read)."""
    with telemetry.tracer("aap.tools").start_as_current_span(f"tool {name}") as span:
        res = await c.call_tool(name, args)
        span.set_attribute("aap.tool.error", bool(res.is_error))
    text = "".join(p.text for p in res.content if getattr(p, "type", None) == "text")
    if res.is_error:
        return False, text
    return True, res.structured_content if res.structured_content is not None else json.loads(text)


async def specs(names: list[str]) -> list[dict]:
    """OpenAI function specs for the named tools. bag_id is bound by the runtime, so it's hidden.
    Listed once per process; restart the worker after changing the tool schemas."""
    global _specs
    if _specs is None:
        out = []
        async with session() as c:
            listed = (await c.list_tools()).tools
        for t in listed:
            params = json.loads(json.dumps(t.input_schema))
            params.get("properties", {}).pop("bag_id", None)
            params["required"] = [r for r in params.get("required", []) if r != "bag_id"]
            out.append({"type": "function",
                        "function": {"name": t.name, "description": t.description or "", "parameters": params}})
        _specs = out
    return [s for s in _specs if s["function"]["name"] in names]
