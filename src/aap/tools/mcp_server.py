"""MCP server for the bag tools: `python -m aap.tools.mcp_server --port 8080` (streamable HTTP at /mcp)."""

from __future__ import annotations

import argparse

from mcp.server.mcpserver import MCPServer
from mcp_types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import JSONResponse

from aap.tools import bagtools

INSTRUCTIONS = (
    "Read-only access to indexed driving logs (bags). All times are seconds from the bag start. "
    "Image results are URIs; the agent runtime attaches them to the conversation."
)


def build_server() -> MCPServer:
    server = MCPServer("aap-bag-tools", instructions=INSTRUCTIONS, version="0.1.0")
    for fn in bagtools.TOOLS:
        server.add_tool(fn, annotations=ToolAnnotations(read_only_hint=True, idempotent_hint=True,
                                                        open_world_hint=False))

    @server.custom_route("/healthz", methods=["GET"])
    async def healthz(_: Request) -> JSONResponse:
        return JSONResponse({"status": "ok"})

    return server


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080)
    args = p.parse_args()
    build_server().run("streamable-http", host=args.host, port=args.port, stateless_http=True, json_response=True)


if __name__ == "__main__":
    main()
