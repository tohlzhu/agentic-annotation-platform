"""Deterministic stand-in for LiteLLM (tests and `aap demo --offline`): same HTTP contract, no spend."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Callable

from fastapi import FastAPI

from aap.llm import estimate_input

MODEL = "offline-stub"


def example_from_schema(schema: dict) -> object:
    """Smallest instance that satisfies a simple JSON schema (enums, required props, min sizes, if/then on consts)."""
    if "const" in schema:
        return schema["const"]
    if "enum" in schema:
        return schema["enum"][0]
    if "anyOf" in schema or "oneOf" in schema:
        return example_from_schema((schema.get("anyOf") or schema.get("oneOf"))[0])
    typ = schema.get("type")
    if isinstance(typ, list):
        typ = next((t for t in typ if t != "null"), "null")
    if typ == "object" or "properties" in schema:
        props = schema.get("properties", {})
        out = {k: example_from_schema(props[k]) for k in schema.get("required", []) if k in props}
        cond = (schema.get("if") or {}).get("properties", {})
        if "then" in schema and all(k in out and out[k] == v.get("const") for k, v in cond.items()):
            then = schema["then"].get("required", [])
            out.update({k: example_from_schema(props[k]) for k in then if k in props})
        return out
    if typ == "array":
        n = schema.get("minItems", 0)
        return [example_from_schema(schema.get("items", {})) for _ in range(n)]
    if typ == "string":
        return "x" * schema.get("minLength", min(4, schema.get("maxLength", 4)))
    if typ in ("number", "integer"):
        lo = schema.get("minimum", 0)
        hi = schema.get("maximum", lo + 1)
        val = (lo + hi) / 2 if typ == "number" else lo
        return val
    if typ == "boolean":
        return False
    return None


def tool_call(name: str, args: object) -> dict:
    return {
        "id": f"call_{uuid.uuid4().hex[:12]}",
        "type": "function",
        "function": {"name": name, "arguments": json.dumps(args)},
    }


def completion(body: dict, *, explore_steps: int = 1, agent: Callable[[list[dict]], list[dict]] | None = None) -> dict:
    """Explore with one tool per turn, then submit a minimal schema instance; `agent` scripts the turns instead."""
    tools = {t["function"]["name"]: t["function"] for t in body.get("tools") or []}
    turn = sum(1 for m in body["messages"] if m.get("role") == "tool")
    forced = body.get("tool_choice")
    message: dict = {"role": "assistant", "content": None}
    if tools:
        explore = [n for n in tools if n != "submit_annotation"]
        if agent:
            message["tool_calls"] = agent(body["messages"])
        else:
            name = (forced["function"]["name"] if isinstance(forced, dict)
                    else explore[turn % len(explore)] if turn < explore_steps and explore else "submit_annotation")
            message["tool_calls"] = [tool_call(name, example_from_schema(tools[name].get("parameters", {})))]
    else:
        message["content"] = json.dumps({"agree": True, "score": 1, "issues": []})
    prompt, out = estimate_input(body["messages"], body.get("tools")), max(len(json.dumps(message)) // 4, 1)
    return {"id": f"chatcmpl-stub-{uuid.uuid4().hex[:12]}", "object": "chat.completion", "created": 0, "model": body["model"],
            "choices": [{"index": 0, "message": message, "finish_reason": "tool_calls" if tools else "stop"}],
            "usage": {"prompt_tokens": prompt, "completion_tokens": out, "total_tokens": prompt + out}}


def create_app(*, latency_s: float = 0.0, **options) -> FastAPI:
    app = FastAPI(title="offline model stub", docs_url=None, redoc_url=None)

    @app.get("/v1/models")
    async def models() -> dict:
        return {"object": "list", "data": [{"id": MODEL, "object": "model", "created": 0, "owned_by": "aap"}]}

    @app.post("/v1/chat/completions")
    async def chat(body: dict) -> dict:
        await asyncio.sleep(latency_s)
        return completion(body, **options)

    return app
