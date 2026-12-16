"""Deterministic mock backend for load and failure testing without model spend."""

from __future__ import annotations

import asyncio
import json
import uuid

from aap.gateway.limits import estimate_split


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


def _tool_call(name: str, args: object) -> dict:
    return {
        "id": f"call_{uuid.uuid4().hex[:12]}",
        "type": "function",
        "function": {"name": name, "arguments": json.dumps(args)},
    }


async def mock_completion(body: dict, model: str, options: dict) -> dict:
    await asyncio.sleep(float(options.get("latency_s", 0.3)))
    tools = {t["function"]["name"]: t["function"] for t in body.get("tools") or []}
    tool_turns = sum(1 for m in body.get("messages", []) if m.get("role") == "tool")
    explore_steps = int(options.get("explore_steps", 1))
    final_tool = options.get("final_tool", "submit_annotation")
    forced = body.get("tool_choice")

    message: dict = {"role": "assistant", "content": None}
    if options.get("demo") and tools:
        from aap.demo import annotation_turn
        message["tool_calls"] = annotation_turn(body["messages"])
    elif isinstance(forced, dict) and forced.get("function", {}).get("name") in tools:
        name = forced["function"]["name"]
        message["tool_calls"] = [_tool_call(name, example_from_schema(tools[name].get("parameters", {})))]
    elif tools:
        explore = [n for n in tools if n != final_tool]
        if tool_turns < explore_steps and explore:
            name = explore[tool_turns % len(explore)]
        else:
            name = final_tool if final_tool in tools else next(iter(tools))
        message["tool_calls"] = [_tool_call(name, example_from_schema(tools[name].get("parameters", {})))]
    elif (body.get("response_format") or {}).get("type") == "json_schema":
        schema = body["response_format"]["json_schema"].get("schema", {})
        message["content"] = json.dumps(example_from_schema(schema))
    elif (body.get("response_format") or {}).get("type") == "json_object":
        message["content"] = json.dumps(options.get("json_response", {"mock": True}))
    else:
        message["content"] = "mock response"

    prompt_tokens = estimate_split(body)[0]
    completion_tokens = max(len(json.dumps(message)) // 4, 1)
    return {
        "id": f"chatcmpl-mock-{uuid.uuid4().hex[:12]}",
        "object": "chat.completion",
        "model": model,
        "choices": [
            {"index": 0, "message": message, "finish_reason": "tool_calls" if message.get("tool_calls") else "stop"}
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }
