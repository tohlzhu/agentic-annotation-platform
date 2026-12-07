"""The annotation agent: a LangGraph StateGraph executed durably by Temporal (temporalio-langgraph).

  START -> observe -> call_model -> call_tools -> call_model -> ... -> finalize -> END
                         ^                                              |
                         +---------- one schema repair turn ------------+

observe, call_model and call_tools run as Temporal activities: retried by their RetryPolicy, and
their results are recorded in the workflow history, so a crashed worker replays without repeating
model calls. Routing and finalize run in the workflow and must stay deterministic.

The state holds only text and storage URIs; call_model resolves image URIs to data URIs just for
the request, which keeps activity payloads far below Temporal's 2 MB limit.
"""

from __future__ import annotations

import asyncio
import base64
import json
import operator
import time
from datetime import timedelta
from functools import lru_cache
from string import Template
from typing import Annotated, TypedDict

from langgraph.graph import END, START, StateGraph
from temporalio import activity
from temporalio.common import RetryPolicy

from aap import llm, recipes, storage
from aap.tools import client as tools

SUBMIT = "submit_annotation"
GRAPH_NAME = "annotator"


class AgentState(TypedDict, total=False):
    task_id: str
    bag_id: str
    recipe_version: str
    duration_s: float
    max_steps: int                 # model turns allowed (recipe budget, extended on evaluator retry)
    messages: Annotated[list[dict], operator.add]   # OpenAI-format messages, images as storage URIs
    evidence: Annotated[list[dict], operator.add]   # everything the tools returned that can be cited
    tool_log: Annotated[list[dict], operator.add]   # {tool, ok, ms, phase} per tool call
    steps: int
    images: int
    usage: dict
    force_submit: bool
    retrying: bool                 # evaluator retry pass: only the step budget forces a submission
    repairs: int
    annotation: dict | None
    errors: list[str]
    status: str                    # submitted | invalid | repairing


def _run_id() -> str:
    info = activity.info()
    return f"{info.workflow_id}/{info.workflow_run_id}"


def _caption(item: dict) -> str:
    if item["kind"] == "bev":
        return f"LiDAR BEV t_s={item['t_s']} range={item['range_m']} m"
    return f"camera={item['camera']} t_s={item['t_s']}"


def _image_message(items: list[dict], note: str = "") -> dict:
    parts: list[dict] = []
    for it in items:
        parts += [{"type": "text", "text": _caption(it)}, {"type": "image_url", "image_url": {"url": it["uri"]}}]
    if note:
        parts.append({"type": "text", "text": note})
    return {"role": "user", "content": parts}


def _strip_uris(value, hidden: frozenset = frozenset()):
    """Tool results as shown to the model: URIs are runtime plumbing, not something to reason about.
    Images in `hidden` were not attached (image budget) and are marked so the model doesn't cite them."""
    if isinstance(value, dict):
        out = {k: _strip_uris(v, hidden) for k, v in value.items() if k != "uri"}
        if value.get("uri") in hidden:
            out["attached"] = False
        return out
    if isinstance(value, list):
        return [_strip_uris(v, hidden) for v in value]
    return value


def _evidence_of(name: str, result: dict) -> list[dict]:
    if name == "get_frames":
        return [{k: f[k] for k in ("kind", "camera", "t_s", "uri")} for f in result["frames"]]
    if name == "get_lidar_bev":
        return [{k: result[k] for k in ("kind", "t_s", "uri", "range_m")}]
    if name == "get_vehicle_signals":
        return [{"kind": "signal", "window_s": result["window_s"], "signals": sorted(result["series"])}]
    if name == "get_ego_trajectory":
        return [{"kind": "trajectory", "window_s": result["window_s"]}]
    return []


async def observe(state: AgentState) -> dict:
    """Bag overview plus the initial keyframes: the context of the first model turn."""
    recipe = recipes.get(state["recipe_version"])
    init = recipe["initial_frames"]
    bag_id = state["bag_id"]
    log = []
    async with tools.session() as s:
        t0 = time.monotonic()
        ok, overview = await tools.call(s, "get_bag_overview", {"bag_id": bag_id})
        if not ok:
            raise RuntimeError(f"get_bag_overview failed for {bag_id}: {overview}")
        log.append({"tool": "get_bag_overview", "ok": True, "ms": round((time.monotonic() - t0) * 1000),
                    "phase": "observe"})
        cams = overview["cameras"]
        cam = next((c for c in init["cameras"] if c in cams), cams[0] if cams else None)
        frames: dict = {"frames": []}
        if cam:
            t0 = time.monotonic()
            ok, frames = await tools.call(s, "get_frames", {"bag_id": bag_id, "camera": cam,
                                                            "max_frames": init["max_frames"],
                                                            "max_side": init["max_side"]})
            if not ok:
                raise RuntimeError(f"initial get_frames failed for {bag_id}: {frames}")
            log.append({"tool": "get_frames", "ok": True, "ms": round((time.monotonic() - t0) * 1000),
                        "phase": "observe"})
    evidence = _evidence_of("get_frames", frames)
    text = (f"Bag {bag_id}. Overview (from get_bag_overview):\n"
            f"{json.dumps(overview, separators=(',', ':'))}\n"
            + (f"Initial keyframes from camera {cam}:" if evidence else "This bag has no camera frames."))
    first = _image_message(evidence)
    first["content"].insert(0, {"type": "text", "text": text})
    return {
        "duration_s": overview["duration_s"],
        "max_steps": state.get("max_steps") or recipe["budget"]["max_steps"],
        "messages": [first],
        "evidence": evidence,
        "tool_log": log,
        "images": len(evidence),
    }


@lru_cache(maxsize=512)
def data_uri(target: str) -> str:
    return "data:image/jpeg;base64," + base64.b64encode(storage.read_bytes(target)).decode()


def _resolve_images(messages: list[dict]) -> list[dict]:
    out = []
    for m in messages:
        if isinstance(m.get("content"), list):
            parts = []
            for p in m["content"]:
                if p.get("type") == "image_url" and not p["image_url"]["url"].startswith("data:"):
                    p = {"type": "image_url", "image_url": {"url": data_uri(p["image_url"]["url"])}}
                parts.append(p)
            m = {**m, "content": parts}
        out.append(m)
    return out


def _submit_tool(recipe: dict) -> dict:
    return {"type": "function", "function": {
        "name": SUBMIT, "description": "Submit the final annotation for this bag (once).",
        "parameters": {k: v for k, v in recipe["schema"].items() if k not in ("$schema", "title")}}}


async def call_model(state: AgentState) -> dict:
    recipe = recipes.get(state["recipe_version"])
    budget = recipe["budget"]
    steps, usage = state.get("steps", 0), state.get("usage") or {}
    # A retry pass starts with the image and token budgets spent; its extra steps are the only limit.
    over_budget = not state.get("retrying") and (
        state.get("images", 0) >= budget["max_images"]
        or usage.get("prompt_tokens", 0) + usage.get("last_prompt_tokens", 0) >= budget["max_input_tokens"])
    force = state.get("force_submit", False) or steps + 1 >= state["max_steps"] or over_budget
    system = {"role": "system", "content": Template(recipe["prompt"]).safe_substitute(
        max_steps=state["max_steps"], max_images=budget["max_images"])}
    specs = await tools.specs(recipe["tools"])
    messages = await asyncio.to_thread(_resolve_images, state["messages"])
    msg, u = await llm.chat(
        recipe["model_alias"], [system, *messages], run_id=_run_id(),
        tools=[*specs, _submit_tool(recipe)],
        tool_choice={"type": "function", "function": {"name": SUBMIT}} if force else "required",
        max_tokens=budget["max_output_tokens"])
    total = llm.add_usage(usage, u)
    total["last_prompt_tokens"] = u["prompt_tokens"]
    return {"messages": [msg], "steps": steps + 1, "usage": total}


async def call_tools(state: AgentState) -> dict:
    recipe = recipes.get(state["recipe_version"])
    max_images = recipe["budget"]["max_images"]
    images = state.get("images", 0)
    replies, evidence, log, shown, hidden = [], [], [], [], 0
    async with tools.session() as s:
        for tc in state["messages"][-1].get("tool_calls", []):
            name, t0 = tc["function"]["name"], time.monotonic()
            if name not in recipe["tools"]:
                ok, result = False, f"unknown tool {name!r}"
            else:
                try:
                    args = json.loads(tc["function"]["arguments"] or "{}")
                except json.JSONDecodeError as e:
                    args = e
                if not isinstance(args, dict):
                    ok, result = False, "arguments must be a JSON object"
                else:
                    ok, result = await tools.call(s, name, {**args, "bag_id": state["bag_id"]})
            log.append({"tool": name, "ok": ok, "ms": round((time.monotonic() - t0) * 1000), "phase": "agent"})
            if ok:
                # Only what the model actually saw can be cited: images beyond the budget are not evidence.
                not_attached = set()
                for it in _evidence_of(name, result):
                    if "uri" not in it:
                        evidence.append(it)
                    elif images < max_images:
                        shown.append(it)
                        evidence.append(it)
                        images += 1
                    else:
                        not_attached.add(it["uri"])
                hidden += len(not_attached)
                content = json.dumps(_strip_uris(result, frozenset(not_attached)), separators=(",", ":"))
            else:
                content = f"ERROR: {result}"
            replies.append({"role": "tool", "tool_call_id": tc["id"], "content": content})
    if shown or hidden:
        note = (f"{hidden} more image(s) not attached (marked attached=false): image budget exhausted. "
                "They are not evidence and must not be cited.") if hidden else ""
        replies.append(_image_message(shown, note))
    return {"messages": replies, "evidence": evidence, "tool_log": log, "images": images}


def reply_to_calls(message: dict, submit_reply: str) -> list[dict]:
    """Tool messages answering every call of an assistant turn that ended with submit_annotation."""
    calls = message.get("tool_calls") or []
    if not calls:
        return [{"role": "user", "content": submit_reply}]
    return [{"role": "tool", "tool_call_id": c["id"],
             "content": submit_reply if c["function"]["name"] == SUBMIT
             else "not executed: submit_annotation was called in the same turn"} for c in calls]


def finalize(state: AgentState) -> dict:
    """Validate the submission (workflow side, deterministic); allow one repair turn."""
    recipe = recipes.get(state["recipe_version"])
    last = state["messages"][-1]
    submit = next((c for c in last.get("tool_calls") or [] if c["function"]["name"] == SUBMIT), None)
    annotation, errors = None, ["no submit_annotation call"]
    if submit is not None:
        try:
            annotation = json.loads(submit["function"]["arguments"])
        except json.JSONDecodeError as e:
            errors = [f"arguments are not valid JSON: {e}"]
        else:
            errors = recipes.validate_annotation(recipe, annotation, state["duration_s"])
    if not errors:
        return {"annotation": annotation, "status": "submitted", "errors": []}
    if state.get("repairs", 0) >= 1:
        return {"annotation": None, "status": "invalid", "errors": errors}
    feedback = ("submit_annotation was rejected: " + "; ".join(errors[:10])
                + ". Fix these problems and call submit_annotation again.")
    return {"messages": reply_to_calls(last, feedback), "repairs": state.get("repairs", 0) + 1,
            "force_submit": True, "status": "repairing", "errors": errors}


def _entry(state: AgentState) -> str:
    # A run that already has messages is an evaluator retry: continue the conversation.
    return "call_model" if state.get("messages") else "observe"


def _after_model(state: AgentState) -> str:
    calls = state["messages"][-1].get("tool_calls") or []
    if not calls or any(c["function"]["name"] == SUBMIT for c in calls):
        return "finalize"
    return "call_tools"


def _after_finalize(state: AgentState) -> str:
    return "call_model" if state["status"] == "repairing" else END


_TOOL_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_attempts=5)
# Rate limits and 5xx are retried with backoff; non-retryable errors (budget, 4xx) fail fast.
_MODEL_RETRY = RetryPolicy(initial_interval=timedelta(seconds=2), backoff_coefficient=2.0,
                           maximum_interval=timedelta(seconds=60), maximum_attempts=8)


def build_graph() -> StateGraph:
    g = StateGraph(AgentState)
    g.add_node("observe", observe, metadata={
        "execute_in": "activity", "start_to_close_timeout": timedelta(minutes=2), "retry_policy": _TOOL_RETRY})
    g.add_node("call_model", call_model, metadata={
        "execute_in": "activity", "start_to_close_timeout": timedelta(minutes=4), "retry_policy": _MODEL_RETRY})
    g.add_node("call_tools", call_tools, metadata={
        "execute_in": "activity", "start_to_close_timeout": timedelta(minutes=2), "retry_policy": _TOOL_RETRY})
    g.add_node("finalize", finalize, metadata={"execute_in": "workflow"})
    g.add_conditional_edges(START, _entry, ["observe", "call_model"])
    g.add_edge("observe", "call_model")
    g.add_conditional_edges("call_model", _after_model, ["call_tools", "finalize"])
    g.add_edge("call_tools", "call_model")
    g.add_conditional_edges("finalize", _after_finalize, ["call_model", END])
    return g
