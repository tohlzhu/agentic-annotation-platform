"""Model client: OpenAI Chat Completions against a LiteLLM proxy (docs/design.md §5.4).

LITELLM_BASE_URL (default http://127.0.0.1:4000/v1) and LITELLM_API_KEY are all it needs. Model names are
the proxy's `model_name`s; upstream credentials, rate limits and routing are the proxy's business. LiteLLM
does not price every deployment, so cost is computed here from AAP_PRICE_PER_MTOK (input,cached,output).

Retries are left to Temporal (RETRY). While the proxy is unreachable nothing is sent or billed, so a call waits
for about an hour; a call that reached the proxy MAX_TRIES times without an answer fails its task. Every call
made inside an activity keeps a small journal, calls/{trace_id}/{activity_id}.json, which survives the worker:
- a retry of a call whose answer was already received returns that answer instead of paying again (the
  worker died, or Temporal was unreachable, before the activity result was recorded);
- an attempt that was sent but never answered is counted as `unknown`: it may have been billed.
`close_run` sums and deletes the journal when the task's result is committed. The W3C `traceparent` header
carries the caller's trace to the proxy.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
import weakref
from datetime import timedelta

import httpx2
import openai
from opentelemetry import propagate
from temporalio import activity
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

from aap import storage, telemetry

log = logging.getLogger(__name__)

DEFAULT_BASE_URL = "http://127.0.0.1:4000/v1"
# USD per million tokens (input, cached input, output); DeepSeek-V4.1-Flash list price checked 2026-12.
DEFAULT_PRICE = "0.30,0.006,1.20"
JUDGE_TOKENS = 4096   # output limit of a judge call; reasoning counts against it
MAX_TRIES = 8
RETRY = RetryPolicy(initial_interval=timedelta(seconds=2), maximum_interval=timedelta(seconds=60), maximum_attempts=65,
                    non_retryable_error_types=["KeyError", "TypeError", "ValueError"])   # a bug stays one
IMAGE_TOKENS = 300   # rough size of one attached frame, for limits checked before the call

_clients: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, openai.AsyncOpenAI] = weakref.WeakKeyDictionary()


def _make_client() -> openai.AsyncOpenAI:
    key = os.environ.get("LITELLM_API_KEY")
    if not key:
        raise ApplicationError("Set LITELLM_API_KEY to the key of the LiteLLM proxy", type="ModelNotConfigured",
                               non_retryable=True)
    # Shorter than the 4-minute activity timeout, so a stuck call ends as a timeout we can account for.
    return openai.AsyncOpenAI(base_url=os.environ.get("LITELLM_BASE_URL") or DEFAULT_BASE_URL, api_key=key,
                              max_retries=0, timeout=openai.Timeout(225, connect=10))


def client() -> openai.AsyncOpenAI:
    # One client (connection pool) per event loop.
    loop = asyncio.get_running_loop()
    if loop not in _clients:
        _clients[loop] = _make_client()
    return _clients[loop]


def add_usage(total: dict | None, usage: dict) -> dict:
    out = dict(total or {})
    for k, v in usage.items():
        if not k.startswith("_"):
            out[k] = out.get(k, 0) + v
    return out


def price() -> dict:
    values = [float(x) for x in (os.environ.get("AAP_PRICE_PER_MTOK") or DEFAULT_PRICE).split(",")]
    if len(values) != 3 or min(values) < 0:
        raise ValueError("AAP_PRICE_PER_MTOK needs three non-negative numbers: input,cached,output")
    return dict(zip(("input", "cached", "output"), values))


def cost(prompt: int, completion: int, cached: int = 0) -> float:
    p = price()
    return ((prompt - cached) * p["input"] + cached * p["cached"] + completion * p["output"]) / 1e6


def task_ceiling(recipe: dict) -> float:
    """Most one task can cost under its recipe limits: the agent's tokens plus one judge call."""
    b = recipe["budget"]
    turns = b["max_steps"] + b["retry_extra_steps"]
    judge_input = 4096 + recipe["acceptance"]["judge_max_images"] * IMAGE_TOKENS
    return cost(b["max_input_tokens"] + judge_input, turns * b["max_output_tokens"] + JUDGE_TOKENS)


def estimate_input(messages: list[dict], tools: list[dict] | None = None) -> int:
    """Rough prompt size in tokens: characters / 3 plus a flat amount per image."""
    chars, images = len(json.dumps(tools or [])), 0
    for m in messages:
        content = m.get("content")
        if isinstance(content, str):
            chars += len(content)
        for part in content if isinstance(content, list) else []:
            if part.get("type") == "image_url":
                images += 1
            else:
                chars += len(part.get("text") or "")
        for call in m.get("tool_calls") or []:
            chars += len(call["function"]["arguments"] or "")
    return chars // 3 + images * IMAGE_TOKENS


async def heartbeat_while(coro, every_s: float = 10.0):
    """Heartbeat every `every_s` while `coro` runs, so the activity's heartbeat timeout can be much shorter than
    a model call. Work that finishes sooner sends no heartbeat and adds no load on Temporal."""
    task = asyncio.ensure_future(coro)
    try:
        while not (await asyncio.wait({task}, timeout=every_s))[0]:
            activity.heartbeat()
        return task.result()
    finally:
        task.cancel()


class _Journal:
    """What is known about one logical call across its activity attempts."""

    def __init__(self, info: activity.Info | None):
        self.uri = info and storage.uri("calls", telemetry.trace_id(info.workflow_id, info.workflow_run_id),
                                        info.activity_id + ".json")
        self.data: dict = {"tries": 0, "unknown": 0, "unknown_usd": 0.0}
        self.retry = bool(info and info.attempt > 1)

    async def load(self) -> dict | None:
        """The answer an earlier attempt received, if any."""
        if self.retry:
            try:
                self.data = json.loads(await asyncio.to_thread(storage.read_bytes, self.uri))
            except FileNotFoundError:
                pass
        return self.data.get("answer")

    async def save(self, **changes) -> None:
        self.data = {**self.data, **changes}
        if self.uri:
            await asyncio.to_thread(storage.write_bytes, self.uri, json.dumps(self.data).encode())


def close_run(trace_id: str, *, delete: bool = False) -> dict:
    """Attempts of a finished run that may have been billed without an answer; optionally drop the journal."""
    folder = storage.uri("calls", storage.check_id(trace_id, "trace id"))
    entries = [json.loads(storage.read_bytes(f"{folder}/{name}")) for name in storage.listdir(folder)
               if name.endswith(".json")]
    if delete and entries:
        fs, path = storage.fs_and_path(folder)
        fs.rm(path, recursive=True)
    return {"unknown_calls": sum(e["unknown"] for e in entries),
            "unknown_usd": round(sum(e["unknown_usd"] for e in entries), 8)}


def _rejection(e: openai.APIStatusError, last: bool) -> ApplicationError:
    body = e.body if isinstance(e.body, dict) else {}
    if e.status_code == 402 or body.get("type") == "budget_exceeded":
        return ApplicationError(f"model budget exhausted: {e.message}", type="BudgetExhausted", non_retryable=True)
    if e.status_code in (400, 401, 403, 404, 422):
        return ApplicationError(f"LiteLLM rejected the request ({e.status_code}): {e.message}",
                                type=f"ModelHTTP{e.status_code}", non_retryable=True)
    delay = None
    try:
        delay = timedelta(seconds=min(max(float(e.response.headers["retry-after"]), 0), 120))
    except (KeyError, ValueError):
        pass  # absent, or an HTTP date: the retry policy's backoff applies
    return ApplicationError(f"LiteLLM answered {e.status_code}: {e.message}", type=f"ModelHTTP{e.status_code}",
                            next_retry_delay=delay, non_retryable=last)


async def chat(model: str, messages: list[dict], run_id: str, **kwargs) -> tuple[dict, dict]:
    """One chat completion; returns (assistant message as a plain dict, usage counters)."""
    journal = _Journal(activity.info() if activity.in_activity() else None)
    if answer := await journal.load():
        details = {**answer["usage"]["_details"], "replayed": True}
        return answer["message"], {**answer["usage"], "_details": details}
    before = journal.data
    if before["tries"] >= MAX_TRIES:   # the worker died every time
        raise ApplicationError("no answer from LiteLLM", type="ModelNoAnswer", non_retryable=True)
    sent = {**before, "tries": before["tries"] + 1}
    last = sent["tries"] >= MAX_TRIES
    ceiling = cost(estimate_input(messages, kwargs.get("tools")), kwargs.get("max_tokens") or 1024)
    api = client()
    # Written before sending: a worker that dies during the call leaves the attempt on record.
    await journal.save(**{**sent, "unknown": before["unknown"] + 1, "unknown_usd": before["unknown_usd"] + ceiling})
    headers = {"x-aap-run-id": run_id}
    propagate.inject(headers)
    started = time.time()
    # `from None` below: with the SDK's traceback attached the failure is too big for Temporal to show.
    try:
        resp = await api.chat.completions.create(model=model, messages=messages, extra_headers=headers, **kwargs)
    except openai.APIConnectionError as e:
        if isinstance(e.__cause__, (httpx2.ConnectError, httpx2.ConnectTimeout)):
            await journal.save(**before)   # nothing was sent
            raise ApplicationError(f"LiteLLM is unreachable: {e.__cause__}", type="ModelUnreachable") from None
        raise ApplicationError(f"no answer from LiteLLM, the call may have been billed: {e.__cause__ or e}",
                               type="ModelNoAnswer", non_retryable=last) from None
    except openai.APIStatusError as e:
        if e.status_code not in (408, 504):   # a timeout behind the proxy may still have been billed
            await journal.save(**sent)
        raise _rejection(e, last) from None
    if not resp.choices or resp.usage is None:
        missing = "usage" if resp.choices else "choices"
        raise ApplicationError(f"LiteLLM returned no {missing} for {model}", type="IncompleteCompletion",
                               non_retryable=bool(resp.choices))   # without usage every retry would be unaccounted
    m, u = resp.choices[0].message, resp.usage
    msg: dict = {"role": "assistant", "content": m.content}
    if m.tool_calls:
        msg["tool_calls"] = [{"id": tc.id, "type": "function",
                              "function": {"name": tc.function.name, "arguments": tc.function.arguments}}
                             for tc in m.tool_calls]
    cached = (u.prompt_tokens_details.cached_tokens or 0) if u.prompt_tokens_details else 0
    usage = {"calls": 1, "prompt_tokens": u.prompt_tokens, "completion_tokens": u.completion_tokens,
             "cached_tokens": cached}
    usage["_details"] = {
        "request_id": hashlib.sha256(f"{run_id}/{journal.uri or started}".encode()).hexdigest()[:32],
        "provider_id": resp.id, "model": resp.model, "started_at": started, "finished_at": time.time(),
        "cost_usd": cost(u.prompt_tokens, u.completion_tokens, cached),
        # Shown to the person who follows or takes over the task; never sent back to the model.
        "reasoning": ((m.model_extra or {}).get("reasoning_content") or m.content or "")[:800],
    }
    try:
        await journal.save(**sent, answer={"message": msg, "usage": usage})
    except Exception:
        log.warning("cannot save the answer in the call journal %s", journal.uri, exc_info=True)  # still valid
    return msg, usage
