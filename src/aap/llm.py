"""Client side of the model gateway contract (OpenAI Chat Completions, docs/design.md §5.4).

Only MODEL_GATEWAY_BASE_URL and the optional MODEL_GATEWAY_API_KEY are read, so the backend (this
repo's gateway, a customer LiteLLM, vLLM, ...) is swapped by configuration alone. Retries are left
to the Temporal activity retry policy; client errors that a retry can't fix are non-retryable.
"""

from __future__ import annotations

import asyncio
import os
import weakref

import openai
from temporalio.exceptions import ApplicationError

_clients: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, openai.AsyncOpenAI] = weakref.WeakKeyDictionary()


def _make_client() -> openai.AsyncOpenAI:
    return openai.AsyncOpenAI(base_url=os.environ["MODEL_GATEWAY_BASE_URL"],
                              api_key=os.environ.get("MODEL_GATEWAY_API_KEY") or "unused",
                              max_retries=0, timeout=180)


def client() -> openai.AsyncOpenAI:
    # One client (connection pool) per event loop.
    loop = asyncio.get_running_loop()
    if loop not in _clients:
        _clients[loop] = _make_client()
    return _clients[loop]


def add_usage(total: dict | None, usage: dict) -> dict:
    out = dict(total or {})
    for k, v in usage.items():
        out[k] = out.get(k, 0) + v
    return out


async def chat(alias: str, messages: list[dict], run_id: str, **kwargs) -> tuple[dict, dict]:
    """One chat completion; returns (assistant message as a plain dict, usage counters)."""
    try:
        resp = await client().chat.completions.create(model=alias, messages=messages,
                                                      extra_headers={"x-aap-run-id": run_id}, **kwargs)
    except openai.APIStatusError as e:
        if e.status_code == 402:
            raise ApplicationError(f"model budget exhausted: {e.message}", type="BudgetExhausted",
                                   non_retryable=True) from e
        if e.status_code in (400, 401, 403, 404, 422):
            raise ApplicationError(f"model gateway rejected the request ({e.status_code}): {e.message}",
                                   type=f"ModelHTTP{e.status_code}", non_retryable=True) from e
        raise
    m = resp.choices[0].message
    msg: dict = {"role": "assistant", "content": m.content}
    if m.tool_calls:
        msg["tool_calls"] = [{"id": tc.id, "type": "function",
                              "function": {"name": tc.function.name, "arguments": tc.function.arguments}}
                             for tc in m.tool_calls]
    u = resp.usage
    details = getattr(u, "prompt_tokens_details", None)
    usage = {"calls": 1, "prompt_tokens": u.prompt_tokens, "completion_tokens": u.completion_tokens,
             "cached_tokens": (getattr(details, "cached_tokens", 0) or 0) if details else 0}
    return msg, usage
