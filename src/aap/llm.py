"""Client side of the model gateway contract (OpenAI Chat Completions, docs/design.md §5.4).

Only MODEL_GATEWAY_BASE_URL and the optional MODEL_GATEWAY_API_KEY are read, so the backend (this
repo's gateway, a customer LiteLLM, vLLM, ...) is swapped by configuration alone. Retries are left
to the Temporal activity retry policy; client errors that a retry can't fix are non-retryable. The W3C
`traceparent` header carries the caller's trace to the gateway.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import weakref

import openai
from opentelemetry import propagate
from temporalio import activity
from temporalio.exceptions import ApplicationError

log = logging.getLogger(__name__)

_clients: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, openai.AsyncOpenAI] = weakref.WeakKeyDictionary()


def _make_client() -> openai.AsyncOpenAI:
    # Longer than the gateway's upstream timeout (180 s), so time queued at the gateway does not cut off an
    # answer that is on its way; shorter than the 4-minute call_model activity timeout.
    return openai.AsyncOpenAI(base_url=os.environ["MODEL_GATEWAY_BASE_URL"],
                              api_key=os.environ.get("MODEL_GATEWAY_API_KEY") or "unused",
                              max_retries=0, timeout=225)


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


async def chat(alias: str, messages: list[dict], run_id: str, **kwargs) -> tuple[dict, dict]:
    """One chat completion; returns (assistant message as a plain dict, usage counters)."""
    headers = {"x-aap-run-id": run_id}
    if activity.in_activity():
        call = f"{run_id}/{activity.info().activity_id}"
        headers["x-aap-call"] = hashlib.sha256(call.encode()).hexdigest()
    for field in ("batch","limit","model"):
        value = kwargs.pop("aap_"+field,None)
        if value is not None:
            headers["x-aap-"+field] = str(value)
    propagate.inject(headers)
    try:
        resp = await client().chat.completions.create(model=alias, messages=messages, extra_headers=headers,
                                                      **kwargs)
    except (openai.APITimeoutError,openai.APIConnectionError) as e:
        raise ApplicationError("Verify request status before replay",type="UsageUnknown",non_retryable=True) from e
    except openai.APIStatusError as e:
        if e.status_code in (409,504):
            raise ApplicationError("Upstream settlement required",type="UsageUnknown",non_retryable=True) from e
        if e.status_code == 402:
            raise ApplicationError(f"model budget exhausted: {e.message}", type="BudgetExhausted",
                                   non_retryable=True) from e
        if e.status_code in (400, 401, 403, 404, 422):
            raise ApplicationError(f"model gateway rejected the request ({e.status_code}): {e.message}",
                                   type=f"ModelHTTP{e.status_code}", non_retryable=True) from e
        raise
    if not resp.choices:
        raise ApplicationError(f"model gateway returned no choices for {alias}", type="EmptyCompletion")
    m = resp.choices[0].message
    msg: dict = {"role": "assistant", "content": m.content}
    if m.tool_calls:
        msg["tool_calls"] = [{"id": tc.id, "type": "function",
                              "function": {"name": tc.function.name, "arguments": tc.function.arguments}}
                             for tc in m.tool_calls]
    u = resp.usage
    if u is None:
        log.warning("model gateway returned no usage for %s (run %s); settlement pending", alias, run_id)
    details = getattr(u, "prompt_tokens_details", None)
    usage = {"calls": 1, "prompt_tokens": getattr(u, "prompt_tokens", 0) or 0,
             "completion_tokens": getattr(u, "completion_tokens", 0) or 0,
             "cached_tokens": (getattr(details, "cached_tokens", 0) or 0) if details else 0}
    usage["_details"] = {**(getattr(resp,"aap_meter",None) or {}), "provider_id":resp.id}
    if not u or u.prompt_tokens is None or u.completion_tokens is None:
        usage["unknown"] = 1
    return msg, usage
