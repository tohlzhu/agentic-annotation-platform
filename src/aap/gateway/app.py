"""FastAPI app exposing an OpenAI-compatible /v1 surface over configured model aliases."""

from __future__ import annotations

import asyncio
import hmac
import os
import random
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from opentelemetry import propagate
from opentelemetry.context import Context
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from aap.gateway.config import AliasConfig, GatewayConfig
from aap.gateway.limits import Budget, BudgetExhausted, TokenBucket, estimate_split
from aap.gateway.mock import mock_completion
from aap.telemetry import tracer

REQUESTS = Counter("aap_gateway_requests_total", "Chat requests by alias and status", ["alias", "status"])
TOKENS = Counter("aap_gateway_tokens_total", "Billed tokens by alias and kind", ["alias", "kind"])
COST = Counter("aap_gateway_cost_usd_total", "Spend in USD by alias", ["alias"])
RETRIES = Counter("aap_gateway_upstream_retries_total", "Upstream retries", ["alias", "reason"])
LATENCY = Histogram(
    "aap_gateway_upstream_seconds", "Upstream latency", ["alias"],
    buckets=(0.5, 1, 2, 4, 8, 16, 32, 64, 128),
)
INFLIGHT = Gauge("aap_gateway_inflight", "In-flight upstream requests", ["alias"])
SPENT = Gauge("aap_gateway_budget_spent_usd", "Cumulative spend in USD")

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def _error(status: int, kind: str, message: str) -> JSONResponse:
    return JSONResponse({"error": {"type": kind, "message": message}}, status_code=status)


def _retry_delay(resp: httpx.Response | None, attempt: int) -> float:
    if resp is not None:
        for name, scale in (("retry-after-ms", 1000), ("retry-after", 1)):
            try:
                return min(max(float(resp.headers.get(name, "")) / scale, 0.0), 60.0)
            except ValueError:
                pass  # absent, or an HTTP date
    return min(2**attempt + random.random(), 30.0)


def default_credential():
    """Entra credential: 'cli' (dev VM with az login) or 'default' (workload identity, managed identity)."""
    if os.environ.get("GATEWAY_AZURE_CREDENTIAL", "default") == "cli":
        from azure.identity.aio import AzureCliCredential

        return AzureCliCredential(subscription=os.environ.get("AZURE_SUBSCRIPTION_ID") or None)
    from azure.identity.aio import DefaultAzureCredential

    return DefaultAzureCredential()


@dataclass
class AliasRuntime:
    cfg: AliasConfig
    tpm: TokenBucket | None = None
    rpm: TokenBucket | None = None
    sem: asyncio.Semaphore = field(default_factory=lambda: asyncio.Semaphore(64))

    @classmethod
    def build(cls, cfg: AliasConfig) -> AliasRuntime:
        return cls(
            cfg=cfg,
            tpm=TokenBucket(cfg.limits.tpm) if cfg.limits.tpm else None,
            rpm=TokenBucket(cfg.limits.rpm) if cfg.limits.rpm else None,
            sem=asyncio.Semaphore(cfg.limits.max_concurrency),
        )

    @asynccontextmanager
    async def slot(self, alias: str):
        """One upstream attempt inside the alias's concurrency limit; backoff sleeps happen outside it."""
        async with self.sem:
            INFLIGHT.labels(alias).inc()
            start = time.monotonic()
            try:
                yield
            finally:
                LATENCY.labels(alias).observe(time.monotonic() - start)
                INFLIGHT.labels(alias).dec()

    def cost(self, usage: dict) -> float:
        p = self.cfg.price_per_mtok
        prompt = usage.get("prompt_tokens", 0)
        cached = (usage.get("prompt_tokens_details") or {}).get("cached_tokens") or 0
        out = usage.get("completion_tokens", 0)
        return ((prompt - cached) * p.input + cached * p.cached_input + out * p.output) / 1e6


class Gateway:
    def __init__(self, config: GatewayConfig, transport: httpx.AsyncBaseTransport | None = None, credential=None):
        self.config = config
        self.aliases = {name: AliasRuntime.build(cfg) for name, cfg in config.aliases.items()}
        self.budget = Budget(config.budget_usd, config.state_file)
        SPENT.set(self.budget.spent)
        # Per-alias semaphores bound upstream concurrency; httpx's default pool (100 connections) would cap it below that.
        self.http = httpx.AsyncClient(transport=transport, timeout=httpx.Timeout(180.0, connect=10.0),
                                      limits=httpx.Limits(max_connections=None, max_keepalive_connections=None))
        self._credential = credential
        self._token: tuple[str, float] | None = None
        self._token_lock = asyncio.Lock()

    async def _bearer(self) -> str:
        async with self._token_lock:
            if self._token is None or self._token[1] - time.time() < 300:
                if self._credential is None:
                    self._credential = default_credential()
                tok = await self._credential.get_token(self.config.entra_scope)
                self._token = (tok.token, float(tok.expires_on))
            return self._token[0]

    async def _headers(self, cfg: AliasConfig) -> dict[str, str]:
        if cfg.auth == "entra":
            return {"Authorization": f"Bearer {await self._bearer()}"}
        if cfg.auth == "api_key":
            key = os.environ.get(cfg.api_key_env or "", "")
            if not key:
                raise RuntimeError(f"api_key auth requires env var {cfg.api_key_env}")
            return {"Authorization": f"Bearer {key}"}
        return {}

    async def _upstream(self, rt: AliasRuntime, alias: str, body: dict) -> tuple[int, dict]:
        cfg = rt.cfg
        if cfg.backend == "mock":
            if random.random() < float(cfg.mock.get("error_rate", 0)):
                # Injected rate limit, returned to the caller so client-side (activity) retries are exercised.
                return 429, {"error": {"type": "rate_limit_exceeded", "message": "injected by mock backend"}}
            async with rt.slot(alias):
                return 200, await mock_completion(body, cfg.model, cfg.mock)
        url = cfg.base_url.rstrip("/") + "/chat/completions"
        resp: httpx.Response | None = None
        for attempt in range(self.config.max_retries + 1):
            try:
                headers = await self._headers(cfg)
                async with rt.slot(alias):
                    resp = await self.http.post(url, json=body, headers=headers,
                                                timeout=httpx.Timeout(cfg.timeout_s, connect=10.0))
            except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
                # The request never reached the model, so a retry cannot double-bill.
                if attempt == self.config.max_retries:
                    return 502, {"error": {"type": "upstream_unreachable", "message": str(exc)}}
                RETRIES.labels(alias, "connect").inc()
                await asyncio.sleep(_retry_delay(None, attempt))
                continue
            except httpx.TimeoutException as exc:
                # The upstream may already have accepted (and billed) the request; let the caller decide.
                return 504, {"error": {"type": "upstream_timeout", "message": str(exc)}}
            if resp.status_code in RETRYABLE_STATUS and attempt < self.config.max_retries:
                RETRIES.labels(alias, str(resp.status_code)).inc()
                await asyncio.sleep(_retry_delay(resp, attempt))
                continue
            break
        try:
            payload = resp.json()
        except ValueError:
            payload = {"error": {"type": "upstream_error", "message": resp.text[:500]}}
        return resp.status_code, payload

    async def chat(self, body: dict, run_id: str | None, context: Context | None = None) -> JSONResponse:
        alias = body.get("model")
        rt = self.aliases.get(alias)
        if rt is None:
            return _error(404, "model_not_found", f"unknown model alias {alias!r}; see GET /v1/models")
        if body.get("stream"):
            return _error(400, "invalid_request_error", "streaming is not supported by this gateway")
        if not isinstance(body.get("messages"), list):
            return _error(400, "invalid_request_error", "messages must be a list")

        est_in, est_out = estimate_split(body)
        estimate = est_in + est_out
        reserved = rt.cost({"prompt_tokens": est_in, "completion_tokens": est_out})
        try:
            self.budget.reserve(reserved)
        except BudgetExhausted as exc:
            REQUESTS.labels(alias, "402").inc()
            return _error(402, "budget_exhausted", str(exc))
        cost = 0.0
        try:
            if rt.rpm:
                await rt.rpm.acquire(1)
            if rt.tpm:
                await rt.tpm.acquire(estimate)
            upstream_body = {**body, "model": rt.cfg.model}
            with tracer("aap.gateway").start_as_current_span(f"chat {alias}", context=context) as span:
                span.set_attribute("gen_ai.request.model", rt.cfg.model)
                span.set_attribute("aap.model_alias", alias)
                if run_id:
                    span.set_attribute("aap.run_id", run_id)
                status, payload = await self._upstream(rt, alias, upstream_body)
                REQUESTS.labels(alias, str(status)).inc()
                span.set_attribute("http.response.status_code", status)
                usage = payload.get("usage") if status == 200 else None
                headers = {}
                if usage:
                    cost = rt.cost(usage)
                    cached = (usage.get("prompt_tokens_details") or {}).get("cached_tokens") or 0
                    TOKENS.labels(alias, "input").inc(usage.get("prompt_tokens", 0) - cached)
                    TOKENS.labels(alias, "cached_input").inc(cached)
                    TOKENS.labels(alias, "output").inc(usage.get("completion_tokens", 0))
                    COST.labels(alias).inc(cost)
                    if rt.tpm:
                        rt.tpm.correct(usage.get("total_tokens", 0) - estimate)
                    span.set_attribute("gen_ai.usage.input_tokens", usage.get("prompt_tokens", 0))
                    span.set_attribute("gen_ai.usage.output_tokens", usage.get("completion_tokens", 0))
                    span.set_attribute("aap.cost_usd", cost)
                    headers["x-aap-cost-usd"] = f"{cost:.8f}"
                    payload["model"] = alias
                elif rt.tpm and status != 429:
                    # Not billed; but after an upstream 429 the tokens stay spent, which slows the next callers.
                    rt.tpm.correct(-estimate)
        finally:
            self.budget.settle(reserved, cost)
            SPENT.set(self.budget.spent)
        return JSONResponse(payload, status_code=status, headers=headers)

    async def close(self) -> None:
        self.budget.flush()
        await self.http.aclose()
        if self._credential is not None and hasattr(self._credential, "close"):
            await self._credential.close()


def create_app(config: GatewayConfig, transport: httpx.AsyncBaseTransport | None = None, credential=None) -> FastAPI:
    gw = Gateway(config, transport=transport, credential=credential)
    api_keys = [k.strip().encode() for k in os.environ.get("GATEWAY_API_KEYS", "").split(",") if k.strip()]

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        await gw.close()

    app = FastAPI(title="aap model gateway", lifespan=lifespan)
    app.state.gateway = gw

    def authorized(request: Request) -> bool:
        if not api_keys:
            return True
        scheme, _, supplied = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer":
            return False
        supplied_b = supplied.strip().encode()
        return any(hmac.compare_digest(supplied_b, k) for k in api_keys)

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/v1/models")
    async def models(request: Request):
        if not authorized(request):
            return _error(401, "unauthorized", "invalid gateway api key")
        return {"object": "list", "data": [{"id": a, "object": "model", "owned_by": "aap"} for a in gw.aliases]}

    @app.get("/v1/budget")
    async def budget(request: Request):
        if not authorized(request):
            return _error(401, "unauthorized", "invalid gateway api key")
        return {"spent_usd": round(gw.budget.spent, 6), "reserved_usd": round(gw.budget.reserved, 6),
                "limit_usd": gw.budget.limit, "remaining_usd": gw.budget.remaining}

    @app.post("/v1/chat/completions")
    async def chat(request: Request):
        if not authorized(request):
            return _error(401, "unauthorized", "invalid gateway api key")
        try:
            body = await request.json()
        except ValueError:
            return _error(400, "invalid_request_error", "request body must be JSON")
        if not isinstance(body, dict):
            return _error(400, "invalid_request_error", "request body must be a JSON object")
        # The caller's traceparent: this request's span joins the agent run's trace.
        return await gw.chat(body, request.headers.get("x-aap-run-id"), propagate.extract(request.headers))

    return app
