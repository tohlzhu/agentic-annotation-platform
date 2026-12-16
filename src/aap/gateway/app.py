"""FastAPI app exposing an OpenAI-compatible /v1 surface over configured model aliases."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import math
import os
import random
import time
import uuid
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

RETRYABLE_STATUS = {429, 500, 502, 503}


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
        self.batches = {}
        self.demo_429 = set()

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
            except httpx.TransportError as exc:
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

    async def chat(self, body: dict, run_id: str | None, context: Context | None = None, headers_in=None) -> JSONResponse:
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
        if est_out < 0:
            return _error(400,"invalid_limit","Negative output limit")
        h = headers_in or {}
        if h.get("x-aap-model") and h["x-aap-model"] != rt.cfg.model:
            return _error(422,"model_changed","Model deployment changed after submission")
        # Price a conservative input allowance separately from TPM pacing.
        reserved = rt.cost({"prompt_tokens": max(1024,est_in*3 + 128), "completion_tokens":est_out})
        request_id = h.get("x-aap-call") or uuid.uuid4().hex
        # Persist only billing metadata. A completed request cannot be repeated after a worker loss.
        ledger = None
        if self.budget.state_file:
            account = hashlib.sha256((h.get("x-aap-batch") or "").encode()).hexdigest()
            ledger = self.budget.state_file.parent/"charges"/account/(hashlib.sha256(request_id.encode()).hexdigest()+".json")
            if ledger.exists() or ledger.with_suffix(".tmp").exists():
                return _error(409,"settlement_required","Prior call recorded. Verify before another attempt")
        budgets = [self.budget]
        batch = h.get("x-aap-batch")
        if batch and h.get("x-aap-limit"):
            try:
                cap = float(h["x-aap-limit"])
                if not math.isfinite(cap) or cap <= 0:
                    raise ValueError
            except ValueError:
                return _error(400,"invalid_limit","Invalid batch budget")
            key = hashlib.sha256(batch.encode()).hexdigest()
            if key not in self.batches:
                file = self.budget.state_file
                self.batches[key] = Budget(cap,str(file.with_name(key+".json")) if file else None)
            self.batches[key].limit = cap
            budgets.append(self.batches[key])
        admitted = []
        try:
            for budget in budgets:
                budget.reserve(reserved, request_id)
                admitted.append(budget)
        except BudgetExhausted as exc:
            for budget in admitted:
                budget.settle(request_id,0)
            REQUESTS.labels(alias, "402").inc()
            if "awaiting settlement" in str(exc):
                return _error(409,"settlement_required",str(exc))
            return _error(402, "budget_exhausted", str(exc))
        cost, pending, status = 0.0, False, 0
        started = time.time()
        try:
            try:
                async with asyncio.timeout(200):
                    if rt.rpm:
                        await rt.rpm.acquire(1)
                    if rt.tpm:
                        await rt.tpm.acquire(estimate)
            except TimeoutError:
                return _error(429,"queue_timeout","Gateway queue deadline reached")
            upstream_body = {**body, "model": rt.cfg.model}
            with tracer("aap.gateway").start_as_current_span(f"chat {alias}", context=context) as span:
                span.set_attribute("gen_ai.request.model", rt.cfg.model)
                span.set_attribute("aap.model_alias", alias)
                if run_id:
                    span.set_attribute("aap.run_id", run_id)
                pending = True
                if rt.cfg.mock.get("one_429") and rt.cfg.backend=="mock" and batch not in self.demo_429:
                    self.demo_429.add(batch)
                    status,payload=429,{"error":{"message":"Demo rate limit"}}
                else:
                    try:
                        async with asyncio.timeout(205-(time.time()-started)):
                            status, payload = await self._upstream(rt, alias, upstream_body)
                    except TimeoutError:
                        status,payload=504,{"error":{"message":"Upstream deadline exceeded"}}
                REQUESTS.labels(alias, str(status)).inc()
                span.set_attribute("http.response.status_code", status)
                usage = payload.get("usage") if status == 200 else None
                headers = {}
                pending = status == 504 or (status == 200 and (not usage or
                           any(usage.get(k) is None for k in ("prompt_tokens","completion_tokens"))))
                if usage and not pending:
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
                    payload["aap_meter"] = {"model":rt.cfg.model, "backend":rt.cfg.backend,
                        "price":rt.cfg.price_per_mtok.model_dump(), "reserved_usd":reserved,
                        "cost_usd":0 if rt.cfg.backend=="mock" else cost, "simulation_usd":cost if rt.cfg.backend=="mock" else 0,
                        "request_id":request_id,"started_at":started,"finished_at":time.time()}
                    payload["model"] = alias
                elif rt.tpm and status != 429:
                    # Not billed; but after an upstream 429 the tokens stay spent, which slows the next callers.
                    rt.tpm.correct(-estimate)
        finally:
            if ledger and (pending or status==200):
                ledger.parent.mkdir(parents=True,exist_ok=True)
                # Write first. A crash before settlement leaves the reservation intact for reconciliation.
                tmp = ledger.with_suffix(".tmp")
                with tmp.open("x") as f:
                    json.dump({"request_id":request_id,"alias":alias,"model":rt.cfg.model,"backend":rt.cfg.backend,
                               "batch":batch,"started_at":started,"finished_at":time.time(),"status":status,
                               "pending":pending,"reserved_usd":reserved,"metered_usd":None if pending else cost},f)
                os.replace(tmp,ledger)
            if not pending:
                for budget in admitted:
                    budget.settle(request_id, cost)
            SPENT.set(self.budget.spent)
        if any(b.limit is not None and b.spent > b.limit for b in admitted):
            return _error(409,"usage_overrun","Actual usage exceeded reservation. Reconcile before retrying")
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
        return {"object": "list", "data": [{"id": a, "object":"model", "owned_by":"aap", "deployment":rt.cfg.model,"backend":rt.cfg.backend, "price":rt.cfg.price_per_mtok.model_dump()} for a,rt in gw.aliases.items()]}

    @app.get("/v1/budget")
    async def budget(request: Request):
        if not authorized(request):
            return _error(401, "unauthorized", "invalid gateway api key")
        gw.budget.flush()
        return {"pending_count":len(gw.budget.pending),"overruns":gw.budget.overruns,
                "spent_usd": round(gw.budget.spent, 6), "reserved_usd": round(gw.budget.reserved, 6),
                "limit_usd": gw.budget.limit, "remaining_usd": gw.budget.remaining}

    @app.get("/v1/billing/{batch}")
    async def billing(batch:str,request:Request):
        if not authorized(request):
            return _error(401,"unauthorized","invalid gateway api key")
        if not gw.budget.state_file:
            return _error(409,"no_ledger","Durable state is required")
        account=hashlib.sha256(batch.encode()).hexdigest()
        directory=gw.budget.state_file.parent/"charges"/account
        def read_charges():
            return [json.loads(path.read_bytes()) for path in directory.glob("*.json")]
        events=await asyncio.to_thread(read_charges)
        return {"batch":batch,"events":events,"pending":sum(1 for e in events if e["pending"]),
                "cost_usd":sum(e["metered_usd"] or 0 for e in events if e["backend"]!="mock"),
                "simulation_usd":sum(e["metered_usd"] or 0 for e in events if e["backend"]=="mock")}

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
        return await gw.chat(body, request.headers.get("x-aap-run-id"), propagate.extract(request.headers),request.headers)

    return app
