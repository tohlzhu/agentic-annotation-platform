import asyncio
import contextlib
import json
import socket

import httpx
import pydantic
import pytest
import uvicorn
from conftest import SPANS

from aap import telemetry
from aap.gateway.app import create_app
from aap.gateway.config import GatewayConfig, expand_env, load_config
from aap.gateway.limits import Budget, estimate_tokens
from aap.gateway.mock import example_from_schema


class FakeToken:
    token = "fake-token"
    expires_on = 4102444800


class FakeCredential:
    def __init__(self):
        self.calls = 0

    async def get_token(self, scope):
        self.calls += 1
        assert scope == "https://cognitiveservices.azure.com/.default"
        return FakeToken()

    async def close(self):
        pass


def _config(**overrides) -> GatewayConfig:
    raw = {
        "aliases": {
            "annotator-vlm": {
                "backend": "azure_foundry",
                "base_url": "https://example.invalid/openai/v1/",
                "model": "real-model",
                "auth": "entra",
                "limits": {"tpm": 1_000_000, "rpm": 1000, "max_concurrency": 4},
                "price_per_mtok": {"input": 0.30, "cached_input": 0.006, "output": 1.20},
            },
            "mock-vlm": {"backend": "mock", "model": "mock", "mock": {"latency_s": 0}},
        },
        "max_retries": 3,
    }
    raw.update(overrides)
    return GatewayConfig.model_validate(raw)


def _ok(model="real-model", prompt=1000, cached=200, out=100):
    return {
        "id": "x",
        "model": model,
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}],
        "usage": {
            "prompt_tokens": prompt,
            "completion_tokens": out,
            "total_tokens": prompt + out,
            "prompt_tokens_details": {"cached_tokens": cached},
        },
    }


def _client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")


async def test_entra_auth_alias_rewrite_and_cost():
    seen = []

    def upstream(request: httpx.Request):
        seen.append(request)
        return httpx.Response(200, json=_ok())

    cred = FakeCredential()
    app = create_app(_config(), transport=httpx.MockTransport(upstream), credential=cred)
    async with _client(app) as c:
        body = {"model": "annotator-vlm", "messages": [{"role": "user", "content": "x"}]}
        r = await c.post("/v1/chat/completions", json=body)
        assert (await c.post("/v1/chat/completions", json=body)).status_code == 200
    assert r.status_code == 200
    assert r.json()["model"] == "annotator-vlm"
    assert cred.calls == 1  # the Entra token is cached until close to expiry
    req = seen[0]
    assert str(req.url) == "https://example.invalid/openai/v1/chat/completions"
    assert req.headers["authorization"] == "Bearer fake-token"
    assert json.loads(req.content)["model"] == "real-model"
    expected = (800 * 0.30 + 200 * 0.006 + 100 * 1.20) / 1e6
    assert float(r.headers["x-aap-cost-usd"]) == pytest.approx(expected)


async def test_retry_after_then_success(monkeypatch):
    delays = []

    async def fake_sleep(s):
        delays.append(s)

    monkeypatch.setattr("aap.gateway.app.asyncio.sleep", fake_sleep)
    responses = iter([httpx.Response(429, headers={"retry-after": "2"}, json={}), httpx.Response(200, json=_ok())])
    app = create_app(_config(), transport=httpx.MockTransport(lambda r: next(responses)), credential=FakeCredential())
    async with _client(app) as c:
        r = await c.post("/v1/chat/completions", json={"model": "annotator-vlm", "messages": []})
    assert r.status_code == 200
    assert delays == [2.0]


async def test_retries_are_capped(monkeypatch):
    calls = []

    async def fake_sleep(s):
        pass

    monkeypatch.setattr("aap.gateway.app.asyncio.sleep", fake_sleep)

    def upstream(request):
        calls.append(1)
        return httpx.Response(503, json={"error": {"message": "busy"}})

    app = create_app(_config(), transport=httpx.MockTransport(upstream), credential=FakeCredential())
    async with _client(app) as c:
        r = await c.post("/v1/chat/completions", json={"model": "annotator-vlm", "messages": []})
    assert r.status_code == 503
    assert len(calls) == 4  # initial + 3 retries


async def test_read_timeout_is_not_retried():
    calls = []

    def upstream(request):
        calls.append(1)
        raise httpx.ReadTimeout("slow", request=request)

    app = create_app(_config(), transport=httpx.MockTransport(upstream), credential=FakeCredential())
    async with _client(app) as c:
        r = await c.post("/v1/chat/completions", json={"model": "annotator-vlm", "messages": []})
    assert r.status_code == 504
    assert r.json()["error"]["type"] == "upstream_timeout"
    assert len(calls) == 1


async def test_upstream_concurrency_is_bounded_by_alias_not_connection_pool():
    # Real loopback upstream: the connection pool only matters on a real transport.
    n, active, peak, release = 120, 0, 0, asyncio.Event()

    async def upstream(scope, receive, send):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active >= n:
            release.set()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(release.wait(), 2)
        active -= 1
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"application/json")]})
        await send({"type": "http.response.body", "body": json.dumps(_ok()).encode()})

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(upstream, lifespan="off", log_level="warning"))
    task = asyncio.create_task(server.serve(sockets=[sock]))
    while not server.started:
        await asyncio.sleep(0.01)
    cfg = _config()
    alias = cfg.aliases["annotator-vlm"]
    alias.backend, alias.auth = "openai_compatible", "none"
    alias.base_url = f"http://127.0.0.1:{sock.getsockname()[1]}/v1"
    alias.limits.max_concurrency = n
    try:
        async with _client(create_app(cfg)) as c:
            body = {"model": "annotator-vlm", "messages": []}
            rs = await asyncio.gather(*(c.post("/v1/chat/completions", json=body) for _ in range(n)))
    finally:
        server.should_exit = True
        await task
    assert all(r.status_code == 200 for r in rs)
    assert peak == n


async def test_budget_gate_blocks_after_limit(tmp_path):
    # Each request reserves its worst case (here 1000 output tokens = $0.0012) before it is sent.
    state = tmp_path / "spend.json"
    app = create_app(
        _config(budget_usd=0.002, state_file=str(state)),
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json=_ok(prompt=1000, cached=0, out=1000))),
        credential=FakeCredential(),
    )
    async with _client(app) as c:
        body = {"model": "annotator-vlm", "messages": [], "max_tokens": 1000}
        assert (await c.post("/v1/chat/completions", json=body)).status_code == 200
        r = await c.post("/v1/chat/completions", json=body)
        assert r.status_code == 402
        assert r.json()["error"]["type"] == "budget_exhausted"
        b = (await c.get("/v1/budget")).json()
        assert b["reserved_usd"] == 0 and b["remaining_usd"] == pytest.approx(0.0005)
    app.state.gateway.budget.flush()
    assert Budget(0.002, str(state)).spent == pytest.approx(0.0015)


async def test_budget_reservation_bounds_concurrent_requests():
    async def upstream(request):
        await asyncio.sleep(0.05)
        return httpx.Response(200, json=_ok(prompt=10, cached=0, out=10))

    app = create_app(_config(budget_usd=0.002), transport=httpx.MockTransport(upstream), credential=FakeCredential())
    async with _client(app) as c:
        body = {"model": "annotator-vlm", "messages": [], "max_tokens": 1000}
        rs = await asyncio.gather(*(c.post("/v1/chat/completions", json=body) for _ in range(3)))
    # Only one $0.0012 worst case fits under $0.002 at a time, although each call is billed far less.
    assert sorted(r.status_code for r in rs) == [200, 402, 402]
    assert app.state.gateway.budget.reserved == 0


async def test_rate_limited_tokens_are_not_refunded(monkeypatch):
    async def fake_sleep(s):
        pass

    monkeypatch.setattr("aap.gateway.app.asyncio.sleep", fake_sleep)
    cfg = _config()
    cfg.aliases["annotator-vlm"].limits.tpm = 60_000
    app = create_app(cfg, transport=httpx.MockTransport(lambda r: httpx.Response(429, json={})),
                     credential=FakeCredential())
    async with _client(app) as c:
        r = await c.post("/v1/chat/completions", json={"model": "annotator-vlm", "messages": []})
    assert r.status_code == 429
    bucket = app.state.gateway.aliases["annotator-vlm"].tpm
    assert bucket.tokens < bucket.capacity - 900  # the 1024-token estimate stays charged


async def test_backoff_does_not_hold_a_concurrency_slot():
    calls = {"slow": 0}

    def upstream(request):
        if json.loads(request.content)["messages"] == ["slow"] and calls["slow"] == 0:
            calls["slow"] += 1
            return httpx.Response(429, headers={"retry-after": "0.3"}, json={})
        return httpx.Response(200, json=_ok())

    cfg = _config()
    cfg.aliases["annotator-vlm"].limits.max_concurrency = 1
    app = create_app(cfg, transport=httpx.MockTransport(upstream), credential=FakeCredential())
    done = []

    async def post(c, tag, delay):
        await asyncio.sleep(delay)
        r = await c.post("/v1/chat/completions", json={"model": "annotator-vlm", "messages": [tag]})
        done.append((tag, r.status_code))

    async with _client(app) as c:
        await asyncio.gather(post(c, "slow", 0), post(c, "fast", 0.05))
    assert done == [("fast", 200), ("slow", 200)]


async def test_retry_after_ms_is_parsed_safely(monkeypatch):
    delays = []

    async def fake_sleep(s):
        delays.append(s)

    monkeypatch.setattr("aap.gateway.app.asyncio.sleep", fake_sleep)
    responses = iter([httpx.Response(429, headers={"retry-after-ms": "soon", "retry-after": "1"}, json={}),
                      httpx.Response(429, headers={"retry-after-ms": "1500"}, json={}),
                      httpx.Response(200, json=_ok())])
    app = create_app(_config(), transport=httpx.MockTransport(lambda r: next(responses)), credential=FakeCredential())
    async with _client(app) as c:
        r = await c.post("/v1/chat/completions", json={"model": "annotator-vlm", "messages": []})
    assert r.status_code == 200
    assert delays == [1.0, 1.5]


async def test_malformed_bodies_are_rejected():
    app = create_app(_config(), credential=FakeCredential())
    async with _client(app) as c:
        assert (await c.post("/v1/chat/completions", json=[1, 2])).status_code == 400
        r = await c.post("/v1/chat/completions", json={"model": "mock-vlm", "messages": "hi"})
        assert r.status_code == 400
        msgs = [{"role": "assistant", "content": None,
                 "tool_calls": [{"id": "a", "type": "function", "function": {"name": "f", "arguments": None}}]}]
        assert (await c.post("/v1/chat/completions", json={"model": "mock-vlm", "messages": msgs})).status_code == 200


async def test_traceparent_continues_the_callers_trace():
    SPANS.clear()
    headers = {}
    from opentelemetry import propagate

    propagate.inject(headers, context=telemetry.run_context("bag/v/t", "run-1"))
    app = create_app(_config(), credential=FakeCredential())
    async with _client(app) as c:
        r = await c.post("/v1/chat/completions", json={"model": "mock-vlm", "messages": []}, headers=headers)
    assert r.status_code == 200
    span = next(s for s in SPANS.get_finished_spans() if s.name == "chat mock-vlm")
    assert format(span.context.trace_id, "032x") == telemetry.trace_id("bag/v/t", "run-1")


async def test_unknown_alias_and_stream_rejected():
    app = create_app(_config(), credential=FakeCredential())
    async with _client(app) as c:
        assert (await c.post("/v1/chat/completions", json={"model": "nope", "messages": []})).status_code == 404
        r = await c.post("/v1/chat/completions", json={"model": "mock-vlm", "messages": [], "stream": True})
        assert r.status_code == 400
        assert [m["id"] for m in (await c.get("/v1/models")).json()["data"]] == ["annotator-vlm", "mock-vlm"]


async def test_inbound_api_key(monkeypatch):
    monkeypatch.setenv("GATEWAY_API_KEYS", "k1, k2 ")
    app = create_app(_config(), credential=FakeCredential())
    async with _client(app) as c:
        assert (await c.get("/v1/models")).status_code == 401
        assert (await c.get("/v1/models", headers={"Authorization": "Bearer k2"})).status_code == 200
        assert (await c.get("/v1/models", headers={"Authorization": "bearer k1"})).status_code == 200
        assert (await c.get("/v1/models", headers={"Authorization": "k1"})).status_code == 401
        assert (await c.get("/v1/models", headers={"Authorization": "Bearer k1é".encode("latin-1")})).status_code == 401


async def test_mock_backend_injects_429():
    cfg = _config()
    cfg.aliases["mock-vlm"].mock["error_rate"] = 1.0
    async with _client(create_app(cfg)) as c:
        r = await c.post("/v1/chat/completions", json={"model": "mock-vlm", "messages": []})
    assert r.status_code == 429


async def test_mock_backend_explores_then_submits():
    tools = [
        {"type": "function", "function": {"name": "get_frames", "parameters": {
            "type": "object", "required": ["camera"], "properties": {"camera": {"type": "string", "enum": ["front"]}}}}},
        {"type": "function", "function": {"name": "submit_annotation", "parameters": {
            "type": "object", "required": ["events"], "properties": {"events": {"type": "array", "items": {}}}}}},
    ]
    app = create_app(_config(), credential=FakeCredential())
    async with _client(app) as c:
        r1 = (await c.post("/v1/chat/completions", json={"model": "mock-vlm", "messages": [], "tools": tools})).json()
        call = r1["choices"][0]["message"]["tool_calls"][0]["function"]
        assert call["name"] == "get_frames" and json.loads(call["arguments"]) == {"camera": "front"}
        msgs = [{"role": "tool", "tool_call_id": "a", "content": "ok"}]
        r2 = (await c.post("/v1/chat/completions", json={"model": "mock-vlm", "messages": msgs, "tools": tools})).json()
        assert r2["choices"][0]["message"]["tool_calls"][0]["function"]["name"] == "submit_annotation"
        assert r2["usage"]["total_tokens"] > 0


def test_estimate_counts_images_not_base64():
    body = {"messages": [{"role": "user", "content": [
        {"type": "text", "text": "a" * 300},
        {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64," + "A" * 100000}},
    ]}], "max_tokens": 100}
    assert estimate_tokens(body) == 100 + 300 + 100
    assert estimate_tokens({"messages": [], "max_tokens": 0}) == 0


def test_example_from_schema():
    schema = {"type": "object", "required": ["a", "b", "c"], "properties": {
        "a": {"type": "number", "minimum": 0, "maximum": 1},
        "b": {"type": "array", "minItems": 1, "items": {"type": "string", "enum": ["x", "y"]}},
        "c": {"type": ["string", "null"]},
    }}
    assert example_from_schema(schema) == {"a": 0.5, "b": ["x"], "c": "xxxx"}
    assert example_from_schema({"type": "string", "maxLength": 2}) == "xx"
    assert example_from_schema({"type": "string", "minLength": 6}) == "x" * 6


def test_env_expansion(tmp_path, monkeypatch):
    monkeypatch.setenv("EP", "https://ep.invalid")
    assert expand_env("${EP}/v1 ${MISSING:-d}") == "https://ep.invalid/v1 d"
    with pytest.raises(KeyError):
        expand_env("${DEFINITELY_MISSING_VAR}")
    monkeypatch.setenv("EMPTY", "")
    assert expand_env("${EMPTY:-d}|${EMPTY}") == "d|"
    p = tmp_path / "g.yaml"
    p.write_text("# ${NOT_SET_ANYWHERE}\naliases:\n  a: {backend: mock, model: m}\nbudget_usd: ${B:-}\n")
    assert load_config(p).budget_usd is None


@pytest.mark.parametrize("alias", [
    {"backend": "azure_foundry", "model": "m"},                                 # no base_url
    {"backend": "openai_compatible", "model": "m", "base_url": "http://x", "auth": "api_key"},  # no api_key_env
    {"backend": "mock", "model": "m", "limits": {"tpm": 0}},
    {"backend": "mock", "model": "m", "limits": {"max_concurrency": 0}},
    {"backend": "mock", "model": "m", "timeout_s": 0},
])
def test_config_is_validated(alias):
    with pytest.raises(pydantic.ValidationError):
        GatewayConfig.model_validate({"aliases": {"a": alias}})


@pytest.mark.parametrize("reply", [200, 504])
async def test_meter_preserves_unsettled_reservations_on_restart(tmp_path, reply):
    state = str(tmp_path / "ledger.json")
    seen = []

    def upstream(request):
        seen.append(request)
        body = _ok()
        del body["usage"]
        return httpx.Response(reply, json=body)

    body = {"model": "annotator-vlm", "messages": [], "max_tokens": 10}
    headers = {"x-aap-call": "activity-1", "x-aap-batch": "pilot", "x-aap-limit": ".01"}
    for status in (reply, 409):
        app = create_app(_config(budget_usd=.01, state_file=state),
                         transport=httpx.MockTransport(upstream), credential=FakeCredential())
        async with _client(app) as c:
            result = await c.post("/v1/chat/completions", headers=headers, json=body)
            assert result.status_code == status
            bill = (await c.get("/v1/budget")).json()
            assert bill["reserved_usd"] > 0 and bill["pending_count"] == 1
    assert len(seen) == 1
    assert json.loads(next((tmp_path / "charges").glob("*/*.json")).read_bytes())["pending"]


def test_two_meter_instances_share_pending_state(tmp_path):
    from aap.gateway.limits import BudgetExhausted

    state = str(tmp_path / "shared.json")
    first, second = Budget(1, state), Budget(1, state)
    first.reserve(.7, "a")
    with pytest.raises(BudgetExhausted):
        second.reserve(.4, "b")
    first.settle("a", .5)
    second.reserve(.4, "b")
    second.settle("b", .35)
    assert Budget(1, state).spent == pytest.approx(.85)
