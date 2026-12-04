import asyncio
import contextlib
import json
import socket

import httpx
import pytest
import uvicorn

from aap.gateway.app import create_app
from aap.gateway.config import GatewayConfig, expand_env, load_config
from aap.gateway.limits import Budget, estimate_tokens
from aap.gateway.mock import example_from_schema


class FakeToken:
    token = "fake-token"
    expires_on = 4102444800


class FakeCredential:
    calls = 0

    async def get_token(self, scope):
        FakeCredential.calls += 1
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

    app = create_app(_config(), transport=httpx.MockTransport(upstream), credential=FakeCredential())
    async with _client(app) as c:
        r = await c.post("/v1/chat/completions", json={"model": "annotator-vlm", "messages": [{"role": "user", "content": "x"}]})
    assert r.status_code == 200
    assert r.json()["model"] == "annotator-vlm"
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
    state = tmp_path / "spend.json"
    app = create_app(
        _config(budget_usd=0.0005, state_file=str(state)),
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json=_ok(prompt=1000, cached=0, out=1000))),
        credential=FakeCredential(),
    )
    async with _client(app) as c:
        body = {"model": "annotator-vlm", "messages": []}
        assert (await c.post("/v1/chat/completions", json=body)).status_code == 200
        r = await c.post("/v1/chat/completions", json=body)
        assert r.status_code == 402
        assert r.json()["error"]["type"] == "budget_exhausted"
        assert (await c.get("/v1/budget")).json()["remaining_usd"] == 0.0
    app.state.gateway.budget.flush()
    assert Budget(0.0005, str(state)).spent == pytest.approx(0.0015)


async def test_unknown_alias_and_stream_rejected():
    app = create_app(_config(), credential=FakeCredential())
    async with _client(app) as c:
        assert (await c.post("/v1/chat/completions", json={"model": "nope", "messages": []})).status_code == 404
        r = await c.post("/v1/chat/completions", json={"model": "mock-vlm", "messages": [], "stream": True})
        assert r.status_code == 400
        assert [m["id"] for m in (await c.get("/v1/models")).json()["data"]] == ["annotator-vlm", "mock-vlm"]


async def test_inbound_api_key(monkeypatch):
    monkeypatch.setenv("GATEWAY_API_KEYS", "k1,k2")
    app = create_app(_config(), credential=FakeCredential())
    async with _client(app) as c:
        assert (await c.get("/v1/models")).status_code == 401
        assert (await c.get("/v1/models", headers={"Authorization": "Bearer k2"})).status_code == 200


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


def test_example_from_schema():
    schema = {"type": "object", "required": ["a", "b", "c"], "properties": {
        "a": {"type": "number", "minimum": 0, "maximum": 1},
        "b": {"type": "array", "minItems": 1, "items": {"type": "string", "enum": ["x", "y"]}},
        "c": {"type": ["string", "null"]},
    }}
    assert example_from_schema(schema) == {"a": 0.5, "b": ["x"], "c": "xxxx"}


def test_env_expansion(tmp_path, monkeypatch):
    monkeypatch.setenv("EP", "https://ep.invalid")
    assert expand_env("${EP}/v1 ${MISSING:-d}") == "https://ep.invalid/v1 d"
    with pytest.raises(KeyError):
        expand_env("${DEFINITELY_MISSING_VAR}")
    p = tmp_path / "g.yaml"
    p.write_text("# ${NOT_SET_ANYWHERE}\naliases:\n  a: {backend: mock, model: m}\nbudget_usd: ${B:-}\n")
    assert load_config(p).budget_usd is None
