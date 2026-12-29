"""The model client against a fake proxy: what is retried, what is billed twice (nothing), what stays unknown."""

import dataclasses
import json
from datetime import timedelta

import httpx2
import openai
import pytest
from conftest import RECIPES_DIR
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from aap import budget, llm, recipes, stub, telemetry

MESSAGES = [{"role": "user", "content": "hello"}]


@pytest.fixture
def proxy(tmp_path, monkeypatch):
    """`proxy.replies` holds what the next requests get: an httpx2.Response, an exception or None for a good answer."""
    monkeypatch.setenv("AAP_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("AAP_PG_DSN", raising=False)
    monkeypatch.delenv("AAP_PRICE_PER_MTOK", raising=False)

    class Proxy:
        def __init__(self):
            self.replies, self.requests = [], []

        def __call__(self, request):
            self.requests.append(json.loads(request.content))
            reply = self.replies.pop(0) if self.replies else None
            if isinstance(reply, Exception):
                raise reply
            return reply or httpx2.Response(200, json=stub.completion(self.requests[-1]))

    fake = Proxy()
    monkeypatch.setattr(llm, "_make_client", lambda: openai.AsyncOpenAI(
        base_url="http://llm/v1", api_key="unused", max_retries=0,
        http_client=httpx2.AsyncClient(transport=httpx2.MockTransport(fake))))
    return fake


async def attempt(number: int = 1, activity_id: str = "1"):
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, attempt=number, activity_id=activity_id)
    return await env.run(llm.chat, "m", MESSAGES, "run")


def unknown() -> dict:
    info = ActivityEnvironment().info
    return llm.close_run(telemetry.trace_id(info.workflow_id, info.workflow_run_id))


async def test_a_refused_connection_is_retried_and_costs_nothing(proxy):
    proxy.replies = [httpx2.ConnectError("refused")]
    with pytest.raises(ApplicationError) as e:
        await attempt(1)
    assert e.value.type == "ModelUnreachable" and not e.value.non_retryable
    assert unknown()["unknown_calls"] == 0
    message, usage = await attempt(2)
    assert message["content"] and usage["_details"]["cost_usd"] > 0 and unknown()["unknown_calls"] == 0


async def test_a_lost_answer_is_retried_and_stays_on_the_books(proxy):
    proxy.replies = [httpx2.ReadError("connection reset"), httpx2.ReadTimeout("no answer")]
    for number in (1, 2):
        with pytest.raises(ApplicationError) as e:
            await attempt(number)
        assert e.value.type == "ModelNoAnswer" and not e.value.non_retryable
    await attempt(3)
    # Both lost attempts may have been billed: they are counted at their ceiling, next to the answered call.
    lost = unknown()
    ceiling = llm.cost(llm.estimate_input(MESSAGES), 1024)
    assert lost["unknown_calls"] == 2 and lost["unknown_usd"] == pytest.approx(2 * ceiling, rel=1e-3)


async def test_a_retry_after_the_answer_does_not_pay_again(proxy):
    first = await attempt(1)
    # The worker died before Temporal recorded the activity result: the next attempt gets the saved answer.
    again = await attempt(2)
    assert len(proxy.requests) == 1 and again[0] == first[0]
    assert again[1]["_details"] == {**first[1]["_details"], "replayed": True}
    await attempt(1, activity_id="2")   # another call of the same run is a new request
    assert len(proxy.requests) == 2 and unknown() == {"unknown_calls": 0, "unknown_usd": 0}
    info = ActivityEnvironment().info
    llm.close_run(telemetry.trace_id(info.workflow_id, info.workflow_run_id), delete=True)
    await attempt(2)
    assert len(proxy.requests) == 3


@pytest.mark.parametrize("status, body, error_type, retryable", [
    (400, {}, "ModelHTTP400", False), (401, {}, "ModelHTTP401", False), (404, {}, "ModelHTTP404", False),
    (429, {}, "ModelHTTP429", True), (500, {}, "ModelHTTP500", True), (503, {}, "ModelHTTP503", True),
    (429, {"type": "budget_exceeded"}, "BudgetExhausted", False), (402, {}, "BudgetExhausted", False)])
async def test_rejections(proxy, status, body, error_type, retryable):
    proxy.replies = [httpx2.Response(status, json={"error": {"message": "no", **body}})]
    with pytest.raises(ApplicationError) as e:
        await attempt()
    assert e.value.type == error_type and e.value.non_retryable is not retryable
    assert unknown()["unknown_calls"] == 0


async def test_retry_after_and_upstream_timeouts(proxy):
    proxy.replies = [httpx2.Response(429, headers={"retry-after": "7"}, json={}), httpx2.Response(504, json={})]
    with pytest.raises(ApplicationError) as e:
        await attempt(1)
    assert e.value.next_retry_delay == timedelta(seconds=7)
    with pytest.raises(ApplicationError) as e:
        await attempt(2)
    assert not e.value.non_retryable and unknown()["unknown_calls"] == 1   # the upstream may have answered late


async def test_only_calls_that_reached_the_proxy_use_up_the_tries(proxy):
    proxy.replies = [httpx2.ConnectError("refused")] * 20 + [httpx2.Response(503, json={})] * llm.MAX_TRIES
    for number in range(1, 20 + llm.MAX_TRIES + 1):
        with pytest.raises(ApplicationError) as e:
            await attempt(number)
        assert e.value.non_retryable is (number == 20 + llm.MAX_TRIES)
    assert e.value.type == "ModelHTTP503"
    with pytest.raises(ApplicationError):
        await attempt(number + 1)
    assert len(proxy.requests) == 20 + llm.MAX_TRIES


async def test_missing_usage_and_missing_key_stop_the_task(proxy, monkeypatch):
    proxy.replies = [httpx2.Response(200, json={**stub.completion({"messages": MESSAGES, "model": "m"}), "usage": None})]
    with pytest.raises(ApplicationError) as e:
        await attempt()
    assert e.value.type == "IncompleteCompletion" and e.value.non_retryable
    monkeypatch.undo()
    monkeypatch.delenv("LITELLM_API_KEY", raising=False)
    with pytest.raises(ApplicationError) as e:
        llm._make_client()
    assert e.value.type == "ModelNotConfigured" and e.value.non_retryable


async def test_budget_reserves_settles_and_tells_wait_from_full(proxy):
    assert budget.state("b") is None
    await budget.settle("b", "t0", 1.0)      # no budget set: nothing to settle
    assert await budget.reserve("b", "t1", 0.4, 1.0) == "ok"
    assert await budget.reserve("b", "t1", 0.4, 1.0) == "ok"      # a retried reservation counts once
    assert await budget.reserve("b", "t2", 0.4, 1.0) == "ok"
    assert await budget.reserve("b", "t3", 0.4, 1.0) == "wait"
    for _ in range(2):                                              # a retried settlement too
        await budget.settle("b", "t1", 0.1)
    assert budget.state("b") == {"spent": 0.1, "pending": {"t2": 0.4}}
    assert await budget.reserve("b", "t3", 0.4, 1.0) == "ok"
    await budget.settle("b", "t2", 0.4)
    await budget.settle("b", "t3", 0.2)
    assert await budget.reserve("b", "t4", 0.4, 1.0) == "full"
    assert await budget.reserve("b", "t4", 0.4, 2.0) == "ok"


def test_price_is_configurable(monkeypatch):
    monkeypatch.setenv("AAP_PRICE_PER_MTOK", "1,0.1,2")
    assert llm.cost(1_000_000, 1_000_000, 500_000) == pytest.approx(0.5 + 0.05 + 2)
    recipe = recipes.load(RECIPES_DIR / "scene-event-tagging")
    assert llm.task_ceiling(recipe) > llm.cost(recipe["budget"]["max_input_tokens"], 0)
    monkeypatch.setenv("AAP_PRICE_PER_MTOK", "1,2")
    with pytest.raises(ValueError, match="three"):
        llm.price()
