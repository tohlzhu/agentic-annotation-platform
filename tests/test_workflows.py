"""End to end on a local Temporal dev server: workflows + agent graph + MCP tools + evaluator + commit + export.

The model is either a scripted fake (patched llm.chat) or the gateway's mock backend over ASGI.
"""

import asyncio
import json
import uuid
from datetime import timedelta

import httpx
import openai
import pytest
import pytest_asyncio
from conftest import RECIPES_DIR, make_bag
from temporalio.client import WorkflowFailureError
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError
from temporalio.langgraph import LangGraphPlugin
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer

from aap import llm, recipes, results, storage
from aap.agent.graph import GRAPH_NAME, SUBMIT, build_graph
from aap.gateway.app import create_app
from aap.gateway.config import load_config
from aap.worker import make_workers
from aap.workflows import AGENT_QUEUE, WORKFLOWS, BagWorkflow, BatchWorkflow

pytestmark = pytest.mark.asyncio(loop_scope="module")
BAG = "synth-0001"


@pytest.fixture(scope="module")
def data_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("lake")
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("AAP_DATA_ROOT", str(root))
        mp.setenv("AAP_ICEBERG_CATALOG_URI", f"sqlite:///{root}/catalog.db")
        mp.delenv("AAP_PG_DSN", raising=False)
        mp.delenv("AAP_TOOLS_URL", raising=False)
        make_bag(BAG)
        yield root


@pytest.fixture(scope="module")
def rv(data_root) -> str:
    return next(iter(recipes.load_all(str(RECIPES_DIR))))


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def env():
    async with await WorkflowEnvironment.start_local() as env:
        yield env


@pytest_asyncio.fixture(loop_scope="module")
async def workers(env, rv):
    ws = make_workers(env.client, ["agent", "eval", "io"], max_activities=20)
    tasks = [asyncio.create_task(w.run()) for w in ws]
    yield env.client
    for w in ws:
        await w.shutdown()
    await asyncio.gather(*tasks)


def _tool_results(messages: list[dict], name: str) -> list[dict]:
    ids = {c["id"] for m in messages if m["role"] == "assistant" for c in m.get("tool_calls") or []
           if c["function"]["name"] == name}
    return [json.loads(m["content"]) for m in messages if m["role"] == "tool" and m["tool_call_id"] in ids
            and not m["content"].startswith(("ERROR", "not executed"))]


class ScriptedModel:
    """Fetch signals and frames around the brake, then submit. Variants exercise evaluator paths."""

    def __init__(self, bogus_turn=False, confidence=0.9):
        self.bogus_turn, self.confidence, self.calls = bogus_turn, confidence, []

    async def __call__(self, alias, messages, run_id, **kw):
        self.calls.append((alias, run_id))
        usage = {"calls": 1, "prompt_tokens": 1000, "completion_tokens": 50, "cached_tokens": 100}
        if alias == "judge-llm":
            return {"role": "assistant", "content": '{"agree": true, "score": 0.9, "issues": []}'}, usage
        frames = [f for r in _tool_results(messages, "get_frames") for f in r["frames"]]
        if not frames:
            return self._call([("get_vehicle_signals", {"start_s": 6, "end_s": 16}),
                               ("get_frames", {"camera": "front", "start_s": 7, "end_s": 11, "max_frames": 2})]), usage
        feedback = any(m["role"] == "tool" and "evaluator rejected" in m["content"] for m in messages)
        events = [{"type": "hard_brake", "start_s": 8.0, "end_s": 10.0, "confidence": 0.9,
                   "evidence": [{"source": "signal", "t_s": 6.0, "end_s": 16.0}]}]
        if self.bogus_turn and not feedback:
            events.append({"type": "turn_left", "start_s": 2.0, "end_s": 3.0, "confidence": 0.9,
                           "evidence": [{"source": "frame", "camera": "front", "t_s": frames[0]["t_s"]}]})
        annotation = {"scene": {"weather": "clear", "lighting": "day", "road_type": "urban",
                                "confidence": self.confidence,
                                "evidence": [{"source": "frame", "camera": "front", "t_s": frames[0]["t_s"]}]},
                      "events": events, "corner_case": {"is_corner_case": False, "reason": ""}, "summary": "brakes to a stop"}
        return self._call([(SUBMIT, annotation)]), usage

    @staticmethod
    def _call(calls):
        return {"role": "assistant", "content": None, "tool_calls": [
            {"id": f"c{uuid.uuid4().hex[:8]}", "type": "function",
             "function": {"name": n, "arguments": json.dumps(a)}} for n, a in calls]}


def _manifest(name: str, task_ids: list[str]) -> str:
    target = storage.uri("manifests", f"{name}.txt")
    storage.write_bytes(target, ("\n".join(task_ids) + "\n").encode())
    return target


def _record(rv: str, task_id: str) -> dict:
    return json.loads(storage.read_bytes(results.result_uri(rv, task_id)))


async def test_batch_end_to_end_idempotent_and_replayable(workers, rv, monkeypatch):
    model = ScriptedModel()
    monkeypatch.setattr(llm, "chat", model)
    batch = f"b-{uuid.uuid4().hex[:6]}"
    tasks = [f"{BAG}~{batch}-{k}" for k in range(6)]
    inp = {"batch_id": batch, "manifest_uri": _manifest(batch, tasks), "recipe_version": rv,
           "shard_size": 2, "shards_per_run": 2, "shard_concurrency": 1, "bag_window": 1}
    out = await workers.execute_workflow(BatchWorkflow.run, inp, id=f"batch/{batch}", task_queue=AGENT_QUEUE)
    # Every window is full at some point, and the batch continues-as-new after two shards.
    assert out["n_shards"] == 3 and out["counts"] == {"accepted": 6} and out["export"]["rows"] == 6
    rec = _record(rv, tasks[0])
    assert rec["status"] == "accepted" and rec["attempts"] == 1 and rec["annotation"]["events"][0]["type"] == "hard_brake"
    assert [t["tool"] for t in rec["tool_log"]] == ["get_bag_overview", "get_vehicle_signals", "get_frames"]
    assert rec["usage"]["agent"]["calls"] == 2 and rec["images"] == 5
    n_calls = len(model.calls)

    # Same batch again: every bag is deduplicated by its workflow id, no model call, same lake partition.
    again = await workers.execute_workflow(BatchWorkflow.run, inp, id=f"batch/{batch}", task_queue=AGENT_QUEUE)
    assert again["counts"] == {"already_done": 6} and again["export"]["rows"] == 6
    assert len(model.calls) == n_calls
    table = results._catalog().load_table("aap.results").scan().to_arrow()
    assert sorted(table.filter(table["batch_id"].to_numpy(zero_copy_only=False) == batch)["task_id"].to_pylist()) == tasks

    # Workflow code is deterministic: the recorded history replays.
    histories = [await workers.get_workflow_handle(wid).fetch_history()
                 for wid in (f"bag/{rv}/{tasks[0]}", f"shard/{batch}/00000", f"batch/{batch}")]
    replayer = Replayer(workflows=WORKFLOWS, plugins=[LangGraphPlugin(graphs={GRAPH_NAME: build_graph()})])
    for history in histories:
        await replayer.replay_workflow(history)


async def test_rule_failure_retries_once_with_feedback(workers, rv, monkeypatch):
    monkeypatch.setattr(llm, "chat", ScriptedModel(bogus_turn=True))
    tid = f"{BAG}~retry-{uuid.uuid4().hex[:6]}"
    out = await workers.execute_workflow(BagWorkflow.run, {"task_id": tid, "recipe_version": rv},
                                         id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)
    rec = _record(rv, tid)
    assert out["status"] == "accepted" and rec["attempts"] == 2
    assert [e["type"] for e in rec["annotation"]["events"]] == ["hard_brake"]


async def test_review_signal(workers, rv, monkeypatch):
    monkeypatch.setattr(llm, "chat", ScriptedModel(confidence=0.3))
    tid = f"{BAG}~review-{uuid.uuid4().hex[:6]}"
    handle = await workers.start_workflow(BagWorkflow.run, {"task_id": tid, "recipe_version": rv,
                                                            "review_wait_s": 120},
                                          id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)
    for _ in range(100):
        if await handle.query(BagWorkflow.phase) == "review":
            break
        await asyncio.sleep(0.1)
    await handle.signal(BagWorkflow.review_decision, {"accept": False, "note": "wrong weather"})
    assert (await handle.result())["status"] == "rejected"
    assert _record(rv, tid)["review"]["note"] == "wrong weather"


async def test_failed_task_is_recorded_and_can_rerun(workers, rv, monkeypatch):
    async def broke(*a, **kw):
        raise ApplicationError("model budget exhausted", type="BudgetExhausted", non_retryable=True)

    monkeypatch.setattr(llm, "chat", broke)
    tid = f"{BAG}~fail-{uuid.uuid4().hex[:6]}"
    args = {"task_id": tid, "recipe_version": rv}
    with pytest.raises(WorkflowFailureError):
        await workers.execute_workflow(BagWorkflow.run, args, id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)
    rec = _record(rv, tid)
    assert rec["status"] == "failed" and rec["error"]["type"] == "BudgetExhausted"

    monkeypatch.setattr(llm, "chat", ScriptedModel())
    out = await workers.execute_workflow(BagWorkflow.run, args, id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE,
                                         id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY)
    assert out["status"] == "accepted" and _record(rv, tid)["status"] == "accepted"


async def test_through_gateway_mock_backend(workers, rv, monkeypatch):
    """The real llm client against the real gateway app (mock backend): contract check, no spend."""
    config = load_config(str(RECIPES_DIR.parent / "deploy" / "gateway" / "gateway-mock.yaml"))
    for alias in config.aliases.values():
        alias.mock["latency_s"] = 0
    app = create_app(config)
    monkeypatch.setattr(llm, "_make_client", lambda: openai.AsyncOpenAI(
        base_url="http://gw/v1", api_key="unused", max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")))
    llm._clients.clear()
    tid = f"{BAG}~mock-{uuid.uuid4().hex[:6]}"
    out = await workers.execute_workflow(BagWorkflow.run, {"task_id": tid, "recipe_version": rv},
                                         id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE,
                                         execution_timeout=timedelta(minutes=2))
    rec = _record(rv, tid)
    # The mock submits a minimal schema instance citing a frame that was never fetched -> review.
    assert out["status"] == "needs_review" and rec["evaluation"]["checks"]["evidence"]
    assert rec["usage"]["agent"]["calls"] == 3 and rec["usage"]["agent"]["prompt_tokens"] > 0
    llm._clients.clear()
