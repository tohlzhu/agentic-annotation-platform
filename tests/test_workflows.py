"""End to end on a local Temporal dev server: workflows + agent graph + MCP tools + evaluator + commit + export.

The model is either a scripted fake (patched llm.chat) or the offline stub of LiteLLM (aap.stub) over ASGI.
"""

import argparse
import asyncio
import os
import uuid

import httpx2
import openai
import pytest
from conftest import (
    BAG,
    SPANS,
    ScriptedModel,
    batch_input,
    manifest_uri,
    planned,
    record,
    tool_results,
    until,
)
from temporalio.client import WorkflowFailureError
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError, ChildWorkflowError
from temporalio.langgraph import LangGraphPlugin
from temporalio.worker import Replayer

from aap import cli, llm, results, storage, stub
from aap.agent.graph import GRAPH_NAME, SUBMIT, build_graph
from aap.workflows import AGENT_QUEUE, CONTROL_QUEUE, WORKFLOWS, BagWorkflow, BatchWorkflow, ShardWorkflow

pytestmark = pytest.mark.asyncio(loop_scope="module")


class FailingModel(ScriptedModel):
    """ScriptedModel whose calls for the given tasks fail with `error_type`, while `failing` is set."""

    def __init__(self, error_type: str, task_ids=None):
        super().__init__()
        self.error_type, self.task_ids, self.failing = error_type, task_ids, True

    async def __call__(self, alias, messages, run_id, **kw):
        if self.failing and (self.task_ids is None or any(f"/{t}/" in run_id for t in self.task_ids)):
            raise ApplicationError(f"scripted {self.error_type}", type=self.error_type, non_retryable=True)
        return await super().__call__(alias, messages, run_id, **kw)


class GreedyModel:
    """Spends the image budget in its first turn, then cites a frame that was not attached and a turn the
    signals contradict; after the evaluator's feedback it fetches signals once more and resubmits."""

    def __init__(self):
        self.tool_choices, self.not_attached, self.feedback = [], [], ""

    async def __call__(self, alias, messages, run_id, **kw):
        usage = {"calls": 1, "prompt_tokens": 1000, "completion_tokens": 50, "cached_tokens": 0}
        if "tools" not in kw:   # the judge
            return {"role": "assistant", "content": '{"agree": true, "score": 0.9, "issues": []}'}, usage
        self.tool_choices.append(kw["tool_choice"])
        turn = sum(m["role"] == "assistant" for m in messages)
        if turn == 0:  # 3 initial keyframes + 3 x 8 frames: 3 over the 24-image budget
            return ScriptedModel._call([("get_vehicle_signals", {"start_s": 0, "end_s": 20})] + [
                ("get_frames", {"camera": "front", "start_s": s, "end_s": s + 6, "max_frames": 8})
                for s in (0, 7, 14)]), usage
        if turn == 2:
            self.feedback = next(m["content"] for m in messages if "evaluator rejected" in str(m["content"]))
            return ScriptedModel._call([("get_vehicle_signals", {"start_s": 6, "end_s": 16})]), usage
        frames = [f for r in tool_results(messages, "get_frames") for f in r["frames"]]
        self.not_attached = [f for f in frames if f.get("attached") is False]
        cite = self.not_attached[0] if turn == 1 else frames[0]
        events = [{"type": "hard_brake", "start_s": 8.0, "end_s": 10.0, "confidence": 0.9,
                   "evidence": [{"source": "signal", "t_s": 6.0, "end_s": 16.0}]}]
        if turn == 1:
            events.append({"type": "turn_left", "start_s": 2.0, "end_s": 3.0, "confidence": 0.9,
                           "evidence": [{"source": "frame", "camera": "front", "t_s": frames[0]["t_s"]}]})
        annotation = {"scene": {"weather": "clear", "lighting": "day", "road_type": "urban", "confidence": 0.9,
                                "evidence": [{"source": "frame", "camera": "front", "t_s": cite["t_s"]}]},
                      "events": events, "corner_case": {"is_corner_case": False, "reason": ""}, "summary": "brakes"}
        return ScriptedModel._call([(SUBMIT, annotation)]), usage


def _lake(batch: str) -> dict[str, str]:
    table = results._catalog().load_table("aap.results").scan().to_arrow()
    rows = table.filter(table["batch_id"].to_numpy(zero_copy_only=False) == batch).to_pylist()
    return {r["task_id"]: r["status"] for r in rows}


@pytest.fixture
def via_test_client(workers, monkeypatch):
    async def client():
        return workers

    monkeypatch.setattr(cli, "_client", client)


async def test_batch_end_to_end_idempotent_and_replayable(workers, rv, monkeypatch):
    model = ScriptedModel()
    monkeypatch.setattr(llm, "chat", model)
    batch = f"b-{uuid.uuid4().hex[:6]}"
    tasks = [f"{BAG}~{batch}-{k}" for k in range(6)]
    inp = {"batch_id": batch, "manifest_uri": manifest_uri(batch, tasks), "recipe_version": rv,
           "shard_size": 2, "shards_per_run": 2, "shard_concurrency": 1, "bag_window": 1}
    out = await workers.execute_workflow(BatchWorkflow.run, inp, id=f"batch/{batch}", task_queue=CONTROL_QUEUE)
    # Every window is full at some point, and the batch continues-as-new after two shards.
    assert out["n_shards"] == 3 and out["counts"] == {"accepted": 6} and out["export"]["rows"] == 6
    rec = record(rv, tasks[0])
    assert rec["status"] == "accepted" and rec["attempts"] == 1 and rec["annotation"]["events"][0]["type"] == "hard_brake"
    assert [(t["tool"], t["phase"]) for t in rec["tool_log"]] == [
        ("get_bag_overview", "observe"), ("get_frames", "observe"),
        ("get_vehicle_signals", "agent"), ("get_frames", "agent")]
    assert rec["usage"]["agent"]["calls"] == 2 and rec["images"] == 5
    n_calls = len(model.calls)

    # Same batch again: every bag is deduplicated by its workflow id, no model call, same lake partition.
    again = await workers.execute_workflow(BatchWorkflow.run, inp, id=f"batch/{batch}", task_queue=CONTROL_QUEUE)
    assert again["counts"] == {"already_done": 6} and again["export"]["rows"] == 6
    assert len(model.calls) == n_calls
    assert sorted(_lake(batch)) == tasks

    # Workflow code is deterministic: the recorded history replays.
    histories = [await workers.get_workflow_handle(wid).fetch_history()
                 for wid in (f"bag/{rv}/{tasks[0]}", f"shard/{batch}/00000", f"batch/{batch}")]
    replayer = Replayer(workflows=WORKFLOWS, plugins=[LangGraphPlugin(graphs={GRAPH_NAME: build_graph()})])
    for history in histories:
        await replayer.replay_workflow(history)
    # A lost evaluation dispatch is retried after the heartbeat timeout, not the 3-minute start-to-close.
    scheduled = [e.activity_task_scheduled_event_attributes for e in histories[0].events
                 if e.HasField("activity_task_scheduled_event_attributes")]
    assert [a.heartbeat_timeout.seconds for a in scheduled if a.activity_type.name == "evaluate_annotation"] == [30]


async def test_rule_failure_retries_once_with_feedback(workers, rv, monkeypatch):
    monkeypatch.setattr(llm, "chat", ScriptedModel(bogus_turn=True))
    tid = f"{BAG}~retry-{uuid.uuid4().hex[:6]}"
    out = await workers.execute_workflow(BagWorkflow.run, {"task_id": tid, "recipe_version": rv},
                                         id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)
    rec = record(rv, tid)
    assert out["status"] == "accepted" and rec["attempts"] == 2
    assert [e["type"] for e in rec["annotation"]["events"]] == ["hard_brake"]


async def test_review_signal(workers, rv, monkeypatch, via_test_client):
    monkeypatch.setattr(llm, "chat", ScriptedModel(confidence=0.3))
    tid = f"{BAG}~review-{uuid.uuid4().hex[:6]}"
    handle = await workers.start_workflow(BagWorkflow.run, {"task_id": tid, "recipe_version": rv,
                                                            "review_wait_s": 120},
                                          id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)

    async def in_review():
        return await handle.query(BagWorkflow.phase) == "review"

    await until(in_review)
    out = await cli.review(argparse.Namespace(task_id=tid, recipe_version=rv, accept=False, note="wrong weather"))
    assert out["via"] == "signal" and (await handle.result())["status"] == "rejected"
    assert record(rv, tid)["review"]["note"] == "wrong weather"


async def test_post_hoc_review_updates_ledger_then_lake(workers, rv, monkeypatch, via_test_client):
    monkeypatch.setattr(llm, "chat", ScriptedModel(confidence=0.3))
    batch = f"r-{uuid.uuid4().hex[:6]}"
    tid = f"{BAG}~{batch}"
    out = await workers.execute_workflow(BatchWorkflow.run, batch_input(rv, batch, [tid]), id=f"batch/{batch}",
                                         task_queue=CONTROL_QUEUE)
    assert out["counts"] == {"needs_review": 1} and _lake(batch) == {tid: "needs_review"}
    # The workflow has finished: the decision goes to the ledger, and a re-export updates the lake.
    out = await cli.review(argparse.Namespace(task_id=tid, recipe_version=rv, accept=True, note="checked"))
    assert out["via"] == "ledger" and out["status"] == "accepted"
    assert record(rv, tid)["review"] == {"accept": True, "note": "checked"}
    assert (await cli.export(argparse.Namespace(batch_id=batch, recipe_version=rv)))["rows"] == 1
    assert _lake(batch) == {tid: "accepted"}


async def test_pause_before_planning_holds_every_shard(workers, rv, monkeypatch):
    monkeypatch.setattr(llm, "chat", ScriptedModel())
    batch = f"q-{uuid.uuid4().hex[:6]}"
    handle = await workers.start_workflow(BatchWorkflow.run, batch_input(rv, batch, [f"{BAG}~{batch}"]),
                                          id=f"batch/{batch}", task_queue=CONTROL_QUEUE, start_signal="pause")
    progress = await until(lambda: planned(handle))
    assert progress["paused"] and progress["next_shard"] == 0 and progress["running_shards"] == []
    await handle.signal(BatchWorkflow.resume)
    assert (await handle.result())["counts"] == {"accepted": 1}


async def test_failed_shard_fails_the_batch(workers, rv, monkeypatch):
    monkeypatch.setattr(llm, "chat", ScriptedModel())
    batch = f"f-{uuid.uuid4().hex[:6]}"
    handle = await workers.start_workflow(BatchWorkflow.run, batch_input(rv, batch, [f"{BAG}~{batch}"], paused=True),
                                          id=f"batch/{batch}", task_queue=CONTROL_QUEUE)
    progress = await until(lambda: planned(handle))
    os.remove(results.shard_uri(progress["shard_prefix"], 0))  # the shard cannot load its task list
    await handle.signal(BatchWorkflow.resume)
    with pytest.raises(WorkflowFailureError) as e:
        await handle.result()
    assert isinstance(e.value.cause, ChildWorkflowError)


async def test_budget_exhaustion_pauses_the_batch_until_resume(workers, rv, monkeypatch, via_test_client):
    model = FailingModel("BudgetExhausted")
    monkeypatch.setattr(llm, "chat", model)
    batch = f"p-{uuid.uuid4().hex[:6]}"
    tasks = [f"{BAG}~{batch}-{k}" for k in range(2)]
    handle = await workers.start_workflow(BatchWorkflow.run, batch_input(rv, batch, tasks), id=f"batch/{batch}",
                                          task_queue=CONTROL_QUEUE)

    async def paused():
        return (await handle.query(BatchWorkflow.progress))["paused"]

    await until(paused)
    # The task went back into the queue instead of being counted as failed.
    shard = workers.get_workflow_handle(f"shard/{batch}/00000")
    assert await shard.query(ShardWorkflow.progress) == {"counts": {}, "usage": {}, "paused": True, "queued": 2, "active": []}
    status = await cli.control(argparse.Namespace(cmd="status", batch_id=batch))
    assert status["paused"] and status["running"] == {"counts": {}, "queued": 2}
    assert record(rv, tasks[0])["status"] == "failed"
    model.failing = False  # the spend cap in LiteLLM was raised
    await handle.signal(BatchWorkflow.resume)
    assert (await handle.result())["counts"] == {"accepted": 2}
    assert record(rv, tasks[0])["status"] == "accepted"


async def test_rerun_under_a_new_batch_keeps_old_membership(workers, rv, monkeypatch):
    batch_a, batch_b = (f"{k}-{uuid.uuid4().hex[:6]}" for k in "ab")
    tasks = [f"{BAG}~{batch_a}-{k}" for k in range(2)]
    monkeypatch.setattr(llm, "chat", FailingModel("BadRequest", task_ids=tasks[1:]))
    out = await workers.execute_workflow(BatchWorkflow.run, batch_input(rv, batch_a, tasks), id=f"batch/{batch_a}",
                                         task_queue=CONTROL_QUEUE)
    assert out["counts"] == {"accepted": 1, "failed": 1}
    # Only the failed task again, under a new batch id: it still belongs to the first batch as well.
    monkeypatch.setattr(llm, "chat", ScriptedModel())
    out = await workers.execute_workflow(BatchWorkflow.run, batch_input(rv, batch_b, tasks[1:]),
                                         id=f"batch/{batch_b}", task_queue=CONTROL_QUEUE)
    assert out["counts"] == {"accepted": 1} and _lake(batch_b) == {tasks[1]: "accepted"}
    assert (await cli.export(argparse.Namespace(batch_id=batch_a, recipe_version=rv)))["missing"] == 0
    assert _lake(batch_a) == dict.fromkeys(tasks, "accepted")
    report = await cli.report(argparse.Namespace(batch_id=batch_a, recipe_version=rv))
    assert report["planned"] == report["tasks"] == 2 and report["executed"] == 1
    assert report["status"] == {"accepted": 2}


async def test_image_budget_evidence_and_unforced_retry_in_one_trace(workers, rv, monkeypatch):
    model = GreedyModel()
    monkeypatch.setattr(llm, "chat", model)
    tid = f"{BAG}~greedy-{uuid.uuid4().hex[:6]}"
    wid = f"bag/{rv}/{tid}"
    out = await workers.execute_workflow(BagWorkflow.run, {"task_id": tid, "recipe_version": rv}, id=wid,
                                         task_queue=AGENT_QUEUE)
    rec = record(rv, tid)
    assert out["status"] == "accepted" and rec["attempts"] == 2
    # Images beyond the budget were marked for the model and are not evidence, so citing one fails L1.
    frames = [e for e in rec["evidence"] if e["kind"] == "frame"]
    assert rec["images"] == len(frames) == 24 and len(model.not_attached) == 3
    assert model.not_attached[0]["t_s"] not in {e["t_s"] for e in frames}
    assert "was not fetched" in model.feedback
    # The retry pass may still fetch (not forced to submit by the spent budgets) until its last turn.
    assert model.tool_choices[2] == "required" and model.tool_choices[3] != "required"
    assert [t["tool"] for t in rec["tool_log"]][-1] == "get_vehicle_signals"

    # Every activity of the run, and the tool calls inside them, belong to the run's trace.
    trace = int(rec["trace_id"], 16)
    spans = SPANS.get_finished_spans()
    mine = [s for s in spans if s.attributes.get("temporal.workflow_id") == wid]
    assert mine and all(s.context.trace_id == trace for s in mine)
    names = {s.name for s in spans if s.context.trace_id == trace}
    assert {"activity:evaluate_annotation", "activity:commit_result", "tool get_frames"} <= names


async def test_failed_task_is_recorded_and_can_rerun(workers, rv, monkeypatch):
    async def broke(*a, **kw):
        raise ApplicationError("model budget exhausted", type="BudgetExhausted", non_retryable=True)

    monkeypatch.setattr(llm, "chat", broke)
    tid = f"{BAG}~fail-{uuid.uuid4().hex[:6]}"
    args = {"task_id": tid, "recipe_version": rv}
    with pytest.raises(WorkflowFailureError):
        await workers.execute_workflow(BagWorkflow.run, args, id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)
    rec = record(rv, tid)
    assert rec["status"] == "failed" and rec["error"]["type"] == "BudgetExhausted"

    monkeypatch.setattr(llm, "chat", ScriptedModel())
    out = await workers.execute_workflow(BagWorkflow.run, args, id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE,
                                         id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY)
    assert out["status"] == "accepted" and record(rv, tid)["status"] == "accepted"


async def test_through_the_stubbed_proxy(workers, rv, monkeypatch):
    """The real llm client over HTTP against the stand-in for LiteLLM: contract check, no spend."""
    seen = []
    app = stub.create_app(explore_steps=1)

    @app.middleware("http")
    async def note(request, call_next):
        seen.append(request.headers)
        return await call_next(request)

    monkeypatch.setattr(llm, "_make_client", lambda: openai.AsyncOpenAI(
        base_url="http://llm/v1", api_key="unused", max_retries=0,
        http_client=httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://llm")))
    llm._clients.clear()
    tid = f"{BAG}~stub-{uuid.uuid4().hex[:6]}"
    out = await workers.execute_workflow(BagWorkflow.run, {"task_id": tid, "recipe_version": rv},
                                         id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)
    llm._clients.clear()
    rec = record(rv, tid)
    # The stub submits a minimal schema instance citing a frame that was never fetched -> review.
    assert out["status"] == "needs_review" and rec["evaluation"]["checks"]["evidence"]
    assert rec["usage"]["agent"]["calls"] == len(rec["calls"]) == len(seen) == 2
    assert results.cost(rec) == pytest.approx(sum(llm.cost(c["prompt_tokens"], c["completion_tokens"]) for c in rec["calls"]))
    assert rec["unknown_calls"] == 0
    # The proxy gets the run's trace; the call journal is gone once the result is committed.
    assert all(h["traceparent"].split("-")[1] == rec["trace_id"] for h in seen)
    assert not storage.listdir(storage.uri("calls", rec["trace_id"]))


async def test_concurrent_submissions_wait_for_owner(workers, rv, monkeypatch):
    model = ScriptedModel(confidence=0.3)
    monkeypatch.setattr(llm, "chat", model)
    tag = uuid.uuid4().hex[:6]
    tid = f"{BAG}~owner-{tag}"

    async def start(b):
        return await workers.start_workflow(BatchWorkflow.run, batch_input(rv, b, [tid], review_wait_s=120),
                                            id=f"batch/{b}", task_queue=CONTROL_QUEUE)
    first = await start(tag)
    await until(lambda: planned(first))
    handle = workers.get_workflow_handle(f"bag/{rv}/{tid}")
    from temporalio.service import RPCError, RPCStatusCode
    async def reviewing():
        try:
            return await handle.query(BagWorkflow.phase) == "review"
        except RPCError as exc:
            if exc.status != RPCStatusCode.NOT_FOUND:
                raise
    await until(reviewing)
    others = await asyncio.gather(*(start(f"{tag}-{n}") for n in range(9)))
    await asyncio.gather(*(until(lambda batch=h: planned(batch)) for h in others))
    await asyncio.sleep(1)
    descriptions = await asyncio.gather(*(h.describe() for h in others))
    assert all(d.status.name == "RUNNING" for d in descriptions)
    calls = len(model.calls)
    await handle.signal("review_decision", {"accept": True, "note": "reviewed"})
    outputs = await asyncio.wait_for(asyncio.gather(*(h.result() for h in [first, *others])), 50)
    assert len(model.calls) == calls
    for out in outputs:
        assert out["export"]["rows"] == 1 and out["export"]["missing"] == 0
        assert out["export"]["counts"] == {"accepted": 1}
