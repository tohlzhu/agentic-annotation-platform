"""People in the loop, through the web API and real workflows: checkpoint, pause, instruct, take over, send back."""

import asyncio
import json
import uuid

import httpx2
import pytest
import pytest_asyncio
from conftest import BAG, ScriptedModel, batch_input, planned, record, until
from temporalio.client import WorkflowFailureError

from aap import budget, cli, llm, recipes, results, storage, web
from aap.workflows import AGENT_QUEUE, CONTROL_QUEUE, BagWorkflow, BatchWorkflow

pytestmark = pytest.mark.asyncio(loop_scope="module")


class RecordingModel(ScriptedModel):
    """Keeps the agent's prompts; `gate` blocks its calls while cleared."""

    def __init__(self, **kw):
        super().__init__(**kw)
        self.prompts, self.gate = [], asyncio.Event()
        self.gate.set()

    async def __call__(self, alias, messages, run_id, **kw):
        if "tools" in kw:
            self.prompts.append(messages)
        await self.gate.wait()
        return await super().__call__(alias, messages, run_id, **kw)


def annotation(t_s: float, signal=(6.0, 16.0)) -> dict:
    return {"scene": {"weather": "clear", "lighting": "day", "road_type": "urban", "confidence": 1,
                      "evidence": [{"source": "frame", "camera": "front", "t_s": t_s}]},
            "events": [{"type": "hard_brake", "start_s": 8.0, "end_s": 10.0, "confidence": 1,
                        "evidence": [{"source": "signal", "t_s": signal[0], "end_s": signal[1]}]}],
            "corner_case": {"is_corner_case": False, "reason": ""}, "summary": "brakes to a stop"}


class Bench:
    """One batch with one clip, driven like the browser does it."""

    def __init__(self, http):
        self.http, self.batch = http, f"h-{uuid.uuid4().hex[:6]}"

    async def submit(self, **options):
        body = {"batch_id": self.batch, "dataset": "driving.jsonl", "recipe": options.pop("recipe"), "budget": 1,
                "wait_s": 120, **options}
        assert (await self.http.post("/api/batches", json=body)).status_code == 200
        self.task = None

    async def row(self) -> dict:
        row = (await self.http.get(f"/api/batches/{self.batch}")).json()["rows"][0]
        self.task = row["task"]
        return row

    async def reach(self, state: str) -> dict:
        async def reached():
            row = await self.row()
            return row if row["state"] == state else None
        return await until(reached)

    async def view(self) -> dict:
        return (await self.http.get(f"/api/batches/{self.batch}/tasks/{self.task}")).json()

    async def act(self, action: str, **body):
        return await self.http.post(f"/api/batches/{self.batch}/reviews/{self.task}/{action}",
                                    json={"operation_id": uuid.uuid4().hex, **body})


@pytest_asyncio.fixture(loop_scope="module")
async def bench(workers, rv, monkeypatch):
    monkeypatch.setenv("AAP_PROJECT", "test")
    row = {"bag_id": BAG, "clip_id": "A", "snapshot": "synthetic-v1", "clock": "sensor", "dataset": "track"}
    storage.write_bytes(storage.uri("manifests", "driving.jsonl"), json.dumps(row).encode())

    async def served(spec):
        return "agent", "judge"

    monkeypatch.setattr(cli, "models", served)
    transport = httpx2.ASGITransport(app=web.create_app(workers, demo=True))
    async with httpx2.AsyncClient(transport=transport, base_url="http://localhost") as http:
        yield Bench(http)


def tagging() -> str:
    return next(rv for rv, s in recipes.load_all().items() if s["name"] == "scene-event-tagging")


async def test_checkpoint_instruct_send_back_and_accept(bench, monkeypatch):
    model = RecordingModel(confidence=0.3)
    monkeypatch.setattr(llm, "chat", model)
    await bench.submit(recipe=tagging(), hold=["A"])
    row = await bench.reach("held")
    assert row["live"]["step"] == 0 and row["live"]["image"] and not model.prompts
    view = await bench.view()
    assert view["status"] == "held" and view["schema"]["properties"]["scene"] and view["cameras"] == ["front", "bev"]
    image = await bench.http.get(f"/api/batches/{bench.batch}/tasks/{bench.task}/images/{row['live']['image']}")
    assert image.headers["content-type"] == "image/jpeg" and "max-age" in image.headers["cache-control"]

    assert (await bench.act("hint", note=" ")).status_code == 409
    assert (await bench.act("hint", note="Check the brake at 8 s")).json() == {"status": "sent"}
    row = await bench.reach("needs_review")
    assert "Check the brake at 8 s" in model.prompts[0][-1]["content"]
    assert row["live"]["issues"] and row["live"]["until"] and row["cost"] == 0

    # The reviewer is not satisfied: back to the agent with a reason, in the same conversation.
    turns = len(model.prompts)
    await bench.act("hint", note="Look again")
    await until(lambda: asyncio.sleep(0, len(model.prompts) > turns))
    assert "Look again" in model.prompts[turns][-1]["content"]
    await bench.reach("needs_review")
    view = await bench.view()
    fixed = {**view["annotation"], "scene": {**view["annotation"]["scene"], "confidence": 1}}
    done = await bench.act("accept", revision=0, note="checked", annotation=fixed)
    assert done.json() == {"status": "accepted", "revision": 1}
    rec = await results.current(tagging(), bench.task)
    assert rec["review"]["note"] == "checked" and rec["attempts"] == 2 and rec["annotation"] == fixed
    assert [(i["action"], i["note"], i["actor"]) for i in rec["interventions"]] == [
        ("hint", "Check the brake at 8 s", "demo"), ("hint", "Look again", "demo")]
    assert (await bench.act("hold")).status_code == 409   # finished


async def test_take_over_with_own_evidence(bench, monkeypatch):
    model = RecordingModel()
    monkeypatch.setattr(llm, "chat", model)
    await bench.submit(recipe=tagging(), hold=["A"])
    await bench.reach("held")
    # A person can look at moments the agent never fetched, and cite them.
    seen = (await bench.http.get(f"/api/batches/{bench.batch}/tasks/{bench.task}/look?camera=front&t_s=8.41")).json()
    assert seen["t_s"] == 8.4 and seen["jpeg"]
    assert (await bench.http.get(f"/api/batches/{bench.batch}/tasks/{bench.task}/look?camera=rear&t_s=1")).status_code == 409
    bogus = await bench.act("accept", revision=0, note="mine", annotation=annotation(8.41))
    assert bogus.status_code == 409 and "was not fetched" in bogus.json()["detail"]
    assert (await bench.act("accept", revision=0, note="mine")).status_code == 409      # nothing to accept yet
    done = await bench.act("accept", revision=0, note="mine", annotation=annotation(seen["t_s"]))
    assert done.json()["status"] == "accepted" and not model.prompts
    rec = await results.current(tagging(), bench.task)
    mine = [e for e in rec["evidence"] if e.get("by") == "reviewer"]
    assert {(e["kind"], e.get("t_s")) for e in mine} == {("frame", 8.4), ("signal", None)}
    assert set(rec["evidence_ids"].values()) == {e["id"] for e in mine} and rec["steps"] == 0


async def test_pause_a_running_task_then_continue(bench, monkeypatch):
    model = RecordingModel()
    model.gate.clear()
    monkeypatch.setattr(llm, "chat", model)
    await bench.submit(recipe=tagging())
    await bench.reach("agent")
    await until(lambda: asyncio.sleep(0, model.prompts))
    early = await bench.act("accept", revision=0, note="mine", annotation=annotation(8.4))
    assert early.status_code == 409 and "Pause" in early.json()["detail"]
    await bench.act("hold")
    model.gate.set()        # the turn in flight ends normally, the next one waits
    row = await bench.reach("held")
    assert row["live"]["step"] == 1 and len(model.prompts) == 1
    await bench.act("release")
    row = await bench.reach("accepted")
    assert row["human"] and len(model.prompts) == 2


async def test_a_forgotten_hold_ends_by_itself(workers, rv, monkeypatch):
    monkeypatch.setattr(llm, "chat", RecordingModel())
    tid = f"{BAG}~held-{uuid.uuid4().hex[:6]}"
    inp = {"task_id": tid, "recipe_version": rv, "member": {"hold": True}, "hold_limit_s": 1}
    out = await workers.execute_workflow(BagWorkflow.run, inp, id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)
    assert out["status"] == "accepted" and [i["action"] for i in record(rv, tid)["interventions"]] == ["timeout"]


async def test_costs_of_earlier_turns_survive_a_failure(workers, rv, monkeypatch):
    class Broken(RecordingModel):
        async def __call__(self, alias, messages, run_id, **kw):
            if self.prompts:
                raise RuntimeError("worker bug")
            message, usage = await super().__call__(alias, messages, run_id, **kw)
            return message, {**usage, "_details": {"cost_usd": 0.01}}

    monkeypatch.setattr(llm, "chat", Broken())
    monkeypatch.setattr(llm.RETRY, "maximum_attempts", 1)
    tid = f"{BAG}~broken-{uuid.uuid4().hex[:6]}"
    with pytest.raises(WorkflowFailureError):
        await workers.execute_workflow(BagWorkflow.run, {"task_id": tid, "recipe_version": rv},
                                       id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)
    rec = record(rv, tid)
    assert rec["status"] == "failed" and results.cost(rec) == 0.01 and rec["steps"] == 1


async def test_batch_budget_paces_pauses_and_resumes(workers, rv, monkeypatch):
    model = RecordingModel()
    monkeypatch.setattr(llm, "chat", model)
    ceiling = llm.task_ceiling(recipes.get(rv))

    async def run(tasks, limit):
        batch = f"cap-{uuid.uuid4().hex[:6]}"
        inp = batch_input(rv, batch, [f"{BAG}~{batch}-{k}" for k in range(tasks)], bag_window=3, shard_size=3, budget=limit)
        handle = await workers.start_workflow(BatchWorkflow.run, inp, id=f"batch/{batch}", task_queue=CONTROL_QUEUE)
        await until(lambda: planned(handle))
        return batch, handle

    # Room for one reservation at a time: the others wait for it to settle instead of pausing the batch.
    batch, handle = await run(3, ceiling * 1.5)
    assert (await asyncio.wait_for(handle.result(), 40))["counts"] == {"accepted": 3}
    assert budget.state(batch) == {"spent": 0, "pending": {}}

    # A budget no task fits into: nothing starts until somebody raises it.
    calls = len(model.calls)
    batch, handle = await run(1, ceiling * 0.5)
    progress = await until(lambda: _paused(handle))
    assert progress["pause_reason"] == "budget" and len(model.calls) == calls
    await handle.signal(BatchWorkflow.resume, ceiling * 2)
    assert (await asyncio.wait_for(handle.result(), 40))["counts"] == {"accepted": 1}


async def _paused(handle):
    progress = await handle.query(BatchWorkflow.progress)
    return progress if progress["paused"] else None
