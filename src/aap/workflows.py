"""Temporal workflows: BatchWorkflow -> ShardWorkflow -> BagWorkflow (docs/design.md §4.3).

- BagWorkflow: run the agent graph, evaluate, (optionally) wait for a review decision, commit.
  Workflow id `bag/{recipe_version}/{task_id}`; a task that already completed is never redone, a
  failed one may be re-run (ALLOW_DUPLICATE_FAILED_ONLY). task_id is a bag id, or `bag_id~k` for
  replicas of the same bag in load tests.
- ShardWorkflow: a sliding window of BagWorkflows over one shard manifest.
- BatchWorkflow: plan shards, run them a few at a time, continue-as-new every `shards_per_run`
  shards, export the batch to Iceberg at the end. pause / resume signals, progress query.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    ChildWorkflowError,
    FailureError,
    WorkflowAlreadyStartedError,
)

with workflow.unsafe.imports_passed_through():
    from temporalio.langgraph import graph

    from aap import activities, evaluator, llm, recipes
    from aap.agent.graph import GRAPH_NAME, reply_to_calls

AGENT_QUEUE, EVAL_QUEUE, IO_QUEUE = "agent", "eval", "io"
_IO_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=60))
_EVAL_RETRY = RetryPolicy(initial_interval=timedelta(seconds=2), maximum_interval=timedelta(seconds=60),
                          maximum_attempts=6)


def _error_of(e: BaseException) -> dict:
    cause = e.cause if isinstance(e, ActivityError) and e.cause else e
    return {"type": getattr(cause, "type", None) or type(cause).__name__, "message": str(cause)[:500]}


@workflow.defn
class BagWorkflow:
    def __init__(self) -> None:
        self._decision: dict | None = None
        self._phase = "agent"

    @workflow.signal
    def review_decision(self, decision: dict) -> None:
        """{"accept": bool, "note": str} from a reviewer (aap review ...)."""
        self._decision = decision

    @workflow.query
    def phase(self) -> str:
        return self._phase

    @workflow.run
    async def run(self, inp: dict) -> dict:
        info = workflow.info()
        started = workflow.now()
        task_id, rv = inp["task_id"], inp["recipe_version"]
        recipe = recipes.get(rv)
        bag_id = task_id.split("~", 1)[0]
        state: dict = {"task_id": task_id, "bag_id": bag_id, "recipe_version": rv}
        evaluation, eval_usage, error, attempts = None, {}, None, 0
        try:
            g = graph(GRAPH_NAME).compile()
            while True:
                attempts += 1
                self._phase = "agent"
                state = await g.ainvoke(state, {"recursion_limit": 60})
                if state["status"] != "submitted":
                    status = "invalid"
                    break
                self._phase = "evaluate"
                evaluation = await workflow.execute_activity(
                    activities.evaluate_annotation,
                    {"task_id": task_id, "bag_id": bag_id, "recipe_version": rv, "attempt": attempts,
                     "annotation": state["annotation"], "evidence": state["evidence"]},
                    task_queue=EVAL_QUEUE, start_to_close_timeout=timedelta(minutes=3), retry_policy=_EVAL_RETRY)
                eval_usage = llm.add_usage(eval_usage, evaluation["usage"])
                if evaluation["verdict"] == evaluator.RETRY:
                    # One more agent pass with the evaluator's feedback and a few extra turns.
                    state = {**state, "messages": [*state["messages"],
                                                   *reply_to_calls(state["messages"][-1], evaluator.feedback(evaluation))],
                             "max_steps": state["steps"] + recipe["budget"]["retry_extra_steps"],
                             "force_submit": False, "repairs": 0, "annotation": None, "status": ""}
                    continue
                status = "accepted" if evaluation["verdict"] == evaluator.ACCEPT else await self._review(inp)
                break
        except (ActivityError, ApplicationError) as e:
            status, error = "failed", _error_of(e)

        self._phase = "commit"
        finished = workflow.now()
        agent_usage = {k: v for k, v in (state.get("usage") or {}).items() if k != "last_prompt_tokens"}
        record = {
            "task_id": task_id, "bag_id": bag_id, "recipe_version": rv, "batch_id": inp.get("batch_id") or "",
            "status": status, "attempts": attempts, "annotation": state.get("annotation"),
            "errors": state.get("errors") or [], "error": error, "evaluation": evaluation, "review": self._decision,
            "steps": state.get("steps", 0), "images": state.get("images", 0), "tool_log": state.get("tool_log", []),
            "evidence": state.get("evidence", []), "usage": {"agent": agent_usage, "eval": eval_usage},
            "model_alias": recipe["model_alias"], "workflow_id": info.workflow_id, "run_id": info.run_id,
            "started_at": started.isoformat(), "finished_at": finished.isoformat(),
            "elapsed_s": round((finished - started).total_seconds(), 3),
        }
        await workflow.execute_activity(activities.commit_result, record, task_queue=IO_QUEUE,
                                        start_to_close_timeout=timedelta(minutes=1), retry_policy=_IO_RETRY)
        self._phase = "done"
        if status == "failed":
            # Fail the workflow (after recording why) so that re-submitting the batch retries this task.
            raise ApplicationError(f"task {task_id} failed: {error['type']}: {error['message']}",
                                   type="TaskFailed", non_retryable=True)
        return {"status": status, "usage": llm.add_usage(agent_usage, eval_usage)}

    async def _review(self, inp: dict) -> str:
        wait_s = inp.get("review_wait_s") or 0
        if wait_s <= 0:
            return "needs_review"
        self._phase = "review"
        try:
            await workflow.wait_condition(lambda: self._decision is not None, timeout=timedelta(seconds=wait_s))
        except TimeoutError:
            return "needs_review"
        return "accepted" if self._decision.get("accept") else "rejected"


def _merge(totals: dict, part: dict) -> dict:
    out = {"counts": dict(totals.get("counts") or {}), "usage": llm.add_usage(totals.get("usage"), part["usage"])}
    for k, v in part["counts"].items():
        out["counts"][k] = out["counts"].get(k, 0) + v
    return out


@workflow.defn
class ShardWorkflow:
    def __init__(self) -> None:
        self._paused = False
        self._totals: dict = {"counts": {}, "usage": {}}

    @workflow.signal
    def pause(self) -> None:
        self._paused = True

    @workflow.signal
    def resume(self) -> None:
        self._paused = False

    @workflow.query
    def progress(self) -> dict:
        return {**self._totals, "paused": self._paused}

    async def _bag(self, task_id: str, inp: dict) -> None:
        rv = inp["recipe_version"]
        try:
            res = await workflow.execute_child_workflow(
                BagWorkflow.run, {"task_id": task_id, "recipe_version": rv, "batch_id": inp["batch_id"],
                                  "review_wait_s": inp.get("review_wait_s", 0)},
                id=f"bag/{rv}/{task_id}", task_queue=AGENT_QUEUE,
                id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY)
            part = {"counts": {res["status"]: 1}, "usage": res["usage"]}
        except WorkflowAlreadyStartedError:
            part = {"counts": {"already_done": 1}, "usage": {}}
        except ChildWorkflowError:
            part = {"counts": {"failed": 1}, "usage": {}}
        self._totals = _merge(self._totals, part)

    @workflow.run
    async def run(self, inp: dict) -> dict:
        task_ids = await workflow.execute_activity(activities.load_shard, inp["shard_uri"], task_queue=IO_QUEUE,
                                                   start_to_close_timeout=timedelta(minutes=1),
                                                   retry_policy=_IO_RETRY)
        window = inp.get("bag_window", 50)
        pending: list[asyncio.Task] = []  # a list, not a set: iteration order must replay identically
        for task_id in task_ids:
            await workflow.wait_condition(lambda: not self._paused)
            if len(pending) >= window:
                _done, pending = await workflow.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            pending.append(asyncio.create_task(self._bag(task_id, inp)))
        if pending:
            await workflow.wait(pending)
        return {**self._totals, "tasks": len(task_ids)}


@workflow.defn
class BatchWorkflow:
    def __init__(self) -> None:
        self._paused = False
        self._running: dict[str, workflow.ChildWorkflowHandle] = {}
        self._state: dict = {}

    async def _signal_shards(self, signal) -> None:
        for wid in sorted(self._running):
            try:
                await self._running[wid].signal(signal)
            except FailureError:
                pass  # the shard completed in the meantime

    @workflow.signal
    async def pause(self) -> None:
        self._paused = True
        await self._signal_shards(ShardWorkflow.pause)

    @workflow.signal
    async def resume(self) -> None:
        self._paused = False
        await self._signal_shards(ShardWorkflow.resume)

    @workflow.query
    def progress(self) -> dict:
        return {**self._state, "paused": self._paused, "running_shards": sorted(self._running)}

    async def _shard(self, index: int, inp: dict) -> None:
        batch_id = inp["batch_id"]
        wid = f"shard/{batch_id}/{index:05d}"
        handle = await workflow.start_child_workflow(
            ShardWorkflow.run, {"batch_id": batch_id, "recipe_version": inp["recipe_version"],
                                "shard_uri": activities.shard_uri(batch_id, index),
                                "bag_window": inp.get("bag_window", 50),
                                "review_wait_s": inp.get("review_wait_s", 0)},
            id=wid, task_queue=AGENT_QUEUE)
        self._running[wid] = handle
        try:
            if self._paused:  # paused while the shard was starting
                await handle.signal(ShardWorkflow.pause)
            res = await handle
        finally:
            del self._running[wid]
        self._state = {**self._state, **_merge(self._state, res), "shards_done": self._state["shards_done"] + 1}

    @workflow.run
    async def run(self, inp: dict) -> dict:
        self._state = inp.get("state") or {}
        if not self._state:
            plan = await workflow.execute_activity(
                activities.plan_shards, {"batch_id": inp["batch_id"], "manifest_uri": inp["manifest_uri"],
                                         "shard_size": inp.get("shard_size", 500)},
                task_queue=IO_QUEUE, start_to_close_timeout=timedelta(minutes=10), retry_policy=_IO_RETRY)
            self._state = {**plan, "next_shard": 0, "shards_done": 0, "counts": {}, "usage": {}}
        self._paused = inp.get("paused", False)
        concurrency, per_run = inp.get("shard_concurrency", 2), inp.get("shards_per_run", 20)
        started = 0
        pending: list[asyncio.Task] = []  # a list, not a set: iteration order must replay identically
        while self._state["next_shard"] < self._state["n_shards"] and started < per_run:
            await workflow.wait_condition(lambda: not self._paused)
            if len(pending) >= concurrency:
                _done, pending = await workflow.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                continue
            index = self._state["next_shard"]
            self._state = {**self._state, "next_shard": index + 1}
            pending.append(asyncio.create_task(self._shard(index, inp)))
            started += 1
        if pending:
            await workflow.wait(pending)
        await workflow.wait_condition(workflow.all_handlers_finished)
        if self._state["next_shard"] < self._state["n_shards"]:
            workflow.continue_as_new({**inp, "state": self._state, "paused": self._paused})
        export = None
        if inp.get("export", True):
            export = await workflow.execute_activity(
                activities.export_batch, {"batch_id": inp["batch_id"], "recipe_version": inp["recipe_version"]},
                task_queue=IO_QUEUE, start_to_close_timeout=timedelta(minutes=30), retry_policy=_IO_RETRY)
        return {**self._state, "export": export}


WORKFLOWS = [BatchWorkflow, ShardWorkflow, BagWorkflow]
