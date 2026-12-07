"""Temporal workflows: BatchWorkflow -> ShardWorkflow -> BagWorkflow (docs/design.md §4.3).

- BagWorkflow: run the agent graph, evaluate, (optionally) wait for a review decision, commit.
  Workflow id `bag/{recipe_version}/{task_id}`; a task that already completed is never redone, a
  failed one may be re-run (ALLOW_DUPLICATE_FAILED_ONLY). task_id is a bag id, or `bag_id~k` for
  replicas of the same bag in load tests.
- ShardWorkflow: a sliding window of BagWorkflows over one shard manifest. A task that fails with
  BudgetExhausted (the gateway's spend cap) is not a task failure: it goes back into the queue and the
  shard pauses itself and its batch until `aap resume`.
- BatchWorkflow: plan shards, run them a few at a time, continue-as-new every `shards_per_run`
  shards, export the batch to Iceberg at the end. pause / resume signals, progress query.

Batch and shard workflows run on the control queue, bag workflows and the agent graph on the agent queue.
The batch pushes its pause state to running shards as {"paused", "gen"}; a shard applies only a newer
generation, so signals that overtake each other cannot leave a shard paused after a resume. A shard or
batch fails if a child fails unexpectedly; failed bags are counted, not raised.
"""

from __future__ import annotations

import asyncio
from collections import deque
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
    from langgraph.errors import GraphRecursionError
    from temporalio.langgraph import graph

    from aap import activities, evaluator, llm, recipes, results, telemetry
    from aap.agent.graph import GRAPH_NAME, reply_to_calls

CONTROL_QUEUE, AGENT_QUEUE, EVAL_QUEUE, IO_QUEUE = "control", "agent", "eval", "io"
# About 15 minutes of retries; a missing file or setting is not going to appear by retrying.
_IO_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=60),
                        maximum_attempts=20, non_retryable_error_types=["FileNotFoundError", "KeyError", "ValueError"])
_EVAL_RETRY = RetryPolicy(initial_interval=timedelta(seconds=2), maximum_interval=timedelta(seconds=60),
                          maximum_attempts=6)


def _error_of(e: BaseException) -> dict:
    cause = e.cause if isinstance(e, ActivityError) and e.cause else e
    return {"type": getattr(cause, "type", None) or type(cause).__name__, "message": str(cause)[:500]}


def _positive(inp: dict, key: str, default: int) -> int:
    value = inp.get(key, default)
    if not isinstance(value, int) or value < 1:
        raise ApplicationError(f"{key} must be a positive integer, got {value!r}", type="InvalidInput",
                               non_retryable=True)
    return value


def _budget_exhausted(e: ChildWorkflowError) -> bool:
    return isinstance(e.cause, ApplicationError) and e.cause.type == "BudgetExhausted"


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
        bag_id = task_id.split("~", 1)[0]
        state: dict = {"task_id": task_id, "bag_id": bag_id, "recipe_version": rv}
        recipe, evaluation, eval_usage, error, attempts = None, None, {}, None, 0
        try:
            recipe = recipes.get(rv)
            g = graph(GRAPH_NAME).compile()
            while True:
                attempts += 1
                self._phase = "agent"
                # Each step is a call_model and a call_tools superstep; observe, finalize and repair fit the slack.
                limit = 2 * (state.get("max_steps") or recipe["budget"]["max_steps"]) + 10
                state = await g.ainvoke(state, {"recursion_limit": limit})
                if state["status"] != "submitted":
                    status = "invalid"
                    break
                self._phase = "evaluate"
                evaluation = await workflow.execute_activity(
                    activities.evaluate_annotation,
                    {"task_id": task_id, "bag_id": bag_id, "recipe_version": rv, "attempt": attempts,
                     "annotation": state["annotation"], "evidence": state["evidence"]},
                    # A dispatch can be lost while Temporal's store is slow: the attempt counts as started but
                    # no worker runs it. The heartbeat timeout retries it after 30 s instead of 3 minutes.
                    task_queue=EVAL_QUEUE, start_to_close_timeout=timedelta(minutes=3),
                    heartbeat_timeout=timedelta(seconds=30), retry_policy=_EVAL_RETRY)
                eval_usage = llm.add_usage(eval_usage, evaluation["usage"])
                if evaluation["verdict"] == evaluator.RETRY:
                    # One more agent pass with the evaluator's feedback and a few extra turns.
                    state = {**state, "messages": [*state["messages"],
                                                   *reply_to_calls(state["messages"][-1], evaluator.feedback(evaluation))],
                             "max_steps": state["steps"] + recipe["budget"]["retry_extra_steps"],
                             "force_submit": False, "repairs": 0, "annotation": None, "status": "", "retrying": True}
                    evaluation = None
                    continue
                status = "accepted" if evaluation["verdict"] == evaluator.ACCEPT else await self._review(inp)
                break
        except (ActivityError, ApplicationError, GraphRecursionError) as e:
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
            "model_alias": recipe["model_alias"] if recipe else None, "workflow_id": info.workflow_id,
            "run_id": info.run_id, "trace_id": telemetry.trace_id(info.workflow_id, info.run_id),
            "started_at": started.isoformat(), "finished_at": finished.isoformat(),
            "elapsed_s": round((finished - started).total_seconds(), 3),
        }
        await workflow.execute_activity(activities.commit_result, record, task_queue=IO_QUEUE,
                                        start_to_close_timeout=timedelta(minutes=1), retry_policy=_IO_RETRY)
        self._phase = "done"
        if status == "failed":
            # Fail the workflow (after recording why) so that re-submitting the batch retries this task.
            raise ApplicationError(f"task {task_id} failed: {error['type']}: {error['message']}",
                                   type="BudgetExhausted" if error["type"] == "BudgetExhausted" else "TaskFailed",
                                   non_retryable=True)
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
    @workflow.init
    def __init__(self, inp: dict) -> None:
        self._paused = inp.get("paused", False)
        self._gen = inp.get("gen", 0)
        self._queue: deque[str] = deque()
        self._totals: dict = {"counts": {}, "usage": {}}

    @workflow.signal
    def set_paused(self, state: dict) -> None:
        """{"paused": bool, "gen": int} from the batch; older generations are ignored."""
        if state["gen"] > self._gen:
            self._paused, self._gen = state["paused"], state["gen"]

    @workflow.query
    def progress(self) -> dict:
        return {**self._totals, "paused": self._paused, "queued": len(self._queue)}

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
        except ChildWorkflowError as e:
            if _budget_exhausted(e):
                self._queue.appendleft(task_id)  # its failed run may be re-run (ALLOW_DUPLICATE_FAILED_ONLY)
                await self._pause_for_budget()
                return
            part = {"counts": {"failed": 1}, "usage": {}}
        self._totals = _merge(self._totals, part)

    async def _pause_for_budget(self) -> None:
        if self._paused:
            return
        self._paused = True
        workflow.logger.warning("model budget exhausted: pausing; raise the gateway budget, then `aap resume`")
        parent = workflow.info().parent
        if parent:
            try:
                await workflow.get_external_workflow_handle(parent.workflow_id).signal(BatchWorkflow.pause)
            except FailureError:
                workflow.logger.warning("could not pause batch %s", parent.workflow_id)

    @workflow.run
    async def run(self, inp: dict) -> dict:
        task_ids = await workflow.execute_activity(activities.load_shard, inp["shard_uri"], task_queue=IO_QUEUE,
                                                   start_to_close_timeout=timedelta(minutes=1),
                                                   retry_policy=_IO_RETRY)
        self._queue.extend(task_ids)
        window = inp.get("bag_window", 50)
        pending: list[asyncio.Task] = []  # a list, not a set: iteration order must replay identically
        while self._queue or pending:
            if self._queue and len(pending) < window:
                await workflow.wait_condition(lambda: not self._paused)
                pending.append(asyncio.create_task(self._bag(self._queue.popleft(), inp)))
            else:
                done, pending = await workflow.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for t in done:
                    t.result()
        return {**self._totals, "tasks": len(task_ids)}


@workflow.defn
class BatchWorkflow:
    @workflow.init
    def __init__(self, inp: dict) -> None:
        self._paused = inp.get("paused", False)
        self._gen = inp.get("gen", 0)
        self._running: dict[str, workflow.ChildWorkflowHandle] = {}
        self._state: dict = {}

    def _pause_state(self) -> dict:
        return {"paused": self._paused, "gen": self._gen}

    @staticmethod
    async def _send(handle: workflow.ChildWorkflowHandle, state: dict) -> None:
        try:
            await handle.signal(ShardWorkflow.set_paused, state)
        except FailureError:
            pass  # the shard completed in the meantime

    async def _set_paused(self, paused: bool) -> None:
        self._paused, self._gen = paused, self._gen + 1
        state = self._pause_state()
        for wid in sorted(self._running):
            await self._send(self._running[wid], state)

    @workflow.signal
    async def pause(self) -> None:
        await self._set_paused(True)

    @workflow.signal
    async def resume(self) -> None:
        await self._set_paused(False)

    @workflow.query
    def progress(self) -> dict:
        return {**self._state, "paused": self._paused, "running_shards": sorted(self._running)}

    async def _shard(self, index: int, inp: dict) -> None:
        batch_id = inp["batch_id"]
        wid = f"shard/{batch_id}/{index:05d}"
        sent = self._pause_state()
        handle = await workflow.start_child_workflow(
            ShardWorkflow.run, {"batch_id": batch_id, "recipe_version": inp["recipe_version"],
                                "shard_uri": results.shard_uri(self._state["shard_prefix"], index),
                                "bag_window": inp.get("bag_window", 50),
                                "review_wait_s": inp.get("review_wait_s", 0), **sent},
            id=wid, task_queue=CONTROL_QUEUE)
        self._running[wid] = handle
        try:
            if self._gen != sent["gen"]:  # paused or resumed while the shard was starting
                await self._send(handle, self._pause_state())
            res = await handle
        finally:
            del self._running[wid]
        self._state = {**self._state, **_merge(self._state, res), "shards_done": self._state["shards_done"] + 1}

    @workflow.run
    async def run(self, inp: dict) -> dict:
        concurrency, per_run = _positive(inp, "shard_concurrency", 2), _positive(inp, "shards_per_run", 20)
        _positive(inp, "bag_window", 50)
        self._state = inp.get("state") or {}
        if not self._state:
            plan = await workflow.execute_activity(
                activities.plan_shards, {"batch_id": inp["batch_id"], "manifest_uri": inp["manifest_uri"],
                                         "shard_size": _positive(inp, "shard_size", 500)},
                task_queue=IO_QUEUE, start_to_close_timeout=timedelta(minutes=10), retry_policy=_IO_RETRY)
            self._state = {**plan, "next_shard": 0, "shards_done": 0, "counts": {}, "usage": {}}
        started = 0

        def more() -> bool:
            return self._state["next_shard"] < self._state["n_shards"] and started < per_run

        pending: list[asyncio.Task] = []  # a list, not a set: iteration order must replay identically
        while more() or pending:
            if more() and len(pending) < concurrency:
                await workflow.wait_condition(lambda: not self._paused)
                index = self._state["next_shard"]
                self._state = {**self._state, "next_shard": index + 1}
                pending.append(asyncio.create_task(self._shard(index, inp)))
                started += 1
            else:
                done, pending = await workflow.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for t in done:
                    t.result()
        await workflow.wait_condition(workflow.all_handlers_finished)
        if self._state["next_shard"] < self._state["n_shards"]:
            workflow.continue_as_new({**inp, "state": self._state, **self._pause_state()})
        export = None
        if inp.get("export", True):
            export = await workflow.execute_activity(
                activities.export_batch, {"batch_id": inp["batch_id"], "recipe_version": inp["recipe_version"]},
                task_queue=IO_QUEUE, start_to_close_timeout=timedelta(minutes=30), retry_policy=_IO_RETRY)
        return {**self._state, "export": export}


WORKFLOWS = [BatchWorkflow, ShardWorkflow, BagWorkflow]
