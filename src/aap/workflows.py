"""Temporal workflows: BatchWorkflow -> ShardWorkflow -> BagWorkflow (docs/design.md §4.3).

- BagWorkflow: run the agent graph, evaluate, (optionally) wait for a review decision, commit. People can
  pause it, instruct the agent or take it over while it runs.
  Workflow id `bag/{recipe_version}/{task_id}`; a task that already completed is never redone, a
  failed one may be re-run (ALLOW_DUPLICATE_FAILED_ONLY). task_id is a bag id, or `bag_id~k` for
  replicas of the same bag in load tests.
- ShardWorkflow: a sliding window of BagWorkflows over one shard manifest. With a batch budget every task
  is admitted first (aap.budget). A task the budget cannot cover, or one that fails with BudgetExhausted (a
  spend cap in LiteLLM), goes back into the queue and the shard pauses itself and its batch until `aap resume`.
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
HOLD_LIMIT_S = 3600      # a held task continues on its own after this long, so it cannot block its batch
RECURSION_LIMIT = 200    # only a backstop: the recipe's max_steps ends the agent loop
HINT = ("Instruction from the human reviewer who follows this task. It takes priority over your own plan; the "
        "evidence rules still apply:\n")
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
    """One task. People can step in while it runs: before every model turn the agent graph passes `gate`, where
    a held task waits, instructions reach the agent and a decision takes the task over."""

    @workflow.init
    def __init__(self, inp: dict) -> None:
        self._inp = inp
        self._hold_limit_s = inp.get("hold_limit_s", HOLD_LIMIT_S)
        self._decision: dict | None = None
        self._hints: list[str] = []            # instructions the agent has not seen yet
        self._held = bool((inp.get("member") or {}).get("hold"))
        self._log: list[dict] = []             # what people did, kept in the result record
        self._state: dict = {}                 # agent state at the last gate
        self._evaluation: dict | None = None
        self._judged: list[dict] = []          # judge calls, for the accounting
        self._enter("agent")

    def _enter(self, phase: str, wait_s: float | None = None) -> None:
        self._phase, self._since = phase, workflow.now()
        self._until = self._since + timedelta(seconds=wait_s) if wait_s else None

    @workflow.query
    def phase(self) -> str:
        return self._phase

    @workflow.query
    def live(self) -> dict:
        """Compact progress for lists that poll many tasks."""
        s = self._state
        checked = self._evaluation or {}
        issues = [i for v in checked.get("checks", {}).values() for i in v]
        if (checked.get("judge") or {}).get("agree") is False:
            issues += checked["judge"]["issues"]
        frames = [e["id"] for e in s.get("evidence", []) if e["kind"] == "frame"]
        return {"phase": self._phase, "since": self._since.isoformat(), "held": self._held,
                "until": self._until.isoformat() if self._until else None, "started_at": workflow.info().start_time.isoformat(),
                "step": s.get("steps", 0), "max_steps": s.get("max_steps"), "interventions": len(self._log),
                "image": frames[-1] if frames else None, "hints": len(self._hints),
                "tools": [t["tool"] for t in s.get("tool_log", []) if t.get("step") == s.get("steps")],
                "calls": len(self._calls()), "cost_usd": sum(c.get("cost_usd", 0) for c in self._calls()),
                "issues": issues[:3]}

    @workflow.query
    def preview(self) -> dict | None:
        """The result record so far (revision 0), once the first frames are in."""
        if not self._state:
            return None
        status = {"held": "held", "review": "needs_review"}.get(self._phase, "running")
        return {"task_id": self._inp["task_id"], "status": status, "revision": 0, "evaluation": self._evaluation,
                "calls": self._calls(), "interventions": self._log, "live": self.live(),
                "source": (self._inp.get("member") or {}).get("source", {}), "recipe": self._recipe,
                **{k: self._state.get(k) for k in ("bag_id", "annotation", "evidence", "tool_log", "duration_s")}}

    @workflow.signal
    def review_decision(self, decision: dict) -> None:
        """{"accept": bool, "note": str, "annotation", ...} from a reviewer. Before the agent has submitted it
        takes the task over."""
        if self._decision is None:
            self._decision = decision

    @workflow.signal
    def intervene(self, cmd: dict) -> None:
        """{"action": "hold" | "release" | "hint", "note", "actor", "operation_id"}. A hint also releases a held
        task, and sends a submitted one back to the agent."""
        if (any(c.get("operation_id") == cmd["operation_id"] for c in self._log) or self._phase in ("commit", "done")
                or (self._phase == "review" and cmd["action"] != "hint")):
            return
        if cmd["action"] == "hint":
            self._hints.append(cmd["note"])
        self._held = cmd["action"] == "hold"
        self._log.append({**cmd, "at": workflow.now().isoformat(), "step": self._state.get("steps", 0)})

    def _calls(self) -> list[dict]:
        return [*self._state.get("calls", []), *self._judged]

    async def gate(self, state: dict) -> dict:
        """Runs before every model turn (graph node `gate`)."""
        self._state = state
        if self._held and not self._decision:
            self._enter("held", self._hold_limit_s)
            try:
                await workflow.wait_condition(lambda: not self._held or self._decision is not None,
                                              timeout=timedelta(seconds=self._hold_limit_s))
            except TimeoutError:
                self._held = False   # nobody came: do not block the batch
                self._log.append({"action": "timeout", "at": workflow.now().isoformat(), "step": state.get("steps", 0)})
        if self._decision:
            return {"status": "taken_over"}
        self._enter("agent")
        if not self._hints:
            return {"status": ""}
        notes, self._hints = self._hints, []
        extra = self._recipe["budget"]["retry_extra_steps"]
        return {"status": "", "messages": [{"role": "user", "content": HINT + "\n".join(notes)}], "force_submit": False,
                "max_steps": max(state["max_steps"], state.get("steps", 0) + extra)}

    def _another_pass(self, state: dict, reply: str) -> dict:
        """Continue the conversation after a submission that was sent back, with a few extra turns."""
        return {**state, "messages": [*state["messages"], *reply_to_calls(state["messages"][-1], reply)],
                "max_steps": state["steps"] + self._recipe["budget"]["retry_extra_steps"],
                "force_submit": False, "repairs": 0, "annotation": None, "status": "", "retrying": True}

    @workflow.run
    async def run(self, inp: dict) -> dict:
        info = workflow.info()
        started = workflow.now()
        task_id, rv = inp["task_id"], inp["recipe_version"]
        member = inp.get("member") or {}
        bag_id = member.get("bag_id") or task_id.split("~", 1)[0]
        state: dict = {"task_id": task_id, "bag_id": bag_id, "recipe_version": rv}
        recipe, evaluation, eval_usage, error, attempts = None, None, {}, None, 0
        try:
            recipe = self._recipe = inp.get("recipe") or recipes.get(rv)
            if inp.get("recipe"):
                state.update(recipe=recipe, source=member.get("source",{}), model_version=inp.get("model_version"))
            if member.get("fault"):
                raise ApplicationError("Simulated missing index", type="MissingIndex", non_retryable=True)
            g = graph(GRAPH_NAME).compile()
            while True:
                attempts += 1
                self._enter("agent")
                state = self._state = await g.ainvoke(state, {"recursion_limit": RECURSION_LIMIT})
                if state.get("failure"):
                    raise ApplicationError(state["failure"], type=state["failure"], non_retryable=True)
                if state["status"] == "taken_over":
                    status = await self._decided(state)
                    break
                if state["status"] != "submitted":
                    status = "invalid"
                    break
                self._enter("evaluate")
                evaluation = self._evaluation = await workflow.execute_activity(
                    activities.evaluate_annotation,
                    {"task_id": task_id, "bag_id": bag_id, "recipe_version": rv, "attempt": attempts,
                     "annotation": state["annotation"], "evidence": state["evidence"],
                     "recipe":recipe, "source":state.get("source",{}), "judge_version":inp.get("judge_version")},
                    # A dispatch can be lost while Temporal's store is slow: the attempt counts as started but
                    # no worker runs it. The heartbeat timeout retries it after 30 s instead of 3 minutes.
                    task_queue=EVAL_QUEUE, start_to_close_timeout=timedelta(minutes=4),
                    heartbeat_timeout=timedelta(seconds=30), retry_policy=llm.RETRY)
                eval_usage = llm.add_usage(eval_usage, evaluation["usage"])
                if details := evaluation["usage"].pop("_details", None):
                    self._judged.append({"phase": "judge", "step": state["steps"], **details, **evaluation["usage"]})
                alone = not (self._held or self._hints or self._decision)   # nobody stepped in meanwhile
                if evaluation["verdict"] == evaluator.RETRY and (alone or self._hints):
                    state = self._another_pass(state, evaluator.feedback(evaluation))
                elif evaluation["verdict"] == evaluator.ACCEPT and alone:
                    status = "accepted"
                    break
                else:
                    await self._wait_for_reviewer(inp)
                    if not self._hints or self._decision:
                        status = await self._decided(state)
                        break
                    state = self._another_pass(state, "not accepted by the human reviewer, see the next message")
                evaluation = self._evaluation = None
        except (ActivityError, ApplicationError, GraphRecursionError) as e:
            status, error = "failed", _error_of(e)
            state = {**state, **self._state}   # a node that failed takes the graph's state with it

        self._enter("commit")
        finished = workflow.now()
        agent_usage = {k: v for k, v in (state.get("usage") or {}).items() if k != "last_prompt_tokens"}
        record = {
            "task_id": task_id, "bag_id": bag_id, "recipe_version": rv, "batch_id": inp.get("batch_id") or "",
            "status": status, "attempts": attempts, "annotation": state.get("annotation"),
            "errors": state.get("errors") or [], "error": error, "evaluation": evaluation, "review": self._decision,
            "interventions": self._log,
            "steps": state.get("steps", 0), "images": state.get("images", 0), "tool_log": state.get("tool_log", []),
            "evidence": state.get("evidence", []), "usage": {"agent": agent_usage, "eval": eval_usage},
            "calls": self._calls(),
            "model_alias": recipe["model_alias"] if recipe else None, "workflow_id": info.workflow_id,
            "run_id": info.run_id, "trace_id": telemetry.trace_id(info.workflow_id, info.run_id),
            "started_at": started.isoformat(), "finished_at": finished.isoformat(),
            "elapsed_s": round((finished - started).total_seconds(), 3),
        }
        if inp.get("recipe"):
            record.update(source=member["source"], source_key=member.get("source_key"), recipe=recipe,
                          model_version=inp["model_version"],judge_version=inp.get("judge_version"),tools_version=inp["tools_version"],
                          duration_s=state.get("duration_s"))
        await workflow.execute_activity(activities.commit_result, record, task_queue=IO_QUEUE,
                                        start_to_close_timeout=timedelta(minutes=1), retry_policy=_IO_RETRY)
        self._enter("done")
        if status == "failed":
            # Fail the workflow (after recording why) so that re-submitting the batch retries this task.
            raise ApplicationError(f"task {task_id} failed: {error['type']}: {error['message']}",
                                   type="BudgetExhausted" if error["type"] == "BudgetExhausted" else "TaskFailed",
                                   non_retryable=True)
        return {"status": status, "usage": llm.add_usage(agent_usage, eval_usage)}

    async def _wait_for_reviewer(self, inp: dict) -> None:
        """Until a decision or an instruction arrives, or the window closes. A task somebody held always waits."""
        wait_s = max(inp.get("review_wait_s") or 0, self._hold_limit_s if self._held else 0)
        if wait_s <= 0 or self._decision:
            return
        self._enter("review", wait_s)
        try:
            await workflow.wait_condition(lambda: self._decision is not None or self._hints,
                                          timeout=timedelta(seconds=wait_s))
        except TimeoutError:
            pass

    async def _decided(self, state: dict) -> str:
        """Status after the reviewer's decision, or needs_review without a usable one."""
        decision = self._decision
        if decision is None:
            return "needs_review"
        if decision.get("undecidable"):
            return "undecidable"
        if not decision.get("accept"):
            return "rejected"
        if "annotation" in decision:
            candidate = {**self.preview(), "annotation": decision["annotation"]}
            checked = await workflow.execute_activity(
                activities.validate_decision, candidate, task_queue=IO_QUEUE,
                start_to_close_timeout=timedelta(minutes=1), retry_policy=_EVAL_RETRY)
            if not checked["errors"]:
                state["annotation"] = candidate["annotation"]
                state["evidence"] = [*state["evidence"], *checked["evidence"]]
                return "accepted"
        elif self._evaluation and not any(self._evaluation["checks"].get(k) for k in ("evidence","rules","unverifiable")):
            return "accepted"
        self._decision = None
        return "needs_review"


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
        self._budget = inp.get("budget")
        self._queue: deque[str | dict] = deque()
        self._totals: dict = {"counts": {}, "usage": {}}
        self._active: dict[str, bool] = {}   # tasks whose workflow this shard has started

    @workflow.signal
    def set_paused(self, state: dict) -> None:
        """{"paused": bool, "gen": int} from the batch; older generations are ignored."""
        if state["gen"] > self._gen:
            self._paused, self._gen = state["paused"], state["gen"]
            self._budget = state.get("budget")

    @workflow.query
    def progress(self) -> dict:
        return {**self._totals, "paused": self._paused, "queued": len(self._queue), "active": list(self._active)}

    async def _admit(self, task_id: str, batch_id: str) -> bool:
        """Reserve the task's cost ceiling in the batch budget; False when the budget cannot cover it."""
        attempt = 0
        while limit := self._budget:
            answer = await workflow.execute_activity(
                activities.reserve_budget, {"batch_id": batch_id, "task_id": task_id, "limit": limit},
                task_queue=IO_QUEUE, start_to_close_timeout=timedelta(minutes=1), retry_policy=_IO_RETRY)
            if answer == "wait":   # tasks in flight usually settle for less than they reserved
                attempt += 1
                await workflow.sleep(min(2 * attempt, 30))
            elif answer == "ok" or limit == self._budget:
                return answer == "ok"
        return True

    async def _bag(self, item: str | dict, inp: dict) -> None:
        member = item if isinstance(item,dict) else {}
        task_id = member.get("task_id") or item
        rv = inp["recipe_version"]
        if member.get("reusable"):
            self._totals = _merge(self._totals, {"counts":{"already_done":1},"usage":{}})
            return
        if not await self._admit(task_id, inp["batch_id"]):
            self._queue.appendleft(item)
            await self._pause_for_budget()
            return
        self._active[task_id] = True
        try:
            res = await workflow.execute_child_workflow(
                BagWorkflow.run, {"task_id": task_id, "recipe_version": rv, "batch_id": inp["batch_id"],
                                  "review_wait_s": inp.get("review_wait_s", 0), "member":member, **inp.get("runtime",{})},
                id=f"bag/{rv}/{task_id}", task_queue=AGENT_QUEUE,
                id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY)
            part = {"counts": {res["status"]: 1}, "usage": res["usage"]}
        except WorkflowAlreadyStartedError:
            for attempt in range(180):
                status = await workflow.execute_activity(activities.await_result,
                    {"task_id":task_id,"recipe_version":rv,"batch_id":inp["batch_id"],"workflow_id":f"bag/{rv}/{task_id}",
                     "source_key":member.get("source_key")},task_queue=IO_QUEUE,
                    start_to_close_timeout=timedelta(seconds=30),retry_policy=_IO_RETRY)
                if status != "waiting":
                    break
                await workflow.sleep(min(1+attempt,10))
            else:
                raise ApplicationError("Timed out waiting for source task",type="OwnerTimeout")
            part = {"counts": {status: 1}, "usage": {}}
        except ChildWorkflowError as e:
            if _budget_exhausted(e):
                self._queue.appendleft(item)  # its failed run may be re-run (ALLOW_DUPLICATE_FAILED_ONLY)
                await self._pause_for_budget()
                return
            part = {"counts": {"failed": 1}, "usage": {}}
        finally:
            del self._active[task_id]
        self._totals = _merge(self._totals, part)

    async def _pause_for_budget(self) -> None:
        if self._paused:
            return
        self._paused = True
        workflow.logger.warning("model budget exhausted: pausing; raise the budget, then `aap resume`")
        parent = workflow.info().parent
        if parent:
            try:
                await workflow.get_external_workflow_handle(parent.workflow_id).signal(BatchWorkflow.pause,"budget")
            except FailureError:
                workflow.logger.warning("could not pause batch %s", parent.workflow_id)

    @workflow.run
    async def run(self, inp: dict) -> dict:
        task_ids = await workflow.execute_activity(activities.load_shard, inp["shard_uri"], task_queue=IO_QUEUE,
                                                   start_to_close_timeout=timedelta(minutes=1),
                                                   retry_policy=_IO_RETRY)
        if inp.get("retry"):
            for member in task_ids:
                member.pop("fault",None)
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
        self._budget = inp.get("budget")
        self._reason = inp.get("reason")
        self._running: dict[str, workflow.ChildWorkflowHandle] = {}
        self._state: dict = {}

    def _pause_state(self) -> dict:
        return {"paused": self._paused, "gen": self._gen,"budget":self._budget}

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
    async def pause(self, reason: str = "operator") -> None:
        self._reason = reason
        await self._set_paused(True)

    @workflow.signal
    async def resume(self, budget: float | None = None) -> None:
        if budget:
            self._budget = budget
        self._reason = None
        await self._set_paused(False)

    @workflow.query
    def progress(self) -> dict:
        return {**{k:v for k,v in self._state.items() if k!="recipe"}, **self._pause_state(),
                "pause_reason":self._reason,"running_shards":sorted(self._running)}

    async def _shard(self, index: int, inp: dict) -> None:
        batch_id = inp["batch_id"]
        wid = f"shard/{batch_id}/{index:05d}"
        sent = self._pause_state()
        handle = await workflow.start_child_workflow(
            ShardWorkflow.run, {"batch_id": batch_id, "recipe_version": inp["recipe_version"],
                                "shard_uri": results.shard_uri(self._state["shard_prefix"], index),
                                "bag_window": inp.get("bag_window", 50),
                                "review_wait_s": inp.get("review_wait_s", 0), "retry":inp.get("retry",False),
                                "runtime":{k:self._state[k] for k in ("recipe","model_version","judge_version","tools_version")
                                           if k in self._state}, **sent},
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
                activities.plan_shards, {**inp,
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
            workflow.continue_as_new({**inp, "state": self._state, **self._pause_state(), "reason": self._reason})
        export = None
        if inp.get("export", True):
            export = await workflow.execute_activity(
                activities.export_batch, {"batch_id": inp["batch_id"], "recipe_version": inp["recipe_version"]},
                task_queue=IO_QUEUE, start_to_close_timeout=timedelta(minutes=30),
                heartbeat_timeout=timedelta(seconds=60),retry_policy=_IO_RETRY)
        return {**{k:v for k,v in self._state.items() if k!="recipe"}, "export": export}


WORKFLOWS = [BatchWorkflow, ShardWorkflow, BagWorkflow]
