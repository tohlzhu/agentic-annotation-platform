"""Interruptions on a local Temporal dev server: LiteLLM goes away, a worker process is killed.

The real model client talks HTTP to a stub of LiteLLM that the test can start, stop and block.
"""

import asyncio
import os
import signal
import socket
import sys
import uuid

import pytest
import pytest_asyncio
import uvicorn
from conftest import BAG, batch_input, record, until
from fastapi import Response
from temporalio.service import RPCError

from aap import llm, results, stub
from aap.worker import make_workers
from aap.workflows import AGENT_QUEUE, CONTROL_QUEUE, BagWorkflow, BatchWorkflow

pytestmark = pytest.mark.asyncio(loop_scope="module")


class Proxy:
    """The stub on a fixed local port. Request number `hang` is accepted and never answered."""

    def __init__(self):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.server, self.requests, self.hang, self.hanging = None, 0, 0, asyncio.Event()

    async def start(self):
        app = stub.create_app()

        @app.middleware("http")
        async def count(request, call_next):
            self.requests += 1
            if self.requests == self.hang:
                self.hanging.set()
                while not await request.is_disconnected():
                    await asyncio.sleep(0.05)
                return Response(status_code=499)
            return await call_next(request)

        self.server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=self.port, log_level="warning"))
        self.task = asyncio.create_task(self.server._serve())
        while not self.server.started:
            await asyncio.sleep(0.02)

    async def stop(self):
        if self.server:
            self.server.should_exit = True
            await self.task
            self.server = None


@pytest_asyncio.fixture(loop_scope="module")
async def proxy(monkeypatch):
    p = Proxy()
    monkeypatch.setenv("LITELLM_BASE_URL", f"http://127.0.0.1:{p.port}/v1")
    monkeypatch.setenv("LITELLM_API_KEY", "unused")
    llm._clients.clear()
    yield p
    llm._clients.clear()
    await p.stop()


async def model_attempt(client, rv, tid):
    """The pending call_model activity of a task, if it is running."""
    info = await client.get_workflow_handle(f"bag/{rv}/{tid}").describe()
    return next((a for a in info.raw_description.pending_activities if a.activity_type.name.endswith("call_model")), None)


async def test_batch_rides_out_a_litellm_outage(workers, rv, proxy):
    batch = f"outage-{uuid.uuid4().hex[:6]}"
    tasks = [f"{BAG}~{batch}-{k}" for k in range(2)]
    handle = await workers.start_workflow(BatchWorkflow.run, batch_input(rv, batch, tasks, bag_window=2),
                                          id=f"batch/{batch}", task_queue=CONTROL_QUEUE)

    async def retrying():
        try:
            call = await model_attempt(workers, rv, tasks[0])
        except RPCError:
            return False   # the task has not started yet
        return call and call.attempt >= 2 and "unreachable" in call.last_failure.message

    await until(retrying)
    await proxy.start()   # LiteLLM is back: nobody resubmits anything
    out = await asyncio.wait_for(handle.result(), 60)
    assert out["counts"] == {"needs_review": 2} and out["export"]["missing"] == 0
    for tid in tasks:
        rec = record(rv, tid)
        assert rec["error"] is None and rec["calls"][0]["attempt"] >= 2
        assert rec["unknown_calls"] == 0 and len(rec["calls"]) == 2


async def test_another_worker_finishes_after_a_kill(env, rv, proxy, tmp_path):
    """SIGKILL during a model call: no resubmission, finished turns are not repeated, the lost call is counted."""
    launcher = ("from datetime import timedelta; from aap.agent import graph; from aap import worker; "
                "graph.MODEL_HEARTBEAT = timedelta(seconds=2); worker.main(['--queues', 'agent'])")
    target = env.client.service_client.config.target_host

    async def launch():
        return await asyncio.create_subprocess_exec(
            sys.executable, "-c", launcher, env={**os.environ, "TEMPORAL_ADDRESS": target},
            stdout=asyncio.subprocess.DEVNULL, stderr=(tmp_path / "worker.log").open("a"))

    await proxy.start()
    others = make_workers(env.client, ["eval", "io"], max_activities=20)
    running = [asyncio.create_task(w.run()) for w in others]
    tid = f"{BAG}~kill-{uuid.uuid4().hex[:6]}"
    proxy.hang = 2     # the first turn is answered, the second one is not
    first = await launch()
    second = None
    try:
        handle = await env.client.start_workflow(BagWorkflow.run, {"task_id": tid, "recipe_version": rv},
                                                 id=f"bag/{rv}/{tid}", task_queue=AGENT_QUEUE)
        await asyncio.wait_for(proxy.hanging.wait(), 40)
        first.send_signal(signal.SIGKILL)
        await first.wait()
        second = await launch()
        out = await asyncio.wait_for(handle.result(), 60)
    finally:
        for process in (first, second):
            if process and process.returncode is None:
                process.kill()
                await process.wait()
        for w in others:
            await w.shutdown()
        await asyncio.gather(*running)
    rec = record(rv, tid)
    assert out["status"] == rec["status"] == "needs_review" and rec["error"] is None
    assert rec["unknown_calls"] == 1 and results.cost(rec) > sum(c["cost_usd"] for c in rec["calls"])
    assert [t["tool"] for t in rec["tool_log"]].count("get_bag_overview") <= 2 and rec["steps"] == 2
