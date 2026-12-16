"""Temporal workers: `aap worker --queues control,agent,eval,io`.

control  batch and shard workflows (orchestration only, no activities)
agent    bag workflows plus the agent graph's activities (model and tool calls), bounded by model TPM
eval     the evaluator activity
io       shard planning, result commit, lake export
One process can serve several queues; in the cluster each queue is its own Deployment. If any queue's
worker stops on its own, the process shuts the others down and exits non-zero so it gets restarted.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys
from datetime import timedelta

from temporalio.client import Client
from temporalio.langgraph import LangGraphPlugin
from temporalio.worker import Worker

from aap import recipes, results, telemetry
from aap.activities import EVAL_ACTIVITIES, IO_ACTIVITIES
from aap.agent.graph import GRAPH_NAME, build_graph
from aap.workflows import (
    AGENT_QUEUE,
    CONTROL_QUEUE,
    EVAL_QUEUE,
    IO_QUEUE,
    BagWorkflow,
    BatchWorkflow,
    ShardWorkflow,
)


def make_workers(client: Client, queues: list[str], max_activities: int) -> list[Worker]:
    common = {"max_concurrent_activities": max_activities, "graceful_shutdown_timeout": timedelta(seconds=30),
              "interceptors": [telemetry.ActivityTracing()]}
    workers = []
    for q in queues:
        if q == CONTROL_QUEUE:
            workers.append(Worker(client, task_queue=q, workflows=[BatchWorkflow, ShardWorkflow], **common))
        elif q == AGENT_QUEUE:
            workers.append(Worker(client, task_queue=q, workflows=[BagWorkflow],
                                  plugins=[LangGraphPlugin(graphs={GRAPH_NAME: build_graph()})], **common))
        elif q == EVAL_QUEUE:
            workers.append(Worker(client, task_queue=q, activities=EVAL_ACTIVITIES, **common))
        elif q == IO_QUEUE:
            workers.append(Worker(client, task_queue=q, activities=IO_ACTIVITIES, **common))
        else:
            raise ValueError(f"unknown queue {q!r}")
    return workers


async def _repair():
    while True:
        try:
            await results.drain_pending()
        except Exception:
            logging.getLogger(__name__).exception("Result mirror reconciliation failed")
        await asyncio.sleep(10)


async def run(queues: list[str], max_activities: int) -> int:
    loaded = recipes.load_all()
    print(f"recipes loaded: {sorted(loaded)}; queues: {queues}", flush=True)
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"),
                                  namespace=os.environ.get("TEMPORAL_NAMESPACE", "default"))
    workers = make_workers(client, queues, max_activities)
    repair = asyncio.create_task(_repair()) if IO_QUEUE in queues and os.getenv("AAP_PG_DSN") else None
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    tasks = [asyncio.create_task(w.run()) for w in workers]
    stopped = asyncio.create_task(stop.wait())
    await asyncio.wait([stopped, *tasks], return_when=asyncio.FIRST_COMPLETED)
    crashed = [(w, t) for w, t in zip(workers, tasks) if t.done()]
    for w, t in crashed:
        print(f"worker for queue {w.task_queue!r} stopped: {t.exception() or 'returned'}", file=sys.stderr, flush=True)
    # Graceful: stop polling, let in-flight activities finish (Spot eviction gives ~30 s).
    await asyncio.gather(*(w.shutdown() for w, t in zip(workers, tasks) if not t.done()), return_exceptions=True)
    await asyncio.gather(*tasks, return_exceptions=True)
    if repair:
        repair.cancel()
        await asyncio.gather(repair,return_exceptions=True)
    stopped.cancel()
    return 1 if crashed else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--queues", default=os.environ.get("AAP_QUEUES", "control,agent,eval,io"))
    p.add_argument("--max-activities", type=int, default=int(os.environ.get("AAP_MAX_ACTIVITIES", "100")))
    args = p.parse_args(argv)
    telemetry.setup_tracing("aap-worker")
    try:
        return asyncio.run(run([q.strip() for q in args.queues.split(",") if q.strip()], args.max_activities))
    finally:
        telemetry.shutdown()


if __name__ == "__main__":
    sys.exit(main())
