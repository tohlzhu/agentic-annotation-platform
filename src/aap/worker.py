"""Temporal workers: `aap worker --queues agent,eval,io`.

agent  workflows plus the agent graph's activities (model and tool calls), bounded by model TPM
eval   the evaluator activity
io     shard planning, result commit, lake export
One process can serve several queues; in the cluster each queue is its own Deployment.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
from datetime import timedelta

from temporalio.client import Client
from temporalio.langgraph import LangGraphPlugin
from temporalio.worker import Worker

from aap import recipes
from aap.activities import EVAL_ACTIVITIES, IO_ACTIVITIES
from aap.agent.graph import GRAPH_NAME, build_graph
from aap.telemetry import setup_tracing
from aap.workflows import AGENT_QUEUE, EVAL_QUEUE, IO_QUEUE, WORKFLOWS


def make_workers(client: Client, queues: list[str], max_activities: int) -> list[Worker]:
    common = {"max_concurrent_activities": max_activities, "graceful_shutdown_timeout": timedelta(seconds=30)}
    workers = []
    for q in queues:
        if q == AGENT_QUEUE:
            workers.append(Worker(client, task_queue=q, workflows=WORKFLOWS,
                                  plugins=[LangGraphPlugin(graphs={GRAPH_NAME: build_graph()})], **common))
        elif q == EVAL_QUEUE:
            workers.append(Worker(client, task_queue=q, activities=EVAL_ACTIVITIES, **common))
        elif q == IO_QUEUE:
            workers.append(Worker(client, task_queue=q, activities=IO_ACTIVITIES, **common))
        else:
            raise ValueError(f"unknown queue {q!r}")
    return workers


async def run(queues: list[str], max_activities: int) -> None:
    loaded = recipes.load_all()
    print(f"recipes loaded: {sorted(loaded)}; queues: {queues}", flush=True)
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"),
                                  namespace=os.environ.get("TEMPORAL_NAMESPACE", "default"))
    workers = make_workers(client, queues, max_activities)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    tasks = [asyncio.create_task(w.run()) for w in workers]
    await stop.wait()
    # Graceful: stop polling, let in-flight activities finish (Spot eviction gives ~30 s).
    await asyncio.gather(*(w.shutdown() for w in workers))
    await asyncio.gather(*tasks, return_exceptions=True)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--queues", default=os.environ.get("AAP_QUEUES", "agent,eval,io"))
    p.add_argument("--max-activities", type=int, default=int(os.environ.get("AAP_MAX_ACTIVITIES", "100")))
    args = p.parse_args(argv)
    setup_tracing("aap-worker")
    asyncio.run(run([q.strip() for q in args.queues.split(",") if q.strip()], args.max_activities))


if __name__ == "__main__":
    main()
