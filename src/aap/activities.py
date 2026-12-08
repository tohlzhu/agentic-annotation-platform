"""Temporal activities outside the agent graph: batch planning, evaluation, commit and export."""

from __future__ import annotations

import asyncio
import json

from temporalio import activity

from aap import evaluator, recipes, results, storage


@activity.defn
async def plan_shards(inp: dict) -> dict:
    """Split a manifest (one task id per line) into shard manifests and plan.json, which together are the
    batch's membership (results.batch_records). Deterministic, so safe to retry."""
    task_ids = await asyncio.to_thread(storage.read_lines, inp["manifest_uri"])
    task_ids = list(dict.fromkeys(storage.check_id(t, "task id") for t in task_ids))  # drop repeats, keep order
    size, prefix = inp["shard_size"], results.batch_prefix(inp["batch_id"])
    shards = [task_ids[i:i + size] for i in range(0, len(task_ids), size)]
    for i, shard in enumerate(shards):
        await asyncio.to_thread(storage.write_bytes, results.shard_uri(prefix, i), ("\n".join(shard) + "\n").encode())
    plan = {"n_tasks": len(task_ids), "n_shards": len(shards), "shard_prefix": prefix}
    body = json.dumps({**plan, "shard_size": size, "manifest_uri": inp["manifest_uri"]}, indent=1).encode()
    await asyncio.to_thread(storage.write_bytes, f"{prefix}/plan.json", body)
    return plan


@activity.defn
async def load_shard(target: str) -> list[str]:
    return await asyncio.to_thread(storage.read_lines, target)


@activity.defn
async def evaluate_annotation(inp: dict) -> dict:
    info = activity.info()
    evaluation = evaluator.evaluate(recipes.get(inp["recipe_version"]), inp["task_id"], inp["bag_id"],
                                    inp["annotation"], inp["evidence"], inp["attempt"],
                                    run_id=f"{info.workflow_id}/{info.workflow_run_id}")
    return await _heartbeat_while(evaluation)


async def _heartbeat_while(coro, every_s: float = 10.0):
    """Heartbeat every `every_s` while `coro` runs, so the activity's heartbeat timeout can be much shorter than
    a judge call. Calls that finish sooner (most evaluations) send no heartbeat and add no load on Temporal."""
    task = asyncio.ensure_future(coro)
    try:
        while not (await asyncio.wait({task}, timeout=every_s))[0]:
            activity.heartbeat()
        return task.result()
    finally:
        task.cancel()


@activity.defn
async def commit_result(record: dict) -> dict:
    return await results.commit(record)


@activity.defn
async def export_batch(inp: dict) -> dict:
    return await results.export_batch(inp["batch_id"], inp["recipe_version"])


EVAL_ACTIVITIES = [evaluate_annotation]
IO_ACTIVITIES = [plan_shards, load_shard, commit_result, export_batch]
