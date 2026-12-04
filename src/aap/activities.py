"""Temporal activities outside the agent graph: batch planning, evaluation, commit and export."""

from __future__ import annotations

import asyncio

from temporalio import activity

from aap import evaluator, recipes, results, storage


def shard_uri(batch_id: str, index: int) -> str:
    return storage.uri("manifests", "batches", batch_id, f"shard-{index:05d}.txt")


def _read_lines(target: str) -> list[str]:
    lines = storage.read_bytes(target).decode().splitlines()
    return [x.strip() for x in lines if x.strip() and not x.lstrip().startswith("#")]


@activity.defn
async def plan_shards(inp: dict) -> dict:
    """Split a manifest (one task id per line) into shard manifests; deterministic, so safe to retry."""
    tasks = await asyncio.to_thread(_read_lines, inp["manifest_uri"])
    size = inp["shard_size"]
    shards = [tasks[i:i + size] for i in range(0, len(tasks), size)]
    for i, shard in enumerate(shards):
        await asyncio.to_thread(storage.write_bytes, shard_uri(inp["batch_id"], i), ("\n".join(shard) + "\n").encode())
    return {"n_tasks": len(tasks), "n_shards": len(shards)}


@activity.defn
async def load_shard(target: str) -> list[str]:
    return await asyncio.to_thread(_read_lines, target)


@activity.defn
async def evaluate_annotation(inp: dict) -> dict:
    info = activity.info()
    return await evaluator.evaluate(recipes.get(inp["recipe_version"]), inp["task_id"], inp["bag_id"],
                                    inp["annotation"], inp["evidence"], inp["attempt"],
                                    run_id=f"{info.workflow_id}/{info.workflow_run_id}")


@activity.defn
async def commit_result(record: dict) -> dict:
    return await results.commit(record)


@activity.defn
async def export_batch(inp: dict) -> dict:
    return await results.export_batch(inp["batch_id"], inp["recipe_version"])


EVAL_ACTIVITIES = [evaluate_annotation]
IO_ACTIVITIES = [plan_shards, load_shard, commit_result, export_batch]
