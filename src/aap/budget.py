"""Batch budget: a task is admitted before it starts and settled when its result is committed.

Admission reserves the most the task can cost under its recipe limits, so spent + in flight never passes the
limit and a task that has started is never cut off halfway. State is one object per batch,
manifests/batches/{batch_id}/spend.json, written under the batch's lock; it exists once a budget was set and
counts from then on.
"""

from __future__ import annotations

import asyncio

from aap import results, storage


def _uri(batch: str) -> str:
    return results.batch_prefix(batch) + "/spend.json"


def state(batch: str) -> dict | None:
    """{"spent": usd, "pending": {task_id: reserved usd}}, or None for a batch without a budget."""
    return results.read_json(_uri(batch))


async def reserve(batch: str, task: str, usd: float, limit: float) -> str:
    """ok, wait (tasks in flight may leave enough once they settle) or full (they cannot)."""
    async with results.locked("budget/" + batch):
        now = await asyncio.to_thread(state, batch) or {"spent": 0.0, "pending": {}}
        others = sum(v for k, v in now["pending"].items() if k != task)
        if now["spent"] + usd > limit:
            return "full"
        if now["spent"] + others + usd > limit:
            return "wait"
        now["pending"][task] = usd
        await asyncio.to_thread(storage.write_bytes, _uri(batch), results.encoded(now))
        return "ok"


async def settle(batch: str, task: str, usd: float) -> None:
    """Replace the task's reservation with what it cost. Repeating it changes nothing."""
    if not await asyncio.to_thread(storage.exists, _uri(batch)):
        return
    async with results.locked("budget/" + batch):
        now = await asyncio.to_thread(state, batch)
        if now["pending"].pop(task, None) is not None:
            now["spent"] = round(now["spent"] + usd, 8)
            await asyncio.to_thread(storage.write_bytes, _uri(batch), results.encoded(now))
