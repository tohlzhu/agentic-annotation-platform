"""aap: one entry point for the platform's processes and batch operations.

  aap worker   [--queues agent,eval,io]          Temporal workers
  aap tools    [--host --port]                   MCP bag-tool server
  aap gateway  --config gateway.yaml             model gateway
  aap prep     --name ... [--a2d2-root|--comma-chunk]   convert datasets to indexed MCAP bags
  aap submit   --batch-id B --manifest M --recipe recipes/scene-event-tagging [--wait]
  aap status | pause | resume  --batch-id B
  aap review   --task-id T --recipe-version V (--accept|--reject) [--note ...]
  aap report   --batch-id B --recipe-version V   aggregate metrics and cost from the ledger
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import sys

# USD per million tokens; DeepSeek-V4.1-Flash, Foundry Global Standard (checked 2026-12). Override per backend.
DEFAULT_PRICES = {"in": 0.30, "cached": 0.006, "out": 1.20}


async def _client():
    from temporalio.client import Client

    return await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"),
                                namespace=os.environ.get("TEMPORAL_NAMESPACE", "default"))


def _manifest_uri(value: str) -> str:
    from aap import storage

    return value if "://" in value or value.startswith("/") else storage.uri(value)


async def submit(a) -> dict:
    from temporalio.common import WorkflowIDReusePolicy

    from aap import recipes
    from aap.workflows import AGENT_QUEUE, BatchWorkflow

    rv = recipes.load(a.recipe)["recipe_version"]
    inp = {"batch_id": a.batch_id, "manifest_uri": _manifest_uri(a.manifest), "recipe_version": rv,
           "shard_size": a.shard_size, "bag_window": a.bag_window, "shard_concurrency": a.shard_concurrency,
           "shards_per_run": a.shards_per_run, "review_wait_s": a.review_wait_s, "export": not a.no_export}
    client = await _client()
    handle = await client.start_workflow(BatchWorkflow.run, inp, id=f"batch/{a.batch_id}", task_queue=AGENT_QUEUE,
                                         id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE)
    out = {"workflow_id": handle.id, "run_id": handle.result_run_id, "recipe_version": rv}
    if a.wait:
        out["result"] = await handle.result()
    return out


async def control(a) -> dict:
    client = await _client()
    handle = client.get_workflow_handle(f"batch/{a.batch_id}")
    if a.cmd != "status":
        await handle.signal(a.cmd)
    progress = await handle.query("progress")
    desc = await handle.describe()
    return {"status": desc.status.name if desc.status else None, **progress}


async def review(a) -> dict:
    client = await _client()
    wid = f"bag/{a.recipe_version}/{a.task_id}"
    await client.get_workflow_handle(wid).signal("review_decision", {"accept": a.accept, "note": a.note or ""})
    return {"workflow_id": wid, "accept": a.accept}


def _stats(values: list[float]) -> dict:
    if not values:
        return {}
    v = sorted(values)
    return {"mean": round(statistics.fmean(v), 2), "p50": v[len(v) // 2], "p95": v[min(len(v) - 1, int(len(v) * 0.95))],
            "max": v[-1]}


async def report(a) -> dict:
    from datetime import datetime

    from aap import results

    recs = await results.batch_records(a.batch_id, a.recipe_version)
    if not recs:
        return {"batch_id": a.batch_id, "tasks": 0}
    prices = {"in": a.price_in, "cached": a.price_cached, "out": a.price_out}

    def tokens(r: dict, k: str) -> int:
        return sum((r["usage"].get(part) or {}).get(k, 0) for part in ("agent", "eval"))

    def cost(r: dict) -> float:
        cached = tokens(r, "cached_tokens")
        return ((tokens(r, "prompt_tokens") - cached) * prices["in"] + cached * prices["cached"]
                + tokens(r, "completion_tokens") * prices["out"]) / 1e6

    def count(key, rows=recs) -> dict:
        out: dict = {}
        for r in rows:
            k = key(r)
            out[k] = out.get(k, 0) + 1
        return dict(sorted(out.items(), key=lambda kv: str(kv[0])))

    tools: dict = {}
    for r in recs:
        for t in r["tool_log"]:
            tools[t["tool"]] = tools.get(t["tool"], 0) + 1
    finished = [r for r in recs if r["status"] != "failed"]
    start = min(datetime.fromisoformat(r["started_at"]) for r in recs)
    end = max(datetime.fromisoformat(r["finished_at"]) for r in recs)
    minutes = max((end - start).total_seconds() / 60, 1e-9)
    total_cost = sum(cost(r) for r in recs)
    evidence_cited = [r for r in finished if r.get("annotation")
                      and not ((r.get("evaluation") or {}).get("checks") or {}).get("evidence")]
    out = {
        "batch_id": a.batch_id, "recipe_version": a.recipe_version, "tasks": len(recs),
        "status": count(lambda r: r["status"]),
        "verdict": count(lambda r: (r.get("evaluation") or {}).get("verdict")),
        "errors": count(lambda r: r["error"]["type"], [r for r in recs if r.get("error")]),
        "attempts": count(lambda r: r["attempts"]),
        "schema_valid": sum(r.get("annotation") is not None for r in recs),
        "evidence_verified": len(evidence_cited),
        "judged": sum(bool((r.get("evaluation") or {}).get("judge")) for r in recs),
        "steps": _stats([r["steps"] for r in finished]),
        "images": _stats([r["images"] for r in finished]),
        "tool_calls": tools,
        "beyond_initial_frames": sum(any(t["tool"] != "get_bag_overview" for t in r["tool_log"]) for r in finished),
        "prompt_tokens": _stats([tokens(r, "prompt_tokens") for r in finished]),
        "completion_tokens": _stats([tokens(r, "completion_tokens") for r in finished]),
        "cached_tokens_total": sum(tokens(r, "cached_tokens") for r in recs),
        "elapsed_s": _stats([r["elapsed_s"] for r in finished]),
        "wall_minutes": round(minutes, 2), "tasks_per_minute": round(len(recs) / minutes, 2),
        "cost_usd": round(total_cost, 4), "cost_per_task_usd": round(total_cost / len(recs), 6),
        "prices_usd_per_mtok": prices,
    }
    return out


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    passthrough = {"worker": "aap.worker", "tools": "aap.tools.mcp_server", "gateway": "aap.gateway.__main__",
                   "prep": "aap.prep.job"}
    if argv and argv[0] in passthrough:
        import importlib

        mod = importlib.import_module(passthrough[argv[0]])
        sys.argv = [f"aap {argv[0]}", *argv[1:]]
        return mod.main() or 0

    p = argparse.ArgumentParser(prog="aap", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("submit", help="start a BatchWorkflow")
    s.add_argument("--batch-id", required=True)
    s.add_argument("--manifest", required=True, help="URI, or a path under AAP_DATA_ROOT (manifests/x.txt)")
    s.add_argument("--recipe", required=True, help="recipe directory; must match what the workers loaded")
    s.add_argument("--shard-size", type=int, default=500)
    s.add_argument("--bag-window", type=int, default=50, help="concurrent bag workflows per shard")
    s.add_argument("--shard-concurrency", type=int, default=2)
    s.add_argument("--shards-per-run", type=int, default=20, help="continue-as-new after this many shards")
    s.add_argument("--review-wait-s", type=float, default=0, help="how long a REVIEW task waits for a decision")
    s.add_argument("--no-export", action="store_true")
    s.add_argument("--wait", action="store_true")
    for name in ("status", "pause", "resume"):
        sub.add_parser(name).add_argument("--batch-id", required=True)
    r = sub.add_parser("review", help="send a review decision to a waiting bag workflow")
    r.add_argument("--task-id", required=True)
    r.add_argument("--recipe-version", required=True)
    g = r.add_mutually_exclusive_group(required=True)
    g.add_argument("--accept", dest="accept", action="store_true")
    g.add_argument("--reject", dest="accept", action="store_false")
    r.add_argument("--note")
    rep = sub.add_parser("report", help="aggregate metrics for a batch")
    rep.add_argument("--batch-id", required=True)
    rep.add_argument("--recipe-version", required=True)
    rep.add_argument("--price-in", type=float, default=DEFAULT_PRICES["in"])
    rep.add_argument("--price-cached", type=float, default=DEFAULT_PRICES["cached"])
    rep.add_argument("--price-out", type=float, default=DEFAULT_PRICES["out"])
    a = p.parse_args(argv)
    fn = {"submit": submit, "status": control, "pause": control, "resume": control, "review": review,
          "report": report}[a.cmd]
    print(json.dumps(asyncio.run(fn(a)), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
