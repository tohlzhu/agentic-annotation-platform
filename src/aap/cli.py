"""aap: one entry point for the platform's processes and batch operations.

  aap worker   [--queues control,agent,eval,io]  Temporal workers
  aap tools    [--host --port]                   MCP bag-tool server
  aap gateway  --config gateway.yaml             model gateway
  aap prep     --name ... [--a2d2-root|--comma-chunk]   convert datasets to indexed MCAP bags
  aap submit   --batch-id B --manifest M --recipe recipes/scene-event-tagging [--wait]
  aap status | pause | resume  --batch-id B
  aap review   --task-id T --recipe-version V (--accept|--reject) [--note ...]
                 a waiting task gets a signal; a finished needs_review task is updated in the ledger
  aap export   --batch-id B --recipe-version V   (re-)export the batch to Iceberg, e.g. after reviews
  aap report   --batch-id B --recipe-version V   aggregate metrics and cost from the ledger
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import sys
from collections import Counter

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
    from aap import recipes
    spec = recipes.load(a.recipe)
    active=recipes.load_all()
    rv = spec["recipe_version"]
    if rv not in active:
        raise ValueError("Recipe is not active")
    if recipes.get(rv)["digest"] != spec["digest"]:
        raise ValueError("Worker recipe mismatch")
    inp = {"batch_id": a.batch_id, "manifest_uri": _manifest_uri(a.manifest), "recipe_version": rv,
           "shard_size": a.shard_size, "bag_window": a.bag_window, "shard_concurrency": a.shard_concurrency,
           "shards_per_run": a.shards_per_run, "review_wait_s": a.review_wait_s, "export": not a.no_export}
    models=await deployments(spec)
    inp.update(actor=os.getenv("AAP_ACTOR","cli"),versioned=True, strict=True,
               project=os.getenv("AAP_PROJECT","default"),budget=getattr(a,"budget",None),
               model_version=models[spec["model_alias"]].deployment,judge_version=models[spec["judge_alias"]].deployment)
    return await start_batch(inp, wait=a.wait, retry=getattr(a,"retry_failed",False))


async def deployment(spec):
    return (await deployments(spec))[spec["model_alias"]].deployment


async def deployments(spec):
    from types import SimpleNamespace

    from aap import llm
    from aap.tools import client as tools
    async with asyncio.timeout(20):
        contract=await tools.specs(spec["tools"])
    if {fn["function"]["name"] for fn in contract}!=set(spec["tools"]):
        raise ValueError("Missing MCP tools")
    pinned = os.getenv("AAP_MODEL_VERSION")
    if not os.getenv("MODEL_GATEWAY_BASE_URL"):
        if pinned:
            return {spec["model_alias"]:SimpleNamespace(deployment=pinned),
                    spec["judge_alias"]:SimpleNamespace(deployment=os.getenv("AAP_JUDGE_VERSION",pinned))}
        raise ValueError("Configure MODEL_GATEWAY_BASE_URL or pin AAP_MODEL_VERSION")
    async with asyncio.timeout(20):
        models = {m.id:m for m in (await llm.client().models.list()).data}
    for alias in (spec["model_alias"],spec["judge_alias"]):
        if alias not in models:
            raise ValueError(f"Unavailable model alias {alias}")
    actual = getattr(models[spec["model_alias"]],"deployment",None)
    if pinned and actual and pinned != actual:
        raise ValueError("Configured model version does not match gateway")
    if not actual and not pinned:
        raise ValueError("Pin AAP_MODEL_VERSION for external gateways")
    models[spec["model_alias"]].deployment=actual or pinned
    judge=models[spec["judge_alias"]]
    judge.deployment=getattr(judge,"deployment",None) or os.getenv("AAP_JUDGE_VERSION",pinned)
    if not judge.deployment:
        raise ValueError("Pin AAP_JUDGE_VERSION for external gateways")
    return models


async def start_batch(inp, *, wait=False, retry=False, client=None):
    from temporalio.common import WorkflowIDReusePolicy
    from temporalio.exceptions import WorkflowAlreadyStartedError

    from aap import activities, results
    from aap.workflows import CONTROL_QUEUE, BatchWorkflow

    batch = inp["batch_id"]
    plan = await activities.freeze(inp)
    wid = "batch/"+batch
    out = {"workflow_id":wid,"recipe_version":plan["recipe_version"]}
    client = client or await _client()
    async with results.locked("start/"+batch):
        prior = results.receipt(batch)
        if prior and not retry:
            return {**out,"existing":True,"result":{"export":prior}}
        if retry and prior and "failed" not in prior["counts"]:
            return {**out,"existing":True,"result":{"export":prior}}
        try:
            handle = await client.start_workflow(
                BatchWorkflow.run,{**inp,"retry":retry,"frozen":plan["submission_digest"]},id=wid,
                task_queue=CONTROL_QUEUE,id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE)
        except WorkflowAlreadyStartedError:
            handle = client.get_workflow_handle(wid)
        out["run_id"] = handle.result_run_id
    if wait:
        out["result"] = await handle.result()
    return out


async def control(a) -> dict:
    client = await _client()
    handle = client.get_workflow_handle(f"batch/{a.batch_id}")
    if a.cmd == "resume" and getattr(a,"budget",None):
        await handle.signal(a.cmd,a.budget)
    elif a.cmd != "status":
        await handle.signal(a.cmd)
    progress = await handle.query("progress")
    desc = await handle.describe()
    # The batch counts only finished shards; add what the running ones have done and still hold in their queues.
    counts, queued = Counter(), 0
    for wid in progress.get("running_shards", []):
        shard = await client.get_workflow_handle(wid).query("progress")
        counts.update(shard["counts"])
        queued += shard["queued"]
    return {"status": desc.status.name if desc.status else None, **progress,
            "running": {"counts": dict(counts), "queued": queued}}


async def review(a) -> dict:
    """Signal the task's workflow while it waits for a decision; otherwise review its committed result."""
    from temporalio.client import WorkflowExecutionStatus
    from temporalio.service import RPCError, RPCStatusCode

    from aap import results

    client = await _client()
    wid = f"bag/{a.recipe_version}/{a.task_id}"
    decision = {"accept": a.accept, "note": a.note or ""}
    handle = client.get_workflow_handle(wid)
    try:
        running = (await handle.describe()).status == WorkflowExecutionStatus.RUNNING
    except RPCError as e:
        if e.status != RPCStatusCode.NOT_FOUND:
            raise
        running = False  # expired from retention: the ledger still has the result
    if running:
        if getattr(a,"revision",None) not in (None,0):
            raise ValueError("Expected zero for a live review")
        if getattr(a,"operation_id",None):
            decision.update(actor=os.getenv("AAP_ACTOR","cli"),operation_id=a.operation_id)
        phase = await handle.query("phase")
        if phase != "review":
            raise SystemExit(f"{wid} is still running (phase {phase!r}); review it once it has finished")
        try:
            await handle.signal("review_decision", decision)
            if (await handle.result())["status"] != "needs_review":
                saved=await results.current(a.recipe_version,a.task_id)
                if not saved or saved.get("review")!=decision:
                    raise ValueError("Another decision won the review")
                return {"workflow_id": wid, "via": "signal", "accept": a.accept,"revision":saved["revision"]}
        except RPCError as e:
            if e.status != RPCStatusCode.NOT_FOUND:
                raise
            # the wait timed out meanwhile and the workflow closed
    out = await results.apply_review(a.task_id, a.recipe_version, decision,
                                     expected_revision=getattr(a,"revision",None),
                                     operation_id=getattr(a,"operation_id",None),actor=os.getenv("AAP_ACTOR","cli"))
    return {"workflow_id": wid, "via": "ledger", **out,
            "next": "re-export the batch with aap export to update the lake"}


async def export(a) -> dict:
    from aap import results

    return await results.export_batch(a.batch_id, a.recipe_version)


def _stats(values: list[float]) -> dict:
    if not values:
        return {}
    v = sorted(values)
    return {"mean": round(statistics.fmean(v), 2), "p50": v[len(v) // 2], "p95": v[min(len(v) - 1, int(len(v) * 0.95))],
            "max": v[-1]}


async def report(a) -> dict:
    from datetime import datetime

    from aap import recipes, results

    prices = {"in": a.price_in, "cached": a.price_cached, "out": a.price_out}

    def tokens(r: dict, k: str) -> int:
        return sum((r["usage"].get(part) or {}).get(k, 0) for part in ("agent", "eval"))

    def cost(r: dict) -> float:
        cached = tokens(r, "cached_tokens")
        return ((tokens(r, "prompt_tokens") - cached) * prices["in"] + cached * prices["cached"]
                + tokens(r, "completion_tokens") * prices["out"]) / 1e6

    def counts(c: Counter) -> dict:
        return dict(sorted(c.items(), key=lambda kv: str(kv[0])))

    # Aggregated shard by shard; per-task numbers are kept only as the series the percentiles need.
    c = {k: Counter() for k in ("status", "verdict", "errors", "attempts", "tool_calls")}
    series: dict[str, list] = {k: [] for k in ("steps", "images", "prompt_tokens", "completion_tokens",
                                                "elapsed_s")}
    n = executed = schema_valid = evidence_verified = judged = beyond = cached_total = 0
    total_cost, start, end = 0.0, None, None
    delivery = results.receipt(a.batch_id,getattr(a,"revision",None))
    if results.batch_plan(a.batch_id)["recipe_version"] != a.recipe_version:
        raise ValueError("Recipe mismatch")
    if getattr(a,"revision",None) and not delivery:
        raise ValueError("Unknown delivery revision")
    records = (results.snapshot_records(a.batch_id,delivery) if delivery
               else results.batch_records(a.batch_id,a.recipe_version))
    reused, simulated, unknown, reviewed = 0.0, 0.0, 0, 0
    calls = []
    async for chunk in records:
        for r in chunk:
            n += 1
            reviewed += int(bool(r.get("review")) or r["status"]=="needs_review")
            evaluation = r.get("evaluation") or {}
            c["status"][r["status"]] += 1
            c["verdict"][evaluation.get("verdict")] += 1
            c["attempts"][r["attempts"]] += 1
            if r.get("error"):
                c["errors"][r["error"]["type"]] += 1
            c["tool_calls"].update(t["tool"] for t in r["tool_log"])
            schema_valid += bool(r.get("annotation") and not recipes.validate_annotation(
                r.get("recipe") or recipes.get(a.recipe_version), r["annotation"], r.get("duration_s") or 0))
            judged += bool(evaluation.get("judge"))
            cached_total += tokens(r, "cached_tokens")
            for past in results.history(r):
                if past.get("operation",{}).get("type") == "review":
                    continue
                events = list(past.get("calls",[]))
                judge = (past.get("evaluation") or {}).get("usage",{})
                if judge.get("_details"):
                    events.append({"phase":"judge",**judge["_details"]})
                billed = (sum(e.get("cost_usd",0) for e in events)
                          if any("cost_usd" in e for e in events) else cost(past))
                if past.get("batch_id")==a.batch_id:
                    total_cost += billed
                    simulated += sum(e.get("simulation_usd",0) for e in events)
                    unknown += int((past.get("error") or {}).get("type") == "UsageUnknown" or bool(judge.get("unknown")))
                    calls.extend(events)
                else:
                    reused += billed
            if r["status"] != "failed":
                evidence_verified += bool(r.get("annotation") and not (evaluation.get("checks") or {}).get("evidence"))
                beyond += any(t.get("phase")=="agent" and t["ok"] and t["tool"] != "get_bag_overview"
                              for t in r["tool_log"])
                for k, v in (("steps", r["steps"]), ("images", r["images"]),
                             ("prompt_tokens", tokens(r, "prompt_tokens")),
                             ("completion_tokens", tokens(r, "completion_tokens")), ("elapsed_s", r["elapsed_s"])):
                    series[k].append(v)
            if r.get("batch_id") == a.batch_id:  # not a result reused from an earlier batch
                executed += 1
                s, e = datetime.fromisoformat(r["started_at"]), datetime.fromisoformat(r["finished_at"])
                start, end = min(start or s, s), max(end or e, e)
    reconciliation=None
    if getattr(a,"reconcile",False):
        from aap import llm
        journal=await llm.client().get("/billing/"+a.batch_id,cast_to=dict)
        known={event.get("request_id") for event in calls}
        recorded={event["request_id"] for event in journal["events"]}
        reconciliation={"only_in_gateway":sorted(recorded-known),"only_in_results":sorted(known-recorded-{None}),
                        "pending":journal["pending"],"gateway_usd":journal["cost_usd"],
                        "difference_usd":round(journal["cost_usd"]-total_cost,8)}
    planned = (await asyncio.to_thread(results.batch_plan, a.batch_id))["n_tasks"]
    minutes = max((end - start).total_seconds() / 60, 1e-9) if executed else None
    return {
        "batch_id": a.batch_id, "recipe_version": a.recipe_version, "planned": planned, "tasks": n,
        "missing": planned - n, "executed": executed,
        "status": counts(c["status"]), "verdict": counts(c["verdict"]), "errors": counts(c["errors"]),
        "attempts": counts(c["attempts"]),
        "schema_valid": schema_valid, "evidence_verified": evidence_verified, "judged": judged,
        "steps": _stats(series["steps"]), "images": _stats(series["images"]),
        "tool_calls": counts(c["tool_calls"]), "beyond_initial_frames": beyond,
        "prompt_tokens": _stats(series["prompt_tokens"]), "completion_tokens": _stats(series["completion_tokens"]),
        "cached_tokens_total": cached_total, "elapsed_s": _stats(series["elapsed_s"]),
        # Wall time from the first start to the last finish of the tasks executed under this batch id.
        "wall_minutes": round(minutes, 2) if minutes else None,
        "tasks_per_minute": round(executed / minutes, 2) if minutes else None,
        "cost_usd": round(total_cost, 8), "cost_per_task_usd": round(total_cost / n, 8) if n else None,
        "cost_per_accepted_usd":total_cost/c["status"]["accepted"] if c["status"]["accepted"] else None,
        "review_rate":reviewed/n if n else None, "review_backlog":c["status"]["needs_review"],
        "calls_by_backend":counts(Counter(e.get("backend","unmetered") for e in calls if not e.get("error"))),
        "blocked_or_failed_calls":counts(Counter(e["error"] for e in calls if e.get("error"))),
        "unknown_charges":unknown, "simulated_usd":simulated, "reused_usd":reused,
        "reconciliation":reconciliation,"delivery":delivery,"call_count":sum(1 for e in calls if not e.get("error")),"retries":sum(e.get("attempt",1)-1 for e in calls),
        "prices_usd_per_mtok": prices,
    }


def _positive_int(value: str) -> int:
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError(f"must be a positive integer, got {value}")
    return n


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    passthrough = {"worker": "aap.worker", "tools": "aap.tools.mcp_server", "gateway": "aap.gateway.__main__",
                   "prep": "aap.prep.job","demo":"aap.demo","web":"aap.web","quality":"aap.quality"}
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
    s.add_argument("--shard-size", type=_positive_int, default=500)
    s.add_argument("--bag-window", type=_positive_int, default=50, help="concurrent bag workflows per shard")
    s.add_argument("--shard-concurrency", type=_positive_int, default=2)
    s.add_argument("--shards-per-run", type=_positive_int, default=20, help="continue-as-new after this many shards")
    s.add_argument("--review-wait-s", type=float, default=0,
                   help="how long a REVIEW task waits for a decision (it holds a bag-window slot meanwhile); "
                        "by default it is committed as needs_review for post-hoc review")
    s.add_argument("--no-export", action="store_true")
    s.add_argument("--budget",type=float)
    s.add_argument("--retry-failed",action="store_true")
    s.add_argument("--wait", action="store_true")
    for name in ("status", "pause", "resume"):
        command = sub.add_parser(name)
        command.add_argument("--batch-id",required=True)
        if name == "resume":
            command.add_argument("--budget",type=float)
    r = sub.add_parser("review", help="accept or reject a task waiting for review or committed as needs_review")
    r.add_argument("--task-id", required=True)
    r.add_argument("--recipe-version", required=True)
    g = r.add_mutually_exclusive_group(required=True)
    g.add_argument("--accept", dest="accept", action="store_true")
    g.add_argument("--reject", dest="accept", action="store_false")
    r.add_argument("--note")
    r.add_argument("--revision",type=int)
    r.add_argument("--operation-id")
    ex = sub.add_parser("export", help="(re-)export a batch to the Iceberg table")
    ex.add_argument("--batch-id", required=True)
    ex.add_argument("--recipe-version", required=True)
    rep = sub.add_parser("report", help="aggregate metrics for a batch")
    rep.add_argument("--revision",type=int)
    rep.add_argument("--reconcile",action="store_true",help="Compare recorded charges with the current gateway journal")
    rep.add_argument("--batch-id", required=True)
    rep.add_argument("--recipe-version", required=True)
    rep.add_argument("--price-in", type=float, default=DEFAULT_PRICES["in"])
    rep.add_argument("--price-cached", type=float, default=DEFAULT_PRICES["cached"])
    rep.add_argument("--price-out", type=float, default=DEFAULT_PRICES["out"])
    a = p.parse_args(argv)
    fn = {"submit": submit, "status": control, "pause": control, "resume": control, "review": review,
          "export": export, "report": report}[a.cmd]
    print(json.dumps(asyncio.run(fn(a)), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
