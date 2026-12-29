"""Project-scoped operator API and browser client for a single isolated AAP deployment."""

import argparse
import asyncio
import base64
import json
import os
import time
import uuid
from collections import Counter
from datetime import timedelta
from pathlib import Path
from typing import Annotated

import jwt
import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware
from temporalio.service import RPCError, RPCStatusCode

from aap import activities, budget, candidates, cli, llm, quality, recipes, results, storage, stub, traffic
from aap.tools import bagtools

ASSETS = Path(__file__).with_name("static")
ID = r"^[a-zA-Z0-9][a-zA-Z0-9_.+-]{0,95}$"


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid")
    batch_id: str = Field(pattern=ID)
    dataset: str = Field(pattern=ID)
    recipe: str
    clips: list[str] = []
    budget: float = Field(gt=0, le=300)
    concurrency: int = Field(default=4, ge=1, le=64)
    wait_s: int = Field(default=0, ge=0, le=3600)
    scenario: str | None = Field(default=None, pattern=ID)
    fault: bool = False
    hold: list[str] = []   # clips that wait for a person before the first model turn
    policy: str = Field(default="manual", pattern="^(automatic|manual)$")
    submission_key: str | None = Field(default=None, pattern=ID)


class Action(BaseModel):
    model_config = ConfigDict(extra="forbid")
    operation_id: str = Field(pattern=ID)
    revision: int | None = Field(default=None, ge=0)
    budget: float | None = Field(default=None, gt=0, le=300)
    note: str = Field(default="", max_length=500)
    annotation: dict | None = None


class Feedback(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=1)
    task_id: str = Field(pattern=ID)
    case_id: str = Field(pattern=ID)
    kind: str = Field(pattern="^(evaluation|log_sim|world_sim)$")
    training_snapshot: str = Field(min_length=1, max_length=256)
    model_version: str = Field(min_length=1, max_length=128)
    outcome: str = Field(min_length=1, max_length=512)
    verification_start_ns: int | None = None
    verification_end_ns: int | None = None


def put(path, obj):
    storage.write_bytes(path, results.encoded(obj))


def audit(actor, action, resource, **details):
    event = {"actor": actor, "action": action, "resource": resource, "time": time.time(), **details}
    put(storage.uri("audit", str(time.time_ns()) + "-" + uuid.uuid4().hex + ".json"), event)


def members(plan):
    for index, checksum in enumerate(plan["shard_hashes"]):
        group = results.read_json(results.shard_uri(plan["shard_prefix"], index))
        if results.digest(group) != checksum:
            raise ValueError("Shard digest mismatch")
        yield from group


def project_plan(batch, project):
    plan = results.read_json(results.batch_prefix(batch) + "/plan.json")
    if not plan or plan.get("project") != project:
        raise HTTPException(404, "Unknown batch")
    return plan


def registered(name):
    storage.check_id(name)
    if not name.endswith(".jsonl"):
        raise ValueError("Select a registered JSONL dataset")
    lines = storage.read_lines(storage.uri("manifests", name))
    return [json.loads(line) for line in lines]


async def describe(client, batch):
    handle = client.get_workflow_handle("batch/" + batch)
    try:
        info = await handle.describe()
        times = {"started_at": info.start_time.isoformat(),
                 "closed_at": info.close_time.isoformat() if info.close_time else None}
        if info.status.name == "RUNNING":
            progress = await handle.query("progress")
            return {**times, "state": "paused" if progress["paused"] else "running", "progress": progress}
        return {**times, "state": info.status.name.lower()}
    except RPCError as exc:
        if exc.status != RPCStatusCode.NOT_FOUND:
            raise
        return {"state": "completed" if results.receipt(batch) else "unavailable"}


def publication(batch):
    pointer = results.read_json(results.batch_prefix(batch) + "/publication.json", {})
    if pointer.get("active"):
        return results.receipt(batch, pointer["revision"])


def check_member(plan, task):
    if not any(m["task_id"] == task for m in members(plan)):
        raise HTTPException(404, "Unknown member")


async def task_record(client, plan, task):
    check_member(plan, task)
    rv = plan["recipe_version"]
    r = await results.current(rv, task)
    if r and r["status"] != "failed":
        return r
    handle = client.get_workflow_handle(f"bag/{rv}/{task}")
    try:
        if (await handle.describe()).status.name == "RUNNING":
            preview = await handle.query("preview")
            if preview:
                return preview
    except RPCError as exc:
        if exc.status != RPCStatusCode.NOT_FOUND:
            raise
    if not r:
        raise HTTPException(409, "Task is still running")
    return r


async def live_tasks(client, plan, progress) -> dict[str, dict]:
    """BagWorkflow.live of every task the batch is working on now, plus what an activity is being retried for."""

    async def progress_of(shard):
        try:
            return (await client.get_workflow_handle(shard).query("progress"))["active"]
        except RPCError as exc:
            if exc.status != RPCStatusCode.NOT_FOUND:
                raise
            return []

    async def live(task):
        handle = client.get_workflow_handle(f"bag/{plan['recipe_version']}/{task}")
        try:
            view = await handle.query("live", rpc_timeout=timedelta(seconds=5))
            pending = (await handle.describe()).raw_description.pending_activities
        except RPCError as exc:
            if exc.status == RPCStatusCode.NOT_FOUND:
                return None
            return {"phase": "unresponsive", "interventions": 0}   # no agent worker answers: the task waits for one
        failing = next((a for a in pending if a.attempt > 1 and a.HasField("last_failure")), None)
        return {**view, "retry": failing and {"attempt": failing.attempt, "reason": failing.last_failure.message[:200]}}

    shards = await asyncio.gather(*map(progress_of, progress["running_shards"]))
    active = [task for shard in shards for task in shard]
    return {task: view for task, view in zip(active, await asyncio.gather(*map(live, active))) if view}


def _row(m, r, batch, live):
    runs = [
        h
        for h in (results.history(r) if r else [])
        if h.get("operation", {}).get("type") == "execution" and h.get("batch_id") == batch
    ]
    calls = [c for h in runs for c in h.get("calls", [])]
    if live and live["phase"] != "done" and (not r or r["status"] == "failed"):
        state = {"review": "needs_review"}.get(live["phase"], live["phase"])
    else:
        live, state = None, r["status"] if r else "queued"
    return {
        "task": m["task_id"],
        "clip": m["source"].get("clip_id", m["bag_id"]),
        "bag": m["source"].get("bag_id", m["bag_id"]),
        "lines": m["lines"],
        "state": state,
        "live": live,
        "revision": 0 if live else (r or {}).get("revision", 0),
        "trace": (r or {}).get("trace_id"),
        "owner": (r or {}).get("batch_id"),
        "annotation": (r or {}).get("annotation"),
        "error": ((r or {}).get("error") or {}).get("type"),
        "elapsed": (r or {}).get("elapsed_s"),
        "human": bool(live["interventions"] if live else (r or {}).get("review") or (r or {}).get("interventions")),
        "attempts": [
            {"status": h["status"], "run": h.get("run_id"), "started_at": h.get("started_at"), "usd": results.cost(h)}
            for h in reversed(runs)
        ],
        "calls": sum(1 for c in calls if not c.get("error")) + (live or {}).get("calls", 0),
        "cost": sum(results.cost(h) for h in runs) + (live or {}).get("cost_usd", 0),
        "unknown": sum(h.get("unknown_calls", 0) for h in runs),
        "retries": sum(c.get("attempt", 1) - 1 for c in calls),
    }


async def overview(client, plan, details=False):
    batch = plan["batch_id"]
    prefix = results.batch_prefix(batch)
    status = await describe(client, batch)
    info = {
        "id": batch,
        "recipe": plan["recipe"]["name"],
        "model": plan["model_version"],
        "budget": plan["budget"],
        "n": plan["n_tasks"],
        "inputs": plan["input_rows"],
        "delivery": results.receipt(batch),
        "published": publication(batch),
        "archived": results.read_json(prefix + "/archive.json"),
        **status,
    }
    if not details:
        return info
    # Live state first: a task that commits in between then shows its result instead of vanishing.
    live = await live_tasks(client, plan, status["progress"]) if "progress" in status else {}
    groups = [group async for group in results.batch_records(batch, plan["recipe_version"])]
    records = {r["task_id"]: r for group in groups for r in group}
    revisions = [[r["artifact"] for r in group] for group in groups]
    rows = [_row(m, records.get(m["task_id"]), batch, live.get(m["task_id"])) for m in members(plan)]
    ops = storage.listdir(prefix + "/actions")
    return {
        **info,
        "rows": rows,
        "counts": dict(Counter(r["state"] for r in rows)),
        "cost": sum(r["cost"] for r in rows),
        "reserved": sum(((budget.state(batch) or {}).get("pending") or {}).values()),
        "retries": sum(r["retries"] for r in rows),
        "unknown": sum(r["unknown"] for r in rows),
        "stale": bool(info["delivery"] and results.digest(revisions) != info["delivery"]["digest"]),
        "actions": sorted(
            [results.read_json(prefix + "/actions/" + name) for name in ops],
            key=lambda op: op["time"],
            reverse=True,
        )[:30],
    }


def create_app(client=None, *, demo=False):
    project = storage.check_id(os.environ["AAP_PROJECT"])
    app = FastAPI(title="AAP", docs_url=None, redoc_url=None)
    if demo:
        app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost", "testserver"])
    else:
        keys = jwt.PyJWKClient(os.environ["AAP_JWKS_URL"])
        issuer, audience = os.environ["AAP_ISSUER"], os.environ["AAP_AUDIENCE"]
    catalog = recipes.load_all()
    if demo:
        catalog = {rv: s for rv, s in catalog.items() if s["name"] == "scene-event-tagging"}
    region = os.getenv("AAP_MODEL_REGION", "local")

    async def temporal():
        nonlocal client
        if client is None:
            client = await cli._client()
        return client

    @app.middleware("http")
    async def identity(request: Request, next_handler):
        url = request.url.path
        actor = "demo"
        request.state.roles = set()
        if request.method != "GET" and request.headers.get("sec-fetch-site") == "cross-site":
            return JSONResponse({"code": "origin_denied"}, 403)
        if not demo and url.startswith("/api/"):
            token = request.headers.get("authorization", "").removeprefix("Bearer ")
            try:
                key = await asyncio.to_thread(keys.get_signing_key_from_jwt, token)
                claims = jwt.decode(
                    token,
                    key.key,
                    algorithms=["RS256"],
                    issuer=issuer,
                    audience=audience,
                    options={"require": ["sub", "exp", "iss", "aud"]},
                )
                actor = results.digest([issuer, claims["sub"]])[:24]
            except jwt.PyJWTError:
                audit("unknown", "unauthenticated", request.method)
                return JSONResponse({"code": "unauthenticated"}, 401)
            role = "reader" if request.method == "GET" else "operator"
            if "/reviews/" in url:
                role = "reviewer"
            if url.endswith(("/publish", "/withdraw", "/archive")):
                role = "publisher"
            request.state.roles = set(claims.get("roles", []))
            if f"aap.{project}.{role}" not in request.state.roles:
                audit(actor, "access_denied", role)
                return JSONResponse({"code": "access_denied"}, 403)
        request.state.actor = actor
        response = await next_handler(request)
        response.headers.setdefault("Cache-Control", "no-store")
        if response.status_code in (403, 404):
            audit(actor, "resource_denied", request.method)
        return response

    @app.exception_handler(ValueError)
    async def conflict(_, exc):
        return JSONResponse({"code": "conflict", "detail": str(exc)}, 409)

    @app.exception_handler(FileNotFoundError)
    async def unavailable(_, exc):
        return JSONResponse({"code": "missing_input", "detail": "Registered input unavailable"}, 404)

    @app.exception_handler(RPCError)
    async def temporal_error(_, exc):
        return JSONResponse({"code": "workflow_unavailable", "detail": exc.status.name}, 503)

    def require(request, role):
        if not demo and f"aap.{project}.{role}" not in request.state.roles:
            raise HTTPException(403, "Role required")

    def visible(name):
        if demo and name not in ("driving.jsonl", "missing-index.jsonl") and not name.startswith("feedback-"):
            return []
        rows = registered(name)
        if demo:
            return (
                rows
                if all(r.get("dataset") == "track" and r.get("snapshot") == "synthetic-v1" for r in rows)
                else []
            )
        return rows if all(r.get("project") == project for r in rows) else []

    @app.get("/api/config")
    async def config():
        datasets = [
            n for n in storage.listdir(storage.uri("manifests")) if n.endswith(".jsonl") and visible(n)
        ]
        return {
            "project": project,
            "demo": demo,
            "region": region,
            "simulated": os.getenv("AAP_MODEL_VERSION") == stub.MODEL,
            "datasets": datasets,
            "recipes": {k: s["name"] for k, s in catalog.items()},
        }

    @app.get("/api/datasets/{name}")
    async def dataset(name: str):
        return [
            {
                "clip": r["clip_id"],
                "bag": r["bag_id"],
                "start_ns": str(r.get("start_ns", "")),
                "end_ns": str(r.get("end_ns", "")),
            }
            for r in visible(name)
        ]

    async def check(body):
        if body.recipe not in catalog:
            raise ValueError("Recipe unavailable")
        if body.fault and not demo:
            raise ValueError("Failure injection is available only in the demo")
        spec = catalog[body.recipe]
        model, judge = await cli.models(spec)
        rows = [r for r in visible(body.dataset) if not body.clips or r["clip_id"] in body.clips]
        if not rows or set(body.clips) - {r["clip_id"] for r in rows}:
            raise ValueError("Empty or incomplete selection")
        if set(body.hold) - {r["clip_id"] for r in rows}:
            raise ValueError("Checkpoints must be among the selected clips")
        if demo and body.dataset == "driving.jsonl":
            for row in rows:
                row["replica"] = body.scenario or body.batch_id
        issues, unique, sample_image = [], {}, None
        for row in rows:
            try:
                if not demo and (
                    region == "local"
                    or region != row.get("region")
                    or not row.get("license")
                    or row["license"] not in os.environ.get("AAP_ALLOWED_LICENSES", "").split(",")
                    or row.get("project") != project
                    or row.get("redacted") is not True
                ):
                    raise ValueError("Data policy requires project, redaction, region and allowed license")
                if not demo and not all(
                    row.get(k) for k in ("clock", "calibration", "snapshot", "dataset", "checksum")
                ):
                    raise ValueError("Registered data requires a source version, clock and calibration")
                member = await asyncio.to_thread(
                    candidates.resolve,
                    json.dumps(row),
                    {"model_version": model, "tools_version": "mcp-v2", "project": project},
                    materialize=False,
                )
                source = member["source"]
                if not unique:
                    meta = bagtools.manifest(member["bag_id"])
                    frames = await asyncio.to_thread(
                        bagtools.get_frames,
                        member["bag_id"],
                        source["cameras"][0],
                        (source["start_ns"] - meta["start_ns"]) / 1e9,
                        (source["end_ns"] - meta["start_ns"]) / 1e9,
                        max_frames=1,
                        max_side=360,
                    )
                    jpeg = await asyncio.to_thread(storage.read_bytes, frames["frames"][0]["uri"])
                    sample_image = base64.b64encode(jpeg).decode()
                unique[member["task_id"]] = source
            except (KeyError, ValueError, bagtools.ToolError) as exc:
                issues.append({"clip": row.get("clip_id"), "reason": str(exc)})
        total = len(unique)
        return {
            "model": model,
            "judge": judge,
            "count": total,
            "lines": len(rows),
            "duplicates": len(rows) - total - len(issues),
            "issues": issues,
            "sample": next(iter(unique.values()), None),
            "preview_jpeg": sample_image,
            "price": llm.price(),
            "input_limit": total * spec["budget"]["max_input_tokens"],
            "ceiling_usd": round(total * llm.task_ceiling(spec), 6),
        }, rows

    @app.post("/api/preflight")
    async def preflight(body: Submission):
        return (await check(body))[0]

    @app.post("/api/batches")
    async def submit(body: Submission, request: Request):
        actor = request.state.actor
        if body.policy == "automatic":
            require(request, "publisher")
        key = body.submission_key or body.batch_id
        identity = results.digest(body.model_dump())
        binding = storage.uri("submissions", key + ".json")
        async with results.locked("submission/" + key):
            old = results.read_json(binding)
            if old and old["identity"] != identity:
                raise ValueError("Submission key conflict")
            if old:
                saved = results.read_json(results.batch_prefix(body.batch_id) + "/plan.json")
                if saved and saved["parameters"].get("submission_key") != key:
                    raise ValueError("Batch bound to another submission")
                if saved and (await describe(await temporal(), body.batch_id))["state"] != "unavailable":
                    return {"id": body.batch_id, "existing": True}
                await cli.start_batch(old["input"], client=await temporal())
                return {"id": body.batch_id, "existing": True}
            if results.read_json(results.batch_prefix(body.batch_id) + "/plan.json"):
                raise ValueError("Batch already exists")
            pre, rows = await check(body)
            if pre["issues"]:
                raise HTTPException(422, pre["issues"])
            source = storage.uri("submissions", results.digest(rows) + ".jsonl")
            storage.write_bytes(source, b"".join(results.encoded(r) + b"\n" for r in rows))
            inp = {
                "batch_id": body.batch_id,
                "manifest_uri": source,
                "recipe_version": body.recipe,
                "actor": actor,
                "submission_key": key,
                "budget": body.budget,
                "model_version": pre["model"],
                "judge_version": pre["judge"],
                "project": project,
                "strict": True,
                "versioned": True,
                "policy": body.policy,
                "shard_size": 100,
                "bag_window": body.concurrency,
                "review_wait_s": body.wait_s,
                "fault": body.fault,
                "hold": body.hold,
            }
            put(binding, {"identity": identity, "input": inp})
            await cli.start_batch(inp, client=await temporal())
            put(
                storage.uri("scratch", body.batch_id, "preview.json"),
                {k: v for k, v in pre.items() if k != "preview_jpeg"},
            )
            audit(actor, "submit", body.batch_id)
            return {"id": body.batch_id, "existing": False}

    @app.get("/api/batches")
    async def batches(offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=200)):
        items = []
        for b in storage.listdir(storage.uri("manifests", "batches")):
            plan = results.read_json(results.batch_prefix(b) + "/plan.json")
            if plan and plan.get("project") == project:
                items.append(plan)
        return [await overview(await temporal(), p) for p in items[offset : offset + limit]]

    @app.get("/api/batches/{batch}")
    async def detail(
        batch: str, state: str = "", offset: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=500)
    ):
        plan = project_plan(batch, project)
        view = await overview(await temporal(), plan, True)
        rows = [r for r in view["rows"] if not state or r["state"] == state]
        return {**view, "rows": rows[offset : offset + limit], "matched": len(rows)}

    @app.get("/api/batches/{batch}/changes")
    async def changes(batch: str, before: int = Query(ge=1), after: int = Query(ge=1)):
        project_plan(batch, project)

        async def records(revision):
            delivery = results.receipt(batch, revision)
            if not delivery:
                raise ValueError("Unknown delivery revision")
            return {
                r["task_id"]: {
                    "clip": r["source"]["clip_id"],
                    "status": r["status"],
                    "revision": r["revision"],
                    "labels": sorted(quality.labels(r.get("annotation"))),
                }
                async for group in results.snapshot_records(batch, delivery)
                for r in group
            }

        old, new = await records(before), await records(after)
        return [
            {"task": k, "before": old.get(k), "after": new.get(k)}
            for k in sorted(old.keys() | new.keys())
            if old.get(k) != new.get(k)
        ]

    @app.get("/api/batches/{batch}/receipts")
    async def receipts(batch: str):
        project_plan(batch, project)
        last = results.receipt(batch)
        return [results.receipt(batch, v) for v in range(1, (last or {}).get("revision", 0) + 1)]

    @app.get("/api/batches/{batch}/results")
    async def read_results(batch: str, revision: int | None = None, training: bool = False):
        project_plan(batch, project)
        receipt = publication(batch) if training else results.receipt(batch, revision)
        if not receipt or (revision and receipt["revision"] != revision):
            raise ValueError("No matching delivery")
        rows = [
            {
                "task_id": r["task_id"],
                "source": r["source"],
                "status": r["status"],
                "annotation": r["annotation"],
                "revision": r["revision"],
                "review": r.get("review"),
                "trace_id": r.get("trace_id"),
            }
            async for group in results.snapshot_records(batch, receipt)
            for r in group
            if not training or r["status"] == "accepted"
        ]
        return {"receipt": receipt, "rows": rows}

    @app.get("/api/labels")
    async def find_labels(
        label: Annotated[list[str], Query(min_length=1)],
        taxonomy: str = "",
        limit: int = Query(100, ge=1, le=500),
    ):
        matches = []
        for b in storage.listdir(storage.uri("manifests", "batches")):
            plan = results.read_json(results.batch_prefix(b) + "/plan.json")
            if not plan or plan.get("project") != project:
                continue
            delivery = publication(b)
            if not delivery:
                continue
            async for group in results.snapshot_records(b, delivery):
                for r in group:
                    ann = r.get("annotation") or {}
                    version = ann.get("taxonomy", plan["recipe_version"])
                    if (
                        r["status"] == "accepted"
                        and set(label) <= (quality.labels(ann) | {"group=" + g for g in traffic.groups(ann)})
                        and (not taxonomy or version == taxonomy)
                    ):
                        matches.append(
                            {
                                "batch": b,
                                "revision": delivery["revision"],
                                "task_id": r["task_id"],
                                "clip_id": r["source"]["clip_id"],
                                "taxonomy": version,
                            }
                        )
                        if len(matches) >= limit:
                            return matches
        return matches

    @app.post("/api/batches/{batch}/feedback")
    async def feedback(batch: str, body: Feedback, request: Request):
        project_plan(batch, project)
        prefix = results.batch_prefix(batch)
        delivery = results.receipt(batch, body.revision)
        if not delivery or not results.read_json(f"{prefix}/published/{body.revision}.json"):
            raise ValueError("Feedback requires a previously published delivery")
        rows = [
            r
            async for group in results.snapshot_records(batch, delivery)
            for r in group
            if r["task_id"] == body.task_id and r["status"] == "accepted"
        ]
        if len(rows) != 1:
            raise ValueError("No released label matches this task")
        row = rows[0]
        source = row["source"]
        start, end = body.verification_start_ns, body.verification_end_ns
        timed = source.get("context", {}).get("tracks") or start is not None or end is not None
        if timed and (start is None or end is None or not source["end_ns"] < start < end):
            raise ValueError("Verification must be after the observation window")
        key = results.digest([project, batch, body.revision, body.task_id, body.kind, body.case_id])
        event = storage.uri("feedback", key + ".json")
        dataset = "feedback-" + key + ".jsonl"
        record = {
            "dataset": dataset,
            "batch": batch,
            "project": project,
            "annotation_revision": row["revision"],
            "delivery_snapshot": str(delivery["snapshot_id"]),
            "case": body.model_dump(),
        }
        async with results.locked(event):
            existing = results.read_json(event)
            if existing and existing["record"] != record:
                raise ValueError("Conflicting case identity")
            if not existing:
                put(event, {"actor": request.state.actor, "time": time.time(), "record": record})
            # Outcomes and future observations stay outside the next model's context.
            candidate = {**source, "replica": key, "reason": "feedback", "project": project}
            put(storage.uri("manifests", dataset), candidate)
        audit(request.state.actor, "feedback", batch, reference=key)
        return record

    @app.get("/api/batches/{batch}/tasks/{task}")
    async def task_view(batch: str, task: str, progress: bool = False):
        """The whole task; `progress` leaves out what does not change while the task runs."""
        plan = project_plan(batch, project)
        r = await task_record(await temporal(), plan, task)
        view = {
            "citations": r.get("evidence_ids") or (r.get("evaluation") or {}).get("evidence_ids", {}),
            "evidence": [{k: v for k, v in e.items() if k != "uri"} for e in r["evidence"]],
            **{
                k: r.get(k)
                for k in (
                    "revision",
                    "status",
                    "annotation",
                    "evaluation",
                    "tool_log",
                    "calls",
                    "interventions",
                    "live",
                    "review",
                    "error",
                    "errors",
                    "source",
                    "duration_s",
                )
            },
        }
        if progress:
            return view
        bag = r["bag_id"]
        m = bagtools.manifest(bag)
        sensors = {}
        if "speed_mps" in m["signals"]:
            sensors["signals"] = await asyncio.to_thread(bagtools.get_vehicle_signals, bag, max_points=200)
        if "x_m" in m["signals"]:
            try:
                sensors["trajectory"] = await asyncio.to_thread(
                    bagtools.get_ego_trajectory, bag, max_points=100
                )
            except bagtools.ToolError:
                sensors["trajectory"] = None
        history = [
            {k: h.get(k) for k in ("revision", "status", "operation", "review", "calls", "trace_id", "error")}
            for h in results.history(r)
        ]
        affected = []
        for other in storage.listdir(storage.uri("manifests", "batches")):
            other_plan = results.read_json(results.batch_prefix(other) + "/plan.json")
            if (
                other_plan
                and other_plan.get("project") == project
                and other_plan["recipe_version"] == plan["recipe_version"]
                and any(m["task_id"] == task for m in members(other_plan))
            ):
                affected.append(other)
        return {
            **view,
            **sensors,
            "affected": affected,
            "history": history,
            # The plan is stored with sorted keys; a form should follow the order of the recipe.
            "schema": catalog.get(plan["recipe_version"], plan["recipe"])["schema"],
            "cameras": m["cameras"] + (["bev"] if m["has_lidar"] else []),
        }

    @app.get("/api/batches/{batch}/tasks/{task}/look")
    async def look(batch: str, task: str, camera: str, t_s: float = Query(ge=0)):
        """The image closest to t_s, whether or not the agent fetched it: a reviewer can look anywhere."""
        plan = project_plan(batch, project)
        member = next((m for m in members(plan) if m["task_id"] == task), None)
        if not member:
            raise HTTPException(404, "Unknown member")
        try:
            item = await asyncio.to_thread(
                *((bagtools.get_lidar_bev, member["bag_id"], t_s) if camera == "bev"
                  else (bagtools.nearest_frame, member["bag_id"], camera, t_s)))
        except bagtools.ToolError as exc:
            raise ValueError(str(exc)) from exc
        jpeg = await asyncio.to_thread(storage.read_bytes, item["uri"])
        return {"camera": camera, "t_s": item["t_s"], "jpeg": base64.b64encode(jpeg).decode()}

    @app.get("/api/batches/{batch}/tasks/{task}/images/{item}")
    async def image(batch: str, task: str, item: str):
        plan = project_plan(batch, project)
        record = await task_record(await temporal(), plan, task)
        for e in record.get("evidence", []):
            if e.get("id") == item and e.get("kind") in ("bev", "frame"):
                return Response(
                    await asyncio.to_thread(storage.read_bytes, e["uri"]),
                    media_type="image/jpeg",
                    headers={"Cache-Control": "private, max-age=86400"},   # the id is a content hash
                )
        raise HTTPException(404, "Unknown evidence")

    @app.post("/api/batches/{batch}/reviews/{task}/{action}")
    async def review(batch: str, task: str, action: str, body: Action, request: Request):
        plan = project_plan(batch, project)
        actor = request.state.actor
        rv = plan["recipe_version"]
        check_member(plan, task)
        h = (await temporal()).get_workflow_handle(f"bag/{rv}/{task}")
        lease = storage.uri("leases", rv, task + ".json")
        async with results.locked("claim/" + rv + "/" + task):
            claim = results.read_json(lease, {})
            if claim.get("until", 0) > time.time() and claim["actor"] != actor:
                raise ValueError("Task is assigned to another reviewer")
            if results.read_json(results.batch_prefix(batch) + "/archive.json"):
                raise ValueError("Archived batch")
            if action == "claim":
                claim = {"actor": actor, "until": time.time() + 900, "batch": batch}
                put(lease, claim)
                return claim
            if action in ("hold", "release", "hint"):
                if action == "hint" and not body.note.strip():
                    raise ValueError("An instruction needs text")
                command = {"action": action, "note": body.note, "actor": actor, "operation_id": body.operation_id}
                try:
                    await h.signal("intervene", command)
                except RPCError as exc:
                    if exc.status != RPCStatusCode.NOT_FOUND:
                        raise
                    raise ValueError("Task is not running") from exc
                audit(actor, action, batch, task=task)
                return {"status": "sent"}
            r = await task_record(await temporal(), plan, task)
            if (
                action not in ("accept", "reject", "undecidable")
                or body.revision is None
                or not body.note.strip()
            ):
                raise ValueError("Decision requires a revision and reason")
            if action != "accept" and body.annotation is not None:
                raise ValueError("Only accepted annotations may be amended")
            if action == "accept" and (body.annotation or r["annotation"] or {}).get("diagnosis"):
                require(request, "engineer")
            decision = {
                "accept": action == "accept",
                "undecidable": action == "undecidable",
                "note": body.note,
                "actor": actor,
                "operation_id": body.operation_id,
            }
            if body.revision == 0:
                if r.get("review") and r["review"].get("operation_id") == body.operation_id:
                    if decision["accept"]:
                        decision["annotation"] = body.annotation or r["annotation"]
                    if decision != r["review"]:
                        raise ValueError("Review key conflict")
                    return {"status": r["status"], "revision": r["revision"]}
                if r["revision"] != 0:
                    raise ValueError("Review window closed. Reload before applying a new decision")
                if r["status"] not in ("held", "needs_review"):
                    raise ValueError("Pause the task before taking it over")
                if decision["accept"]:
                    decision["annotation"] = body.annotation or r["annotation"]
                    if not decision["annotation"]:
                        raise ValueError("Taking over needs an annotation")
                    checked = await activities.validate_decision({**r, "annotation": decision["annotation"]})
                    if checked["errors"]:
                        raise ValueError(", ".join(checked["errors"][:5]))
                await h.signal("review_decision", decision)
                await asyncio.wait_for(h.result(), 60)
                saved = await results.current(rv, task)
                if not saved or saved.get("review") != decision:
                    raise ValueError("Decision not applied. Reload")
                result = {"status": saved["status"], "revision": saved["revision"]}
            else:
                result = await results.apply_review(
                    task,
                    rv,
                    decision,
                    expected_revision=body.revision,
                    operation_id=body.operation_id,
                    actor=actor,
                    annotation=body.annotation,
                )
            put(lease, {"until": 0})
            audit(actor, action, batch, task=task)
            return result

    @app.post("/api/batches/{batch}/actions/{action}")
    async def operate(batch: str, action: str, body: Action, request: Request):
        plan = project_plan(batch, project)
        prefix = results.batch_prefix(batch)
        actor = request.state.actor
        fingerprint = results.digest([actor, body.model_dump(), action])
        target = prefix + "/actions/" + body.operation_id + ".json"
        async with results.locked("actions/" + batch):
            old = results.read_json(target)
            if old:
                if old["digest"] != fingerprint:
                    raise ValueError("Operation key conflict")
                return old
            if results.read_json(prefix + "/archive.json") and action not in ("archive", "ack", "withdraw"):
                raise ValueError("Archived batch")
            c = await temporal()
            handle = c.get_workflow_handle("batch/" + batch)
            state = (await describe(c, batch))["state"]
            active = state in ("running", "paused")
            data = {}
            if action in ("pause", "resume", "cancel"):
                if not active:
                    raise ValueError("Batch is closed")
                if action == "cancel":
                    await handle.cancel()
                elif action == "resume" and body.budget:
                    await handle.signal("resume", body.budget)
                else:
                    await handle.signal(action)
            elif active:
                raise ValueError("Wait for all tasks to close")
            elif action == "retry":
                inp = results.read_json(
                    storage.uri("submissions", plan["parameters"]["submission_key"] + ".json")
                )["input"]
                data = await cli.start_batch(
                    {**inp, "frozen": plan["submission_digest"], "budget": body.budget or inp["budget"]},
                    retry=True,
                    client=c,
                )
            elif action == "export":
                if state not in ("completed", "unavailable"):
                    raise ValueError("Cannot deliver cancelled or interrupted batch")
                data = await results.export_batch(batch, plan["recipe_version"])
            elif action in ("publish", "withdraw"):
                if state not in ("completed", "unavailable") and action == "publish":
                    raise ValueError("Not eligible for publication")
                data = await results.publish(batch, body.revision, actor, withdraw=action == "withdraw")
            elif action == "ack":
                receipt = publication(batch)
                if not receipt or receipt["revision"] != body.revision or not body.note:
                    raise ValueError("Confirm a published revision with its consumer ID")
                data = {"snapshot": str(receipt["snapshot_id"]), "consumer": body.note}
            elif action in ("cleanup", "archive"):
                scoped = storage.uri("scratch", batch, "preview.json")
                size = len(storage.read_bytes(scoped)) if storage.exists(scoped) else 0
                candidates_to_check = [f"shard/{batch}/{i:05d}" for i in range(plan["n_shards"])]
                candidates_to_check.extend(
                    f"bag/{plan['recipe_version']}/{m['task_id']}" for m in members(plan)
                )
                active_children = []
                for wid in candidates_to_check:
                    try:
                        info = await c.get_workflow_handle(wid).describe()
                        if info.status.name == "RUNNING" and info.root_id == "batch/" + batch:
                            active_children.append(wid)
                    except RPCError as exc:
                        if exc.status != RPCStatusCode.NOT_FOUND:
                            raise
                data = {
                    "exclusive_bytes": size,
                    "retained": ["sources", "versions", "evidence", "snapshots", "audit"],
                    "workflows": len(active_children),
                    "draining": active_children,
                    "retention": "manual",
                }
                if action == "archive":
                    if active_children:
                        raise ValueError("Wait for owned workflows to drain")
                    if size:
                        fs, path = storage.fs_and_path(scoped)
                        fs.rm(path)
                    for m in members(plan):
                        task = m["task_id"]
                        async with results.locked("claim/" + plan["recipe_version"] + "/" + task):
                            lease = storage.uri("leases", plan["recipe_version"], task + ".json")
                            if results.read_json(lease, {}).get("batch") == batch:
                                put(lease, {"until": 0})
                    put(prefix + "/archive.json", results.read_json(prefix + "/archive.json") or data)
            else:
                raise HTTPException(404, "Unknown operation")
            event = {
                "action": action,
                "actor": actor,
                "time": time.time(),
                "digest": fingerprint,
                "data": data,
            }
            put(target, event)
            audit(actor, action, batch)
            return event

    app.mount("/static", StaticFiles(directory=ASSETS), name="static")

    @app.get("/")
    async def index():
        return FileResponse(ASSETS / "index.html")

    return app


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8090)
    args = p.parse_args()
    uvicorn.run(create_app(), host=args.host, port=args.port, access_log=False)
