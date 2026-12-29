"""Result commit and lake export (docs/design.md §5.6).

commit: the result object goes to the deterministic path results/{recipe_version}/{task_id}.json and is
upserted into PostgreSQL (aap_results, also the run ledger) keyed by (task_id, recipe_version). A
retried commit writes identical content and leaves the row untouched (`writes` counts real changes).
Without AAP_PG_DSN (local runs) only the object is written.

A batch's membership is its plan (manifests/batches/{batch_id}/plan.json and the shard files written by
plan_shards), not the ledger's batch_id column: a task finished by an earlier batch belongs to every batch
that lists it, and re-running it under a new batch id does not take it away from the old one.

export: one Iceberg partition overwrite per (recipe_version, batch_id), written in chunks inside a single
transaction, so re-exporting is idempotent and memory stays bounded.
"""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import And, EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType, TimestamptzType

from aap import storage

DDL = """
CREATE TABLE IF NOT EXISTS aap_results (
    task_id        text NOT NULL,
    recipe_version text NOT NULL,
    bag_id         text NOT NULL,
    batch_id       text,
    status         text NOT NULL,
    result_uri     text NOT NULL,
    record         jsonb NOT NULL,
    writes         integer NOT NULL DEFAULT 1,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, recipe_version)
);
CREATE TABLE IF NOT EXISTS aap_pending (task_id text, recipe_version text, PRIMARY KEY(task_id, recipe_version));
CREATE INDEX IF NOT EXISTS aap_results_batch ON aap_results (batch_id, recipe_version);
"""

UPSERT = """
INSERT INTO aap_results (task_id, recipe_version, bag_id, batch_id, status, result_uri, record)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (task_id, recipe_version) DO UPDATE
SET bag_id = EXCLUDED.bag_id, batch_id = EXCLUDED.batch_id, status = EXCLUDED.status,
    result_uri = EXCLUDED.result_uri, record = EXCLUDED.record,
    writes = aap_results.writes + 1, updated_at = now()
WHERE aap_results.record IS DISTINCT FROM EXCLUDED.record
"""

EXPORT_CHUNK_ROWS = 10_000

_pool: AsyncConnectionPool | None = None
_pool_lock = asyncio.Lock()
_bound = ContextVar("aap_db_connection", default=None)


@asynccontextmanager
async def _connection(pool):
    # Nested operations must not wait for a second connection while holding an advisory lock.
    bound = _bound.get()
    owner = asyncio.current_task()
    if bound and bound[0] is owner:
        yield bound[1]
        return
    async with pool.connection() as conn:
        token = _bound.set((owner, conn))
        try:
            yield conn
        finally:
            _bound.reset(token)


async def _db() -> AsyncConnectionPool | None:
    global _pool
    dsn = os.environ.get("AAP_PG_DSN")
    if not dsn:
        return None
    async with _pool_lock:  # concurrent first commits must not each open a pool
        if _pool is None:
            pool = AsyncConnectionPool(dsn, min_size=1, max_size=int(os.environ.get("AAP_PG_POOL", "10")),
                                       open=False)
            await pool.open()
            async with _connection(pool) as conn:
                await conn.execute("SELECT pg_advisory_xact_lock(7426001)")   # serialise DDL across workers
                await conn.execute(DDL)
            _pool = pool
    return _pool


def result_uri(recipe_version: str, task_id: str) -> str:
    storage.check_id(recipe_version, "recipe version")
    return storage.uri("results", recipe_version, f"{storage.check_id(task_id, 'task id')}.json")


def batch_prefix(batch_id: str) -> str:
    return storage.uri("manifests", "batches", storage.check_id(batch_id, "batch id"))


def shard_uri(prefix: str, index: int) -> str:
    """Pure (no environment access), so workflow code can build shard paths from a planned prefix."""
    return f"{prefix}/shard-{index:05d}.txt"


def batch_plan(batch_id: str) -> dict:
    return json.loads(storage.read_bytes(f"{batch_prefix(batch_id)}/plan.json"))


def encoded(obj: object) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(obj: object) -> str:
    return hashlib.sha256(encoded(obj)).hexdigest()


def read_json(uri: str, default=None):
    try:
        return json.loads(storage.read_bytes(uri))
    except FileNotFoundError:
        return default


@asynccontextmanager
async def locked(key: str):
    """One writer across replicas. Local-only mode uses a process-safe file lock."""
    pool = await _db()
    if pool:
        async with _connection(pool) as conn, conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (key,))
            yield conn
        return
    if "://" in storage.data_root():
        raise ValueError("Shared storage requires AAP_PG_DSN for write coordination")
    path = Path(storage.uri(".locks", digest(key)))
    path.parent.mkdir(parents=True, exist_ok=True)
    with await asyncio.to_thread(path.open,"a") as f:
        while True:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                await asyncio.sleep(0.03)
        yield None


async def _latest(conn, rv, task):
    if conn is None:
        return await asyncio.to_thread(read_json, result_uri(rv, task))
    cur = await conn.execute("SELECT record FROM aap_results WHERE task_id=%s AND recipe_version=%s",
                             (task, rv))
    row = await cur.fetchone()
    return row[0] if row else None


async def current(rv: str, task: str) -> dict | None:
    pool = await _db()
    if pool:
        async with _connection(pool) as conn:
            return await _latest(conn, rv, task)
    return await _latest(None, rv, task)


async def reconcile(rv: str, task: str) -> None:
    """Re-read under the same lock. A delayed mirror write cannot roll back a newer revision."""
    target = result_uri(rv, task)
    async with locked(target) as conn:
        if conn is None:
            return
        record = await _latest(conn, rv, task)
        if record:
            await asyncio.to_thread(storage.write_bytes, target, encoded(record))
        await conn.execute("DELETE FROM aap_pending WHERE task_id=%s AND recipe_version=%s", (task, rv))


async def drain_pending():
    pool = await _db()
    if pool:
        async with _connection(pool) as conn:
            cur = await conn.execute("SELECT recipe_version,task_id FROM aap_pending LIMIT 100")
            rows = await cur.fetchall()
        for rv, task in rows:
            await reconcile(rv, task)


def cost(record: dict) -> float:
    """What a task run cost: its answered model calls plus the ceiling of those that may have been billed."""
    return sum(c.get("cost_usd", 0) for c in record.get("calls") or []) + record.get("unknown_usd", 0)


def history(record):
    while record:
        yield record
        previous = record.get("previous_uri")
        record = json.loads(storage.read_bytes(previous)) if previous else None


async def _save(conn, record, previous, operation):
    rv, task = record["recipe_version"], record["task_id"]
    target = result_uri(rv, task)
    revision = (previous or {}).get("revision", 0) + 1
    if previous and "artifact" not in previous:
        prior = target[:-5] + "/" + digest(previous) + ".json"
        await asyncio.to_thread(storage.write_bytes, prior, encoded(previous))
    else:
        prior = (previous or {}).get("artifact")
    data = {**record, "revision": revision, "previous_uri": prior, "operation": operation}
    data["artifact"] = target[:-5] + "/" + digest(data) + ".json"
    body = encoded(data)
    # A failed transaction may leave an unreferenced immutable object, never a false latest pointer.
    await asyncio.to_thread(storage.write_bytes, data["artifact"], body)
    if conn is None:
        await asyncio.to_thread(storage.write_bytes, target, body)
    else:
        await conn.execute(UPSERT, (task, rv, data["bag_id"], data.get("batch_id"), data["status"],
                                    data["artifact"], Jsonb(data)))
        await conn.execute("INSERT INTO aap_pending VALUES (%s,%s) ON CONFLICT DO NOTHING", (task, rv))
    return data


async def commit(record: dict) -> dict:
    rv, task = record["recipe_version"], record["task_id"]
    target = result_uri(rv, task)
    async with locked(target) as conn:
        old = await _latest(conn, rv, task)
        changed = old is None or (
            old["status"] == "failed" and old.get("run_id") != record.get("run_id")
            and record.get("started_at", "") >= old.get("started_at", ""))
        if old and old.get("source_key") != record.get("source_key"):
            raise ValueError("Source changed. Use the versioned task key from preflight")
        if changed:
            await _save(conn, record, old, {"id": record.get("run_id"), "type": "execution"})
    if conn is not None:
        await reconcile(rv, task)
    return {"uri": target, "changed": changed}


async def apply_review(task_id: str, recipe_version: str, decision: dict, *, expected_revision: int | None = None,
                       operation_id: str | None = None, actor: str = "cli", annotation: dict | None = None) -> dict:
    target = result_uri(recipe_version, task_id)
    payload = digest([actor, decision, annotation, expected_revision])
    async with locked(target) as conn:
        old = await _latest(conn, recipe_version, task_id)
        if not old:
            raise ValueError("Unknown task")
        if operation_id:
            for previous in history(old):
                action = previous.get("operation", {})
                if action.get("type") == "review" and action["id"] == operation_id:
                    if action["digest"] != payload:
                        raise ValueError("Operation id already used with different content")
                    return {"status": previous["status"], "revision": previous["revision"], "changed": False}
        if expected_revision is not None and old.get("revision", 0) != expected_revision:
            raise ValueError("Stale review revision")
        if old["status"] != "needs_review" and not (expected_revision is not None and
                (old.get("review") or old["status"] == "accepted")):
            raise ValueError("Only pending tasks or explicit review revisions may be reviewed")
        new = {**old, "status": "accepted" if decision["accept"] else "rejected", "review": decision}
        if decision.get("undecidable"):
            new["status"] = "undecidable"
        if annotation is not None:
            new["annotation"] = annotation
        if new["status"] == "accepted" and old.get("evidence") is not None:
            from aap import evaluator, recipes
            recipe = old.get("recipe") or recipes.get(recipe_version)
            new["evidence"] = [*old["evidence"], *await asyncio.to_thread(evaluator.cited_beyond, recipe, new)]
            checks = await asyncio.to_thread(evaluator.validate_review, recipe, new)
            if checks:
                raise ValueError("Invalid review: " + ", ".join(checks[:5]))
            new["evidence_ids"] = evaluator.evidence_ids(recipe,new["annotation"],new["evidence"])
        action = {"id": operation_id or payload, "type": "review", "actor": actor,
                  "at": datetime.now(UTC).isoformat(), "digest": payload}
        saved = await _save(conn, new, old, action)
    if conn is not None:
        await reconcile(recipe_version, task_id)
    return {"status": saved["status"], "revision": saved["revision"], "changed": True, "uri": saved["artifact"]}


def _read_results(recipe_version: str, task_ids: list[str]) -> list[dict]:
    out = []
    for task_id in task_ids:
        try:
            out.append(json.loads(storage.read_bytes(result_uri(recipe_version, task_id))))
        except FileNotFoundError:
            pass  # not run (yet)
    return out


async def records_for(rv, group):
    task_ids = [m["task_id"] for m in group]
    pool = await _db()
    if pool is None:
        records = await asyncio.to_thread(_read_results, rv, task_ids)
    else:
        async with _connection(pool) as conn:
            cur = await conn.execute("SELECT record FROM aap_results WHERE recipe_version = %s AND task_id = ANY(%s) "
                                     "ORDER BY task_id", (rv, task_ids))
            records = [r[0] for r in await cur.fetchall()]
    expected = {m["task_id"]: m["source_key"] for m in group}
    for record in records:
        if record.get("source_key") != expected[record["task_id"]]:
            raise ValueError("Input revision conflict")
    return records


async def batch_records(batch_id: str, recipe_version: str) -> AsyncIterator[list[dict]]:
    """Results of the batch's planned tasks, one list per shard; tasks without a result are skipped."""
    plan = await asyncio.to_thread(batch_plan, batch_id)
    if plan.get("recipe_version") != recipe_version:
        raise ValueError("Recipe version does not match frozen batch")
    for index in range(plan["n_shards"]):
        group = await asyncio.to_thread(read_json, shard_uri(plan["shard_prefix"], index))
        if digest(group) != plan["shard_hashes"][index]:
            raise ValueError("Shard digest mismatch")
        yield await records_for(recipe_version, group)


_COLUMNS = [  # (name, iceberg type, required)
    ("task_id", StringType(), True), ("recipe_version", StringType(), True), ("batch_id", StringType(), True),
    ("bag_id", StringType(), True), ("status", StringType(), True), ("verdict", StringType(), False),
    ("attempts", IntegerType(), True), ("steps", IntegerType(), True), ("images", IntegerType(), True),
    ("tool_calls", IntegerType(), True), ("model_calls", IntegerType(), True),
    ("prompt_tokens", LongType(), True), ("cached_tokens", LongType(), True), ("completion_tokens", LongType(), True),
    ("elapsed_s", DoubleType(), True), ("annotation", StringType(), False), ("evaluation", StringType(), False),
    ("result_uri", StringType(), True), ("finished_at", TimestamptzType(), True),
    ("revision", IntegerType(), False), ("trace_id", StringType(), False),
    ("source_key", StringType(), False), ("clip_id", StringType(), False),
    ("review", StringType(), False), ("model_version", StringType(), False),
    ("source", StringType(), False), ("evidence_ids",StringType(),False),
]
SCHEMA = Schema(*(NestedField(i + 1, name, typ, required=req) for i, (name, typ, req) in enumerate(_COLUMNS)))
PARTITION_SPEC = PartitionSpec(*(PartitionField(source_id=SCHEMA.find_field(name).field_id, field_id=1000 + i,
                                                transform=IdentityTransform(), name=name)
                                 for i, name in enumerate(("recipe_version", "batch_id"))))


def _row(r: dict, batch_id: str) -> dict:
    agent, judge = r["usage"].get("agent") or {}, r["usage"].get("eval") or {}
    tokens = {k: agent.get(k, 0) + judge.get(k, 0) for k in ("calls", "prompt_tokens", "cached_tokens",
                                                              "completion_tokens")}
    return {
        "task_id": r["task_id"], "recipe_version": r["recipe_version"], "batch_id": batch_id,
        "bag_id": r["bag_id"], "status": r["status"], "verdict": (r.get("evaluation") or {}).get("verdict"),
        "attempts": r["attempts"], "steps": r["steps"], "images": r["images"], "tool_calls": len(r["tool_log"]),
        "model_calls": tokens["calls"], "prompt_tokens": tokens["prompt_tokens"],
        "cached_tokens": tokens["cached_tokens"], "completion_tokens": tokens["completion_tokens"],
        "elapsed_s": r["elapsed_s"],
        "annotation": json.dumps(r["annotation"]) if r.get("annotation") is not None else None,
        "evaluation": json.dumps(r["evaluation"]) if r.get("evaluation") is not None else None,
        "result_uri": r.get("artifact") or result_uri(r["recipe_version"], r["task_id"]),
        "revision": r.get("revision"), "trace_id": r.get("trace_id"), "source_key": r.get("source_key"),
        "source": json.dumps(r.get("source", {})),
        "evidence_ids": json.dumps(r.get("evidence_ids") or (r.get("evaluation") or {}).get("evidence_ids",{})),
        "clip_id": r.get("source", {}).get("clip_id",r["bag_id"]),
        "review": json.dumps(r["review"]) if r.get("review") else None, "model_version": r.get("model_version"),
        "finished_at": datetime.fromisoformat(r["finished_at"]),
    }


def _catalog() -> SqlCatalog:
    props = {"uri": os.environ["AAP_ICEBERG_CATALOG_URI"], "warehouse": storage.uri("lake")}
    if os.environ.get("AZURE_STORAGE_ACCOUNT_NAME"):
        props["adls.account-name"] = os.environ["AZURE_STORAGE_ACCOUNT_NAME"]
    return SqlCatalog("aap", **props)


def _lake_table():
    catalog = _catalog()
    catalog.create_namespace_if_not_exists("aap")
    table = catalog.create_table_if_not_exists("aap.results", schema=SCHEMA, partition_spec=PARTITION_SPEC)
    missing = [f for f in SCHEMA.fields if f.name not in table.schema().column_names]
    if missing:
        with table.update_schema() as update:
            for f in missing:
                update.add_column(f.name, f.field_type)
    return table


def receipt(batch: str, version: int | None = None):
    name = f"deliveries/{version}" if version else "latest"
    return read_json(f"{batch_prefix(batch)}/{name}.json")


async def snapshot_records(batch: str, delivery: dict):
    prefix = batch_prefix(batch)
    for i in range(delivery["shards"]):
        refs = await asyncio.to_thread(read_json, f"{prefix}/members/{delivery['digest']}/{i}.json")
        yield await asyncio.to_thread(lambda refs=refs: [json.loads(storage.read_bytes(uri)) for uri in refs])


async def export_batch(batch_id: str, recipe_version: str) -> dict:
    # Iceberg table commits are serialized across workers. Resolve each member exactly once.
    async with locked("aap.results.export"):
        plan = batch_plan(batch_id)
        prefix = batch_prefix(batch_id)
        chunks, counts, reused, n, manual = [], {}, 0, 0, 0
        async for records in batch_records(batch_id, recipe_version):
            refs = []
            for r in records:
                if not r.get("artifact"):
                    raise ValueError("Legacy result requires revision migration")
                refs.append(r["artifact"])
                counts[r["status"]] = counts.get(r["status"], 0) + 1
                reused += r.get("batch_id") != batch_id
                manual += int(r['status']=='accepted' and bool(r.get('review')))
                n += 1
            chunks.append(refs)
        if not n or n != plan["n_tasks"]:
            raise ValueError(f"Incomplete batch: expected {plan['n_tasks']}, got {n}")
        key = digest(chunks)
        old = receipt(batch_id)
        if old and old["digest"] == key:
            return old
        version = (old or {}).get("revision", 0) + 1
        delivery = {"batch_id": batch_id, "recipe_version": recipe_version, "input_digest": plan["digest"],
                    "digest": key, "revision": version, "schema": 3, "shards": len(chunks),
                    "accepted_manual":manual, "accepted_automatic":counts.get("accepted",0)-manual,
                    "counts": counts, "rows": n, "missing": 0, "reused": reused, "table": "aap.results",
                    "ready": set(counts) <= {"accepted", "rejected", "undecidable"} and counts.get("accepted",0)>0}
        for i, refs in enumerate(chunks):
            await asyncio.to_thread(storage.write_bytes, f"{prefix}/members/{key}/{i}.json", encoded(refs))
        table = await asyncio.to_thread(_lake_table)
        tx = table.transaction()
        where = And(EqualTo("recipe_version", recipe_version), EqualTo("batch_id", batch_id))
        buf, written = [], False

        async def flush():
            nonlocal buf, written
            df = pa.Table.from_pylist(buf, schema=table.schema().as_arrow())
            if written:
                await asyncio.to_thread(tx.append, df)
            else:
                await asyncio.to_thread(tx.overwrite, df, overwrite_filter=where)
            buf, written = [], True

        async for records in snapshot_records(batch_id, delivery):
            buf.extend(_row(r, batch_id) for r in records)
            if len(buf) >= EXPORT_CHUNK_ROWS:
                await flush()
        if buf:
            await flush()
        table = await asyncio.to_thread(tx.commit_transaction)
        delivery.update(snapshot_id=table.current_snapshot().snapshot_id, metadata=table.metadata_location)
        storage.write_bytes(f"{prefix}/deliveries/{version}.json", encoded(delivery))
        storage.write_bytes(f"{prefix}/latest.json", encoded(delivery))
        return delivery


async def publish(batch: str, version: int, actor: str, *, withdraw: bool = False):
    async with locked("aap.results.export"):
        latest = receipt(batch)
        pointer = batch_prefix(batch) + "/publication.json"
        if withdraw:
            if (read_json(pointer) or {}).get("revision") != version:
                raise ValueError("Publication revision changed")
        elif not latest or not latest["ready"] or latest["revision"] != version:
            raise ValueError("Publication requires the latest fully reconciled review")
        else:
            refs = [[r["artifact"] for r in records] async for records in
                    batch_records(batch, latest["recipe_version"])]
            if digest(refs) != latest["digest"]:
                raise ValueError("New result revisions require a new export")
        result = {"revision":version, "active":not withdraw, "actor":actor,
                  "at":datetime.now(UTC).isoformat()}
        old = read_json(pointer)
        if old and old["revision"] == version and old["active"] == result["active"]:
            if not withdraw and not read_json(f"{batch_prefix(batch)}/published/{version}.json"):
                storage.write_bytes(f"{batch_prefix(batch)}/published/{version}.json",encoded(old))
            return old
        storage.write_bytes(pointer, encoded(result))
        if not withdraw:
            storage.write_bytes(f"{batch_prefix(batch)}/published/{version}.json",encoded(result))
        return result
