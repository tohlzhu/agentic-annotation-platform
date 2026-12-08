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
import json
import os
from collections.abc import AsyncIterator
from datetime import datetime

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
            async with pool.connection() as conn:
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


async def commit(record: dict) -> dict:
    target = result_uri(record["recipe_version"], record["task_id"])
    body = json.dumps(record, sort_keys=True, separators=(",", ":")).encode()
    await asyncio.to_thread(storage.write_bytes, target, body)
    pool = await _db()
    changed = None
    if pool is not None:
        async with pool.connection() as conn:
            cur = await conn.execute(UPSERT, (record["task_id"], record["recipe_version"], record["bag_id"],
                                              record.get("batch_id"), record["status"], target, Jsonb(record)))
            changed = cur.rowcount == 1
    return {"uri": target, "changed": changed}


async def apply_review(task_id: str, recipe_version: str, decision: dict) -> dict:
    """Post-hoc review of a finished task: a needs_review (or already reviewed) record becomes accepted or
    rejected. Re-export the batch afterwards to update the lake."""
    record = json.loads(await asyncio.to_thread(storage.read_bytes, result_uri(recipe_version, task_id)))
    if record["status"] != "needs_review" and not record.get("review"):
        raise ValueError(f"task {task_id} is {record['status']}; only needs_review tasks can be reviewed")
    record = {**record, "status": "accepted" if decision["accept"] else "rejected", "review": decision}
    return {"status": record["status"], **await commit(record)}


def _read_results(recipe_version: str, task_ids: list[str]) -> list[dict]:
    out = []
    for task_id in task_ids:
        try:
            out.append(json.loads(storage.read_bytes(result_uri(recipe_version, task_id))))
        except FileNotFoundError:
            pass  # not run (yet)
    return out


async def batch_records(batch_id: str, recipe_version: str) -> AsyncIterator[list[dict]]:
    """Results of the batch's planned tasks, one list per shard; tasks without a result are skipped."""
    plan = await asyncio.to_thread(batch_plan, batch_id)
    pool = await _db()
    for index in range(plan["n_shards"]):
        task_ids = await asyncio.to_thread(storage.read_lines, shard_uri(plan["shard_prefix"], index))
        if pool is None:
            yield await asyncio.to_thread(_read_results, recipe_version, task_ids)
            continue
        async with pool.connection() as conn:
            cur = await conn.execute("SELECT record FROM aap_results WHERE recipe_version = %s AND task_id = ANY(%s) "
                                     "ORDER BY task_id", (recipe_version, task_ids))
            yield [r[0] for r in await cur.fetchall()]


_COLUMNS = [  # (name, iceberg type, required)
    ("task_id", StringType(), True), ("recipe_version", StringType(), True), ("batch_id", StringType(), True),
    ("bag_id", StringType(), True), ("status", StringType(), True), ("verdict", StringType(), False),
    ("attempts", IntegerType(), True), ("steps", IntegerType(), True), ("images", IntegerType(), True),
    ("tool_calls", IntegerType(), True), ("model_calls", IntegerType(), True),
    ("prompt_tokens", LongType(), True), ("cached_tokens", LongType(), True), ("completion_tokens", LongType(), True),
    ("elapsed_s", DoubleType(), True), ("annotation", StringType(), False), ("evaluation", StringType(), False),
    ("result_uri", StringType(), True), ("finished_at", TimestamptzType(), True),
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
        "result_uri": result_uri(r["recipe_version"], r["task_id"]),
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
    return catalog.create_table_if_not_exists("aap.results", schema=SCHEMA, partition_spec=PARTITION_SPEC)


async def export_batch(batch_id: str, recipe_version: str) -> dict:
    plan = await asyncio.to_thread(batch_plan, batch_id)
    table = await asyncio.to_thread(_lake_table)
    tx = table.transaction()
    where = And(EqualTo("recipe_version", recipe_version), EqualTo("batch_id", batch_id))
    rows, written, buf = 0, False, []

    async def flush() -> None:
        nonlocal rows, written, buf
        df = pa.Table.from_pylist(buf, schema=SCHEMA.as_arrow())
        if written:
            await asyncio.to_thread(tx.append, df)
        else:  # the first write replaces the batch's partition
            await asyncio.to_thread(tx.overwrite, df, overwrite_filter=where)
        rows, written, buf = rows + df.num_rows, True, []

    async for records in batch_records(batch_id, recipe_version):
        buf += [_row(r, batch_id) for r in records]
        if len(buf) >= EXPORT_CHUNK_ROWS:
            await flush()
    if buf or not written:
        await flush()
    table = await asyncio.to_thread(tx.commit_transaction)
    snap = table.current_snapshot()
    return {"table": "aap.results", "rows": rows, "missing": plan["n_tasks"] - rows,
            "snapshot_id": snap.snapshot_id if snap else None}
