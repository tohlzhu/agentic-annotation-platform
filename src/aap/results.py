"""Result commit and lake export (docs/design.md §5.6).

commit: the result object goes to the deterministic path results/{recipe_version}/{task_id}.json and is
upserted into PostgreSQL (aap_results, also the run ledger) keyed by (task_id, recipe_version). A
retried commit writes identical content and leaves the row untouched (`writes` counts real changes).
Without AAP_PG_DSN (local runs) only the object is written.

export: one Iceberg partition overwrite per (recipe_version, batch_id), so re-exporting is idempotent.
"""

from __future__ import annotations

import asyncio
import json
import os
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

_pool: AsyncConnectionPool | None = None


async def _db() -> AsyncConnectionPool | None:
    global _pool
    dsn = os.environ.get("AAP_PG_DSN")
    if not dsn:
        return None
    if _pool is None:
        pool = AsyncConnectionPool(dsn, min_size=1, max_size=int(os.environ.get("AAP_PG_POOL", "10")), open=False)
        await pool.open()
        async with pool.connection() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(7426001)")   # serialise DDL across workers
            await conn.execute(DDL)
        _pool = pool
    return _pool


def result_uri(recipe_version: str, task_id: str) -> str:
    return storage.uri("results", recipe_version, f"{task_id}.json")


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


async def batch_records(batch_id: str, recipe_version: str) -> list[dict]:
    pool = await _db()
    if pool is not None:
        async with pool.connection() as conn:
            cur = await conn.execute("SELECT record FROM aap_results WHERE batch_id = %s AND recipe_version = %s "
                                     "ORDER BY task_id", (batch_id, recipe_version))
            return [r[0] for r in await cur.fetchall()]

    def scan() -> list[dict]:
        root = storage.uri("results", recipe_version)
        recs = [json.loads(storage.read_bytes(f"{root}/{name}")) for name in storage.listdir(root)]
        return [r for r in recs if r.get("batch_id") == batch_id]

    return await asyncio.to_thread(scan)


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


def _row(r: dict) -> dict:
    agent, judge = r["usage"].get("agent") or {}, r["usage"].get("eval") or {}
    tokens = {k: agent.get(k, 0) + judge.get(k, 0) for k in ("calls", "prompt_tokens", "cached_tokens",
                                                              "completion_tokens")}
    return {
        "task_id": r["task_id"], "recipe_version": r["recipe_version"], "batch_id": r["batch_id"],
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


def _write_lake(batch_id: str, recipe_version: str, records: list[dict]) -> dict:
    catalog = _catalog()
    catalog.create_namespace_if_not_exists("aap")
    table = catalog.create_table_if_not_exists("aap.results", schema=SCHEMA, partition_spec=PARTITION_SPEC)
    df = pa.Table.from_pylist([_row(r) for r in records], schema=SCHEMA.as_arrow())
    table.overwrite(df, overwrite_filter=And(EqualTo("recipe_version", recipe_version), EqualTo("batch_id", batch_id)))
    snap = table.current_snapshot()
    return {"table": "aap.results", "rows": df.num_rows, "snapshot_id": snap.snapshot_id if snap else None}


async def export_batch(batch_id: str, recipe_version: str) -> dict:
    records = await batch_records(batch_id, recipe_version)
    return await asyncio.to_thread(_write_lake, batch_id, recipe_version, records)
