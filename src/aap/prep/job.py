"""Batch data preparation: source clips -> MCAP bags + index under AAP_DATA_ROOT.

Runs locally (process pool) or on Ray Data (`--ray`, e.g. as a RayJob on KubeRay). Each item is
independent and idempotent: bags whose manifest already exists are skipped, so a failed run can be
re-submitted as is. The list of prepared bag ids is written to manifests/<name>.txt for BatchWorkflow.

  python -m aap.prep.job --name e1 --a2d2-root data/raw/a2d2/camera_lidar --comma-chunk 1 --comma-limit 150
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor

from aap import storage
from aap.bag.index import bag_uri, build_index, derived_uri, index_uri
from aap.prep import a2d2, comma2k19


def a2d2_items(root: str) -> list[dict]:
    drives = sorted(d for d in os.listdir(root) if os.path.isdir(os.path.join(root, d, "camera")))
    return [{"dataset": "a2d2", "source": os.path.join(root, d)} for d in drives]


def comma_items(chunk: int, limit: int, offset: int = 0) -> list[dict]:
    return [{"dataset": "comma2k19", "source": s} for s in comma2k19.list_segments(chunk)[offset:offset + limit]]


def bag_id_of(item: dict) -> str:
    if item["dataset"] == "a2d2":
        return a2d2.bag_id_for(item["source"])
    return comma2k19.bag_id_for(item["source"])


def prepare(item: dict, force: bool = False) -> dict:
    """Convert and index one item. Failures are returned (not raised) so one bad clip doesn't stop the batch."""
    bag_id = bag_id_of(item)
    if not force and storage.exists(index_uri(bag_id, "manifest.json")):
        return {"bag_id": bag_id, "status": "skipped"}
    t0 = time.time()
    try:
        pointer = index_uri(bag_id, "manifest.json")
        if force and storage.exists(pointer) and not json.loads(storage.read_bytes(pointer)).get("index_version"):
            # Only invalidate incomplete legacy indices. Published revisions are immutable.
            for target in (index_uri(bag_id, "manifest.json"), storage.uri("index", bag_id), derived_uri(bag_id)):
                if storage.exists(target):
                    fs, path = storage.fs_and_path(target)
                    fs.rm(path, recursive=True)
        with tempfile.TemporaryDirectory(prefix="aap-prep-") as tmp:
            local = os.path.join(tmp, "bag.mcap")
            with open(local, "wb") as out:
                if item["dataset"] == "a2d2":
                    a2d2.convert_drive(item["source"], out)
                else:
                    seg_dir = comma2k19.fetch_segment(item["source"], tmp)
                    comma2k19.convert_segment(seg_dir, out, item["source"])
            size = os.path.getsize(local)
            with open(local, "rb") as src:
                checksum = hashlib.file_digest(src, "sha256").hexdigest()
            physical = "src-" + checksum
            existing = index_uri(physical,"manifest.json")
            if storage.exists(existing):
                manifest = json.loads(storage.read_bytes(existing))
                convert_s = time.time() - t0
            else:
                with open(local, "rb") as src, storage.open_uri(bag_uri(physical), "wb") as dst:
                    shutil.copyfileobj(src, dst, 8 * 2**20)
                convert_s = time.time() - t0
                manifest = build_index(physical, local_path=local, checksum=checksum)
            storage.write_bytes(pointer, json.dumps({**manifest,"bag_id":bag_id,"physical_id":physical}).encode())
    except Exception as e:  # noqa: BLE001 - reported per item and counted as a failure below
        return {"bag_id": bag_id, "status": "failed", "error": f"{type(e).__name__}: {e}"}
    return {"bag_id": bag_id, "status": "done", "bytes": size, "convert_s": round(convert_s, 1),
            "index_s": round(time.time() - t0 - convert_s, 1), "duration_s": manifest["duration_s"]}


def _prepare_row(row: dict) -> dict:
    out = prepare({"dataset": row["dataset"], "source": row["source"]}, force=bool(row.get("force")))
    return {"bag_id": out["bag_id"], "result": json.dumps(out)}


def run_ray(items: list[dict], force: bool, concurrency: int) -> list[dict]:
    import ray

    ray.init(ignore_reinit_error=True)
    ds = ray.data.from_items([{**it, "force": force} for it in items])
    rows = ds.map(_prepare_row, num_cpus=1, concurrency=concurrency).take_all()
    return [json.loads(r["result"]) for r in rows]


def run_local(items: list[dict], force: bool, workers: int) -> list[dict]:
    with ProcessPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(prepare, items, [force] * len(items)))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--name", required=True, help="writes manifests/<name>.txt")
    p.add_argument("--a2d2-root", help="directory containing extracted A2D2 drive directories")
    p.add_argument("--comma-chunk", type=int)
    p.add_argument("--comma-limit", type=int, default=10)
    p.add_argument("--comma-offset", type=int, default=0)
    p.add_argument("--force", action="store_true")
    p.add_argument("--retry-failed",action="store_true",help="Retry only entries listed by the last failed run")
    p.add_argument("--ray", action="store_true", help="run on Ray Data instead of a local process pool")
    p.add_argument("--workers", type=int, default=4)
    args = p.parse_args(argv)

    items = []
    if args.a2d2_root:
        items += a2d2_items(args.a2d2_root)
    if args.comma_chunk is not None:
        items += comma_items(args.comma_chunk, args.comma_limit, args.comma_offset)
    if args.retry_failed:
        failed=set(storage.read_lines(storage.uri("manifests",f"{args.name}.failed.txt")))
        items=[it for it in items if bag_id_of(it) in failed]
        if failed!={bag_id_of(it) for it in items}:
            p.error("Provide the original sources for all failed bags")
        args.force=True
    if not items:
        p.error("nothing to do: pass --a2d2-root and/or --comma-chunk")

    t0 = time.time()
    results = (run_ray if args.ray else run_local)(items, args.force, args.workers)
    ok = sorted(r["bag_id"] for r in results if r["status"] != "failed")
    if args.retry_failed and ok and storage.exists(storage.uri("manifests",f"{args.name}.txt")):
        ok=sorted(set(ok).union(storage.read_lines(storage.uri("manifests",f"{args.name}.txt"))))
    if ok:   # an all-failed run keeps the previous manifest
        storage.write_bytes(storage.uri("manifests", f"{args.name}.txt"), ("\n".join(ok) + "\n").encode())
    for r in results:
        if r["status"] == "failed":
            print(json.dumps(r), file=sys.stderr)
    failed = [r["bag_id"] for r in results if r["status"] == "failed"]
    storage.write_bytes(storage.uri("manifests", f"{args.name}.failed.txt"), "".join(f"{x}\n" for x in failed).encode())
    counts = {s: sum(r["status"] == s for r in results) for s in ("done", "skipped", "failed")}
    done = [r for r in results if r["status"] == "done"]
    print(json.dumps({"items": len(items), **counts, "wall_s": round(time.time() - t0, 1),
                      "bytes": sum(r["bytes"] for r in done),
                      "bag_seconds": round(sum(r["duration_s"] for r in done), 1)}))
    return 1 if counts["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
