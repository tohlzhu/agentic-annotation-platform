"""Local demo on synthetic drives with real MCP tools, Temporal and Iceberg.

The model is the one the recipe names, called through LiteLLM (LITELLM_API_KEY, LITELLM_BASE_URL). `--offline`
replaces it with the deterministic stub in aap.stub.
"""

import argparse
import asyncio
import json
import logging
import os
import shutil
import signal
import socket
from contextlib import AsyncExitStack, nullcontext
from pathlib import Path

import numpy as np
import uvicorn
from PIL import Image, ImageDraw
from temporalio.testing import WorkflowEnvironment

from aap import cli, recipes, storage, stub
from aap.bag.index import bag_uri, build_index, index_uri
from aap.bag.mcapio import BagWriter
from aap.prep.common import to_jpeg
from aap.workflows import HINT


def frame(t, lateral, side):
    im = Image.new("RGB", (640, 360), "#9cbace")
    d = ImageDraw.Draw(im)
    d.rectangle((0, 145, 640, 360), fill="#647f6f")
    for i in range(9):
        x = i * 82 - 10
        d.rectangle((x, 90 + (i * 19) % 44, x + 64, 144), fill="#758992")
    d.polygon([(270, 142), (370, 142), (750, 360), (-110, 360)], fill="#424e59")
    offset = int(lateral * 66) + (150 if side else 0)
    for lane in (-2, -1, 0, 1, 2):
        for k in range(10):
            f = ((k + t * 2) % 10 / 10) ** 2
            g = f + 0.05

            def point(q, lane=lane):
                return int(320 + (lane + 0.5) * 24 + (220 * (lane + 0.5) - offset) * q), int(144 + 216 * q)

            d.line([point(f), point(g)], fill="#e7ebdd", width=1 + int(5 * f))
    d.rounded_rectangle((276 - offset // 2, 173, 365 - offset // 2, 221), 7, fill="#d4dce3")
    d.rectangle((286 - offset // 2, 177, 355 - offset // 2, 190), fill="#486476")
    for x in (280, 348):
        d.rectangle((x - offset // 2, 199, x + 12 - offset // 2, 205), fill="#eb6553")
    d.rectangle((0, 326, 640, 360), fill="#202e39")
    d.text((15, 336), f"SYNTHETIC   /   {'SIDE' if side else 'FRONT'}   /   {t:05.2f} s", fill="white")
    return to_jpeg(im)


def prepare_demo(root: Path):
    rows = []
    for tag in "ABCDE":
        bag = "demo-" + tag
        if not storage.exists(index_uri(bag, "manifest.json")):
            with storage.open_uri(bag_uri(bag), "wb") as f:
                w = BagWriter(f, metadata={"dataset": "synthetic", "license": "CC0"})
                rng = np.random.default_rng(42)
                distance = 0.0
                for i in range(201):
                    t, ns = i / 10, i * 100_000_000
                    lateral = float(np.clip(t - 7, 0, 4)) if tag == "C" else 0.0
                    speed = max(0, 10 - max(0, t - 8) * 5) if tag == "B" else 8 if tag == "E" else 10
                    distance += speed * 0.1
                    if tag != "D" or not 7 <= t <= 11:
                        w.state(
                            ns,
                            {
                                "speed_mps": speed,
                                "accel_long_mps2": -5 if tag == "B" and 8 <= t < 10 else 0,
                                "yaw_rate_dps": 0,
                            },
                        )
                    w.gnss(ns, 48 + distance / 111195, 11 + lateral / 74400)
                    if i % 5 == 0:
                        for camera in ("front", "side"):
                            w.image(camera, ns, frame(t, lateral, camera == "side"))
                    if i % 10 == 0:
                        points = rng.uniform([-12, -10, -1], [32, 10, 1], (600, 3))
                        points[:350, :2] = rng.uniform([9, -1], [12, 1], (350, 2))
                        w.pointcloud(ns, points, np.ones(len(points)))
                w.finish()
            build_index(bag)
        rows.append(
            {
                "bag_id": bag,
                "clip_id": tag,
                "snapshot": "synthetic-v1",
                "clock": "sensor",
                "dataset": "track",
                "license": "CC0",
                "region": "local",
                "reason": "braking candidate",
            }
        )
    path = root / "manifests"
    path.mkdir(exist_ok=True, parents=True)
    selection = [*rows, rows[1]]
    (path / "driving.jsonl").write_text("".join(json.dumps(row) + "\n" for row in selection))
    incomplete = [{**r, "bag_id": "demo-E-pending"} if r["clip_id"] == "E" else r for r in selection]
    (path / "missing-index.jsonl").write_text("".join(json.dumps(row) + "\n" for row in incomplete))


def annotation_turn(messages):
    """Offline agent: uses only observations returned to this conversation, never the input ID or expected outputs."""
    replies = [
        json.loads(m["content"]) for m in messages if m["role"] == "tool" and m["content"].startswith("{")
    ]
    if not replies:
        return [
            stub.tool_call("get_vehicle_signals", {"signals": ["speed_mps", "accel_long_mps2"]}),
            stub.tool_call("get_ego_trajectory", {}),
            stub.tool_call("get_frames", {"camera": "front", "start_s": 7, "end_s": 11, "max_frames": 3}),
            stub.tool_call("get_lidar_bev", {"t_s": 9}),
        ]
    signals = next(r for r in replies if r.get("kind") == "signal")
    trajectory = next(r for r in replies if r.get("kind") == "trajectory")
    lateral = abs(trajectory["final_offset_m"]["left"]) > 2
    views = [r for r in replies if r.get("frames")]
    if lateral and len(views) == 1:
        return [stub.tool_call("get_frames", {"camera": "side", "start_s": 7, "end_s": 11, "max_frames": 3})]
    missing = None in signals["series"]["speed_mps"]
    img = views[-1]["frames"][1]
    ref = {"source": "frame", "camera": img["camera"], "t_s": img["t_s"]}
    scene = {
        "weather": "clear",
        "lighting": "day",
        "road_type": "urban",
        "evidence": [ref],
        "confidence": 0.4 if missing or lateral else 0.93,
    }
    # The recorded shift alone leaves the label open; a reviewer's instruction settles it.
    told = any(m["role"] == "user" and str(m["content"]).startswith(HINT) for m in messages)
    if lateral and told:
        scene["confidence"] = 0.9
    ann = {
        "scene": scene,
        "events": [],
        "corner_case": {"is_corner_case": False, "reason": ""},
        "summary": "Missing signal interval" if missing else "Lateral displacement" if lateral else "Cruise",
    }
    acc = signals["stats"]["accel_long_mps2"]
    if acc["min"] is not None and acc["min"] <= -3:
        start = acc["t_min"]
        stop = signals["stats"]["speed_mps"]["t_min"]
        ann["events"].append(
            {
                "type": "hard_brake",
                "start_s": start,
                "end_s": stop,
                "confidence": 0.96,
                "evidence": [ref, {"source": "signal", "t_s": start, "end_s": stop}],
            }
        )
        ann["summary"] = "Braking to rest"
    if lateral and told:
        path = trajectory["points"]
        moving = [p["t_s"] for p in path if 0.2 < abs(p["y"]) < abs(path[-1]["y"]) - 0.2]
        ann["events"].append(
            {
                "type": "lane_change_right" if path[-1]["y"] < 0 else "lane_change_left",
                "start_s": moving[0],
                "end_s": moving[-1],
                "confidence": 0.9,
                "evidence": [ref, {"source": "trajectory", "t_s": path[0]["t_s"], "end_s": path[-1]["t_s"]}],
            }
        )
    return [stub.tool_call("submit_annotation", ann)]


async def run(args):
    logging.basicConfig(level=logging.WARNING, force=True)
    from aap import web
    from aap.worker import make_workers

    root = Path(args.root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()) and not (root / ".aap-demo").exists():
        raise ValueError("Choose a new directory dedicated to the demo")
    (root / ".aap-demo").touch()
    os.environ["AAP_DATA_ROOT"] = str(root)
    if not args.postgres:
        os.environ.pop("AAP_PG_DSN", None)
        os.environ["AAP_ICEBERG_CATALOG_URI"] = f"sqlite:///{root}/catalog.db"
    elif not all(os.environ.get(k) for k in ["AAP_PG_DSN", "AAP_ICEBERG_CATALOG_URI"]):
        raise ValueError("Configure isolated PostgreSQL and Iceberg catalog DSNs")
    for k in ("AAP_TOOLS_URL", "AZURE_STORAGE_ACCOUNT_NAME"):
        os.environ.pop(k, None)
    os.environ["AAP_PROJECT"] = "demo"
    loaded = recipes.load_all()
    prepare_demo(root)
    binary = args.temporal_bin or shutil.which("temporal")
    if not binary:
        raise ValueError("Install Temporal CLI or supply --temporal-bin for offline execution")
    async with AsyncExitStack() as stack:
        if args.offline:
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            os.environ.update(LITELLM_BASE_URL=f"http://127.0.0.1:{sock.getsockname()[1]}/v1", LITELLM_API_KEY="unused",
                              AAP_MODEL_VERSION=stub.MODEL, AAP_JUDGE_VERSION=stub.MODEL)
            model = stub.create_app(latency_s=0.45, agent=annotation_turn)
            server = uvicorn.Server(uvicorn.Config(model, access_log=False, log_level="warning"))
            server.capture_signals = nullcontext
            serving = asyncio.create_task(server.serve(sockets=[sock]))

            async def close_stub():
                server.should_exit = True
                await serving

            stack.push_async_callback(close_stub)
            while not server.started:
                if serving.done():
                    await serving
                    raise RuntimeError("The offline model stub failed to start")
                await asyncio.sleep(0.05)
        try:
            for spec in loaded.values():
                await cli.models(spec)
        except ValueError as e:   # tell now, not at the first submission
            raise SystemExit(f"{e}\nCheck LITELLM_BASE_URL and LITELLM_API_KEY, or use --offline") from None
        env = await stack.enter_async_context(
            await WorkflowEnvironment.start_local(
                dev_server_existing_path=binary, dev_server_database_filename=str(root / "temporal.db")
            )
        )
        for worker in make_workers(env.client, ["control", "agent", "eval", "io"], 32):
            await stack.enter_async_context(worker)
        app = web.create_app(env.client, demo=True)
        frontend = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=args.port, access_log=False))
        frontend.capture_signals = nullcontext
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, setattr, frontend, "should_exit", True)
        print(f"Workbench: http://127.0.0.1:{args.port}", flush=True)
        await frontend.serve()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", default="data/pilot")
    p.add_argument("--temporal-bin")
    p.add_argument("--port", type=int, default=8090)
    p.add_argument("--postgres", action="store_true", help="Use a dedicated test database")
    p.add_argument("--offline", action="store_true", help="Use the deterministic model stub; no LiteLLM, no spend")
    asyncio.run(run(p.parse_args()))
