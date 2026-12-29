import asyncio
import json
import uuid
from pathlib import Path

import numpy as np
import pytest
import pytest_asyncio
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from PIL import Image
from temporalio.testing import WorkflowEnvironment

from aap import recipes, results, storage
from aap.agent.graph import SUBMIT
from aap.bag.index import bag_uri, build_index
from aap.bag.mcapio import STATE_FIELDS, BagWriter
from aap.prep.common import to_jpeg
from aap.worker import make_workers
from aap.workflows import BatchWorkflow

RECIPES_DIR = Path(__file__).resolve().parents[1] / "recipes"

# One in-memory span sink for the session: the global tracer provider can be set only once.
SPANS = InMemorySpanExporter()
_provider = TracerProvider()
_provider.add_span_processor(SimpleSpanProcessor(SPANS))
trace.set_tracer_provider(_provider)
DURATION_S = 20.0
BRAKE_S = 8.0        # -5 m/s² from 10 m/s: stops at 10 s, pulls away at 14 s


def speed_at(t: float) -> float:
    if t < BRAKE_S:
        return 10.0
    if t < BRAKE_S + 2:
        return 10.0 - 5.0 * (t - BRAKE_S)
    if t < 14.0:
        return 0.0
    return 2.0 * (t - 14.0)


def make_bag(bag_id: str) -> str:
    """A 20 s synthetic bag: one camera at 10 Hz, LiDAR at 1 Hz, state at 50 Hz, GNSS at 10 Hz."""
    rng = np.random.default_rng(0)
    with storage.open_uri(bag_uri(bag_id), "wb") as f:
        w = BagWriter(f, metadata={"dataset": "synthetic", "license": "CC0-1.0"})
        for i in range(int(DURATION_S * 50) + 1):
            t = i / 50
            t_ns = int(t * 1e9)
            accel = -5.0 if BRAKE_S <= t < BRAKE_S + 2 else (2.0 if t >= 14.0 else 0.0)
            values = dict.fromkeys(STATE_FIELDS)
            values.update(speed_mps=speed_at(t), accel_long_mps2=accel, yaw_rate_dps=0.0)
            w.state(t_ns, values)
            if i % 5 == 0:
                shade = int(255 * t / DURATION_S)
                w.image("front", t_ns, to_jpeg(Image.new("RGB", (320, 180), (shade, 120, 255 - shade))))
                w.gnss(t_ns, 48.0 + 1e-6 * i, 11.0)
            if i % 50 == 0:
                xyz = rng.uniform(-30, 30, size=(500, 3)).astype(np.float32)
                w.pointcloud(t_ns, xyz, np.ones(500, dtype=np.float32))
        w.finish()
    build_index(bag_id)
    return bag_id


BAG = "synth-0001"


@pytest.fixture(scope="module")
def data_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("lake")
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("AAP_DATA_ROOT", str(root))
        mp.setenv("AAP_ICEBERG_CATALOG_URI", f"sqlite:///{root}/catalog.db")
        mp.delenv("AAP_PG_DSN", raising=False)
        mp.delenv("AAP_TOOLS_URL", raising=False)
        make_bag(BAG)
        yield root


@pytest.fixture(scope="module")
def rv(data_root) -> str:
    return next(iter(recipes.load_all(str(RECIPES_DIR))))


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def env():
    async with await WorkflowEnvironment.start_local() as env:
        yield env


@pytest_asyncio.fixture(loop_scope="module")
async def workers(env, rv):
    ws = make_workers(env.client, ["control", "agent", "eval", "io"], max_activities=20)
    tasks = [asyncio.create_task(w.run()) for w in ws]
    yield env.client
    for w in ws:
        await w.shutdown()
    await asyncio.gather(*tasks)


def tool_results(messages: list[dict], name: str) -> list[dict]:
    ids = {c["id"] for m in messages if m["role"] == "assistant" for c in m.get("tool_calls") or []
           if c["function"]["name"] == name}
    return [json.loads(m["content"]) for m in messages if m["role"] == "tool" and m["tool_call_id"] in ids
            and not m["content"].startswith(("ERROR", "not executed"))]


class ScriptedModel:
    """Fetch signals and frames around the brake, then submit. Variants exercise evaluator paths."""

    def __init__(self, bogus_turn=False, confidence=0.9):
        self.bogus_turn, self.confidence, self.calls = bogus_turn, confidence, []

    async def __call__(self, alias, messages, run_id, **kw):
        self.calls.append((alias, run_id))
        usage = {"calls": 1, "prompt_tokens": 1000, "completion_tokens": 50, "cached_tokens": 100}
        if "tools" not in kw:   # the judge
            return {"role": "assistant", "content": '{"agree": true, "score": 0.9, "issues": []}'}, usage
        frames = [f for r in tool_results(messages, "get_frames") for f in r["frames"]]
        if not frames:
            return self._call([("get_vehicle_signals", {"start_s": 6, "end_s": 16}),
                               ("get_frames", {"camera": "front", "start_s": 7, "end_s": 11, "max_frames": 2})]), usage
        feedback = any(m["role"] == "tool" and "evaluator rejected" in m["content"] for m in messages)
        events = [{"type": "hard_brake", "start_s": 8.0, "end_s": 10.0, "confidence": 0.9,
                   "evidence": [{"source": "signal", "t_s": 6.0, "end_s": 16.0}]}]
        if self.bogus_turn and not feedback:
            events.append({"type": "turn_left", "start_s": 2.0, "end_s": 3.0, "confidence": 0.9,
                           "evidence": [{"source": "frame", "camera": "front", "t_s": frames[0]["t_s"]}]})
        annotation = {"scene": {"weather": "clear", "lighting": "day", "road_type": "urban",
                                "confidence": self.confidence,
                                "evidence": [{"source": "frame", "camera": "front", "t_s": frames[0]["t_s"]}]},
                      "events": events, "corner_case": {"is_corner_case": False, "reason": ""}, "summary": "brakes to a stop"}
        return self._call([(SUBMIT, annotation)]), usage

    @staticmethod
    def _call(calls):
        return {"role": "assistant", "content": None, "tool_calls": [
            {"id": f"c{uuid.uuid4().hex[:8]}", "type": "function",
             "function": {"name": n, "arguments": json.dumps(a)}} for n, a in calls]}


def manifest_uri(name: str, task_ids: list[str]) -> str:
    target = storage.uri("manifests", f"{name}.txt")
    storage.write_bytes(target, ("\n".join(task_ids) + "\n").encode())
    return target


def record(rv: str, task_id: str) -> dict:
    return json.loads(storage.read_bytes(results.result_uri(rv, task_id)))


def batch_input(rv: str, batch: str, tasks: list[str], **kw) -> dict:
    return {"batch_id": batch, "manifest_uri": manifest_uri(batch, tasks), "recipe_version": rv, "shard_size": 2,
            "shards_per_run": 20, "shard_concurrency": 1, "bag_window": 1, **kw}


async def planned(handle) -> dict | None:
    progress = await handle.query(BatchWorkflow.progress)
    return progress if "n_shards" in progress else None


async def until(fn, timeout_s=30.0):
    """Poll an async query until it returns something truthy."""
    for _ in range(int(timeout_s * 10)):
        if out := await fn():
            return out
        await asyncio.sleep(0.1)
    raise AssertionError("condition not reached")
