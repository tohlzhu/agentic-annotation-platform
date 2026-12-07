from pathlib import Path

import numpy as np
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from PIL import Image

from aap import storage
from aap.bag.index import bag_uri, build_index
from aap.bag.mcapio import STATE_FIELDS, BagWriter
from aap.prep.common import to_jpeg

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
