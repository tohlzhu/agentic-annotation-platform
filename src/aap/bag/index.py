"""Per-bag index: manifest.json, keyframes.parquet (+ thumbnails) and signals.parquet.

The index is built from the MCAP itself, so it works for any bag that follows the
topic convention in aap.bag.mcapio, regardless of which converter produced it.
"""

from __future__ import annotations

import io
import json
import math

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from PIL import Image

from aap import storage
from aap.bag.mcapio import (
    CAMERA_TOPIC,
    GNSS_TOPIC,
    LIDAR_TOPIC,
    STATE_FIELDS,
    STATE_TOPIC,
    camera_of,
    iter_messages,
    summary,
)

INDEX_VERSION = "1"


def bag_uri(bag_id: str) -> str:
    return storage.uri("bags", f"{bag_id}.mcap")


def index_uri(bag_id: str, name: str) -> str:
    return storage.uri("index", bag_id, name)


def derived_uri(bag_id: str, *parts: str) -> str:
    return storage.uri("derived", bag_id, *parts)


def jpeg_thumbnail(data: bytes, max_side: int, quality: int = 80) -> bytes:
    im = Image.open(io.BytesIO(data)).convert("RGB")
    im.thumbnail((max_side, max_side))
    out = io.BytesIO()
    im.save(out, "JPEG", quality=quality)
    return out.getvalue()


def _enu(lat: np.ndarray, lon: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Equirectangular projection around the first fix; fine for a few km."""
    r = 6_378_137.0
    lat0 = math.radians(lat[0])
    x = np.radians(lon - lon[0]) * r * math.cos(lat0)
    y = np.radians(lat - lat[0]) * r
    return x, y


def _write_parquet(target: str, table: pa.Table) -> None:
    with storage.open_uri(target, "wb") as f:
        pq.write_table(table, f, compression="zstd")


def build_index(bag_id: str, keyframe_hz: float = 2.0, signal_hz: float = 10.0, thumb_side: int = 800) -> dict:
    src = bag_uri(bag_id)
    with storage.open_uri(src) as f:
        summ = summary(f)
    start, end = summ["start_ns"], summ["end_ns"]
    topics = summ["topics"]
    cameras = sorted(c for t in topics if (c := camera_of(t)))

    # Keyframes: first frame in every 1/keyframe_hz bucket, per camera.
    rows: dict[str, list] = {"t_s": [], "camera": [], "uri": [], "width": [], "height": []}
    seen: set[tuple[str, int]] = set()
    if cameras:
        with storage.open_uri(src) as f:
            for topic, t, msg in iter_messages(f, [CAMERA_TOPIC.format(c) for c in cameras]):
                cam = camera_of(topic)
                bucket = int((t - start) / 1e9 * keyframe_hz)
                if (cam, bucket) in seen:
                    continue
                seen.add((cam, bucket))
                thumb = jpeg_thumbnail(msg.data, thumb_side)
                t_s = (t - start) / 1e9
                target = derived_uri(bag_id, "keyframes", cam, f"{round(t_s * 1000):08d}.jpg")
                storage.write_bytes(target, thumb)
                w, h = Image.open(io.BytesIO(thumb)).size
                for k, v in zip(rows, (round(t_s, 3), cam, target, w, h)):
                    rows[k].append(v)
    _write_parquet(index_uri(bag_id, "keyframes.parquet"), pa.table(rows))

    # Signals: resample /vehicle/state and /gnss/fix onto a regular grid.
    state_t, state_v, gnss = [], [], []
    with storage.open_uri(src) as f:
        for topic, t, msg in iter_messages(f, [STATE_TOPIC, GNSS_TOPIC]):
            if topic == STATE_TOPIC:
                state_t.append(t)
                state_v.append([np.nan if msg.get(k) is None else msg[k] for k in STATE_FIELDS])
            else:
                gnss.append((t, msg.latitude, msg.longitude))
    grid = np.arange(0.0, (end - start) / 1e9 + 1e-9, 1.0 / signal_hz)
    cols: dict[str, np.ndarray] = {"t_s": np.round(grid, 3)}
    available = []
    if state_t:
        st = (np.array(state_t) - start) / 1e9
        sv = np.array(state_v, dtype=float)
        for k, name in enumerate(STATE_FIELDS):
            ok = ~np.isnan(sv[:, k])
            if ok.sum() >= 2:
                cols[name] = np.interp(grid, st[ok], sv[ok, k])
                available.append(name)
            else:
                cols[name] = np.full(len(grid), np.nan)
    if len(gnss) >= 2:
        g = np.array(gnss, dtype=float)
        gt = (g[:, 0] - start) / 1e9
        x, y = _enu(g[:, 1], g[:, 2])
        cols["lat"], cols["lon"] = np.interp(grid, gt, g[:, 1]), np.interp(grid, gt, g[:, 2])
        cols["x_m"], cols["y_m"] = np.interp(grid, gt, x), np.interp(grid, gt, y)
        available += ["lat", "lon", "x_m", "y_m"]
    _write_parquet(index_uri(bag_id, "signals.parquet"), pa.table({k: pa.array(v) for k, v in cols.items()}))

    def stat(name: str, fn) -> float | None:
        v = cols.get(name)
        return None if v is None or np.all(np.isnan(v)) else round(float(fn(v[~np.isnan(v)])), 3)

    distance = None
    if "x_m" in cols:
        distance = round(float(np.sum(np.hypot(np.diff(cols["x_m"]), np.diff(cols["y_m"])))), 1)
    manifest = {
        "bag_id": bag_id,
        "index_version": INDEX_VERSION,
        "source": summ["metadata"],
        "start_ns": start,
        "end_ns": end,
        "duration_s": round((end - start) / 1e9, 3),
        "cameras": cameras,
        "camera_window_s": [min(rows["t_s"]), max(rows["t_s"])] if rows["t_s"] else None,
        "has_lidar": LIDAR_TOPIC in topics,
        "signals": available,
        "topics": topics,
        "keyframes": len(rows["t_s"]),
        "stats": {
            "speed_max_mps": stat("speed_mps", np.max),
            "speed_min_mps": stat("speed_mps", np.min),
            "accel_long_min_mps2": stat("accel_long_mps2", np.min),
            "accel_long_max_mps2": stat("accel_long_mps2", np.max),
            "yaw_rate_absmax_dps": stat("yaw_rate_dps", lambda v: np.max(np.abs(v))),
            "distance_m": distance,
        },
    }
    storage.write_bytes(index_uri(bag_id, "manifest.json"), json.dumps(manifest, indent=1).encode())
    return manifest
