"""Per-bag index: manifest.json, frames.parquet, lidar.parquet and signals.parquet.

The index is built from the MCAP itself, so it works for any bag that follows the
topic convention in aap.bag.mcapio, regardless of which converter produced it.
frames.parquet (camera, t_ns, width, height) and lidar.parquet (t_ns) let the bag tools pick
messages without scanning the MCAP; images are rendered on demand by the tools.
"""

from __future__ import annotations

import hashlib
import io
import itertools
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

INDEX_VERSION = "2"   # 2: frames.parquet / lidar.parquet replace keyframes.parquet and its thumbnails


def bag_uri(bag_id: str) -> str:
    return storage.uri("bags", f"{storage.check_id(bag_id, 'bag id')}.mcap")


def index_uri(bag_id: str, name: str) -> str:
    return storage.uri("index", storage.check_id(bag_id, "bag id"), name)


def derived_uri(bag_id: str, *parts: str) -> str:
    return storage.uri("derived", storage.check_id(bag_id, "bag id"), *parts)


def _enu(lat: np.ndarray, lon: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Equirectangular projection around the first fix; fine for a few km."""
    r = 6_378_137.0
    lat0 = math.radians(lat[0])
    x = np.radians(lon - lon[0]) * r * math.cos(lat0)
    y = np.radians(lat - lat[0]) * r
    return x, y


def _write_parquet(target: str, table: pa.Table) -> None:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="zstd")
    storage.write_bytes(target, buf.getvalue())


def _sample(grid, times, values):
    """Reject ambiguous duplicate stamps and never bridge a gap longer than one second."""
    ok = np.isfinite(values)
    input_times = times
    times, idx, counts = np.unique(times[ok], return_index=True, return_counts=True)
    original = values[ok]
    values = original[idx]
    for i in np.flatnonzero(counts > 1):
        if not np.all(original[times[i] == np.asarray(input_times)[ok]] == values[i]):
            values[i] = np.nan
    v = np.interp(grid, times, values, left=np.nan, right=np.nan)
    pos = np.searchsorted(times, grid)
    exact = np.isin(grid, times)
    gap = times[pos.clip(max=len(times)-1)] - times[(pos-1).clip(min=0)]
    v[(gap > 1.0) & ~exact] = np.nan
    return v, np.where(~np.isfinite(v), 0, np.where(exact, 2, 1))


def build_index(bag_id: str, signal_hz: float = 10.0, *, local_path: str | None = None,
                checksum: str | None = None) -> dict:
    src = local_path or bag_uri(bag_id)
    if not checksum:
        with storage.open_uri(src) as f:
            checksum = hashlib.file_digest(f, "sha256").hexdigest()
    with storage.open_uri(src) as f:
        summ = summary(f)
    start, end = summ["start_ns"], summ["end_ns"]
    topics = summ["topics"]
    cameras = sorted(c for t in topics if (c := camera_of(t)))

    # One pass: frame stamps and sizes (from the JPEG header), LiDAR stamps, state and GNSS samples.
    frames: dict[str, list] = {"camera": [], "t_ns": [], "width": [], "height": []}
    lidar_t, state_t, state_v, gnss = [], [], [], []
    with storage.open_uri(src) as f:
        for topic, t, msg in iter_messages(f, [*(CAMERA_TOPIC.format(c) for c in cameras),
                                               LIDAR_TOPIC, STATE_TOPIC, GNSS_TOPIC]):
            if topic == STATE_TOPIC:
                state_t.append(t)
                state_v.append([np.nan if msg.get(k) is None else msg[k] for k in STATE_FIELDS])
            elif topic == GNSS_TOPIC:
                gnss.append((t, msg.latitude, msg.longitude))
            elif topic == LIDAR_TOPIC:
                lidar_t.append(t)
            else:
                w, h = Image.open(io.BytesIO(msg.data)).size
                for k, v in zip(frames, (camera_of(topic), t, w, h)):
                    frames[k].append(v)
    frame_table = pa.table({"camera": pa.array(frames["camera"], pa.string()),
                            "t_ns": pa.array(frames["t_ns"], pa.int64()),
                            "width": pa.array(frames["width"], pa.int32()),
                            "height": pa.array(frames["height"], pa.int32())})
    _write_parquet(index_uri(bag_id, "frames.parquet"), frame_table.sort_by([("camera", "ascending"),
                                                                              ("t_ns", "ascending")]))
    _write_parquet(index_uri(bag_id, "lidar.parquet"), pa.table({"t_ns": pa.array(lidar_t, pa.int64())}))

    # Signals: resample /vehicle/state and /gnss/fix onto a regular grid; NaN outside the samples' span.
    grid = np.arange(0.0, (end - start) / 1e9 + 1e-9, 1.0 / signal_hz)
    cols: dict[str, np.ndarray] = {"t_s": np.round(grid, 3)}
    available = []
    if state_t:
        st = (np.array(state_t) - start) / 1e9
        sv = np.array(state_v, dtype=float)
        for k, name in enumerate(STATE_FIELDS):
            ok = ~np.isnan(sv[:, k])
            if ok.sum() >= 2:
                cols[name], cols["quality_"+name] = _sample(grid, st, sv[:, k])
                available.append(name)
            else:
                cols[name] = np.full(len(grid), np.nan)
    if len(gnss) >= 2:
        g = np.array(gnss, dtype=float)
        gt = (g[:, 0] - start) / 1e9
        x, y = _enu(g[:, 1], g[:, 2])
        for name, vec in zip(("lat","lon","x_m","y_m"), (g[:,1],g[:,2],x,y)):
            cols[name], cols["quality_"+name] = _sample(grid, gt, vec)
        available += ["lat", "lon", "x_m", "y_m"]
    _write_parquet(index_uri(bag_id, "signals.parquet"), pa.table({k: pa.array(v) for k, v in cols.items()}))

    def stat(name: str, fn) -> float | None:
        v = cols.get(name)
        return None if v is None or np.all(np.isnan(v)) else round(float(fn(v[~np.isnan(v)])), 3)

    distance = None
    if "x_m" in cols:
        distance = round(float(np.nansum(np.hypot(np.diff(cols["x_m"]), np.diff(cols["y_m"])))), 1)
    manifest = {
        "bag_id": bag_id,
        "index_version": INDEX_VERSION, "checksum": checksum,
        "quality": {"duplicate_stamps": len(state_t)-len(set(state_t)),
                    "reversed_stamps": sum(a>b for a,b in itertools.pairwise(state_t)),
                    "max_gap_s": max(((b-a)/1e9 for a,b in itertools.pairwise(state_t)), default=0),
                    "missing": {k:int(np.isnan(cols[k]).sum()) for k in available}},
        "source": summ["metadata"],
        "start_ns": start,
        "end_ns": end,
        "duration_s": round((end - start) / 1e9, 3),
        "cameras": cameras,
        "camera_window_s": ([round((min(frames["t_ns"]) - start) / 1e9, 3),
                             round((max(frames["t_ns"]) - start) / 1e9, 3)] if frames["t_ns"] else None),
        "has_lidar": LIDAR_TOPIC in topics,
        "signals": available,
        "topics": topics,
        "frames": len(frames["t_ns"]),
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
