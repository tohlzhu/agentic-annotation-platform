"""Read-only bag tools used by the annotation agent (exposed over MCP by aap.tools.mcp_server).

All times are seconds relative to the bag start. Images are never returned inline: tools write
(cached, deterministic) JPEGs under derived/{bag_id}/ and return their URIs, and the agent runtime
decides which ones to show the model.
"""

from __future__ import annotations

import io
import json
import math
from functools import lru_cache

import numpy as np
import pyarrow.parquet as pq
from foxglove_schemas_protobuf.CompressedImage_pb2 import CompressedImage
from mcp.server.mcpserver.exceptions import ToolError as _MCPToolError
from PIL import Image, ImageDraw

from aap import storage
from aap.bag.index import bag_uri, derived_uri, index_uri, jpeg_thumbnail
from aap.bag.mcapio import CAMERA_TOPIC, LIDAR_TOPIC, STATE_FIELDS, iter_messages, pointcloud_xyzi, reader

MAX_FRAMES = 8
LIDAR_MERGE_S = 0.1
HARD_DECEL_MPS2 = -3.0


class ToolError(_MCPToolError):
    """An anticipated failure the model should read and correct (bad camera, no LiDAR, ...).

    MCP returns it as an is_error result carrying the message, rather than a generic crash.
    """


@lru_cache(maxsize=1024)
def _manifest_cached(bag_id: str) -> str:
    target = index_uri(bag_id, "manifest.json")
    if not storage.exists(target):
        raise ToolError(f"unknown bag_id {bag_id!r}")
    return storage.read_bytes(target).decode()


def manifest(bag_id: str) -> dict:
    return json.loads(_manifest_cached(bag_id))


def _signals(bag_id: str) -> dict[str, np.ndarray]:
    with storage.open_uri(index_uri(bag_id, "signals.parquet")) as f:
        table = pq.read_table(f)
    return {name: table.column(name).to_numpy(zero_copy_only=False).astype(float) for name in table.column_names}


def _stamps(bag_id: str, topic: str, start_ns: int | None = None, end_ns: int | None = None) -> list[int]:
    """Log times on a topic without decoding the payloads."""
    with storage.open_uri(bag_uri(bag_id)) as f:
        return [msg.log_time for _s, _c, msg in reader(f).iter_messages(
            topics=[topic], starting_at=start_ns, ending_before=end_ns, log_time_order=True)]


def _window(m: dict, start_s: float | None, end_s: float | None) -> tuple[float, float]:
    dur = m["duration_s"]
    lo = 0.0 if start_s is None else max(0.0, float(start_s))
    hi = dur if end_s is None else min(dur, float(end_s))
    if hi < lo:
        raise ToolError(f"empty window [{start_s}, {end_s}]; bag spans [0, {dur}] s")
    return lo, hi


def _r(v: float | None, nd: int = 2) -> float | None:
    return None if v is None or not math.isfinite(v) else round(float(v), nd)


def _local_minima(t: np.ndarray, v: np.ndarray, below: float, k: int = 3, gap_s: float = 2.0) -> list[dict]:
    """Up to k most negative samples below a threshold, at least gap_s apart."""
    out: list[dict] = []
    for i in np.argsort(v):
        if not math.isfinite(v[i]) or v[i] > below or len(out) == k:
            break
        if all(abs(t[i] - o["t_s"]) >= gap_s for o in out):
            out.append({"t_s": _r(t[i]), "value": _r(v[i])})
    return sorted(out, key=lambda o: o["t_s"])


def get_bag_overview(bag_id: str) -> dict:
    """Bag duration, sensors, signal summary and candidate moments worth looking at."""
    m = manifest(bag_id)
    sig = _signals(bag_id)
    t = sig["t_s"]
    candidates: dict[str, list] = {}
    if "accel_long_mps2" in m["signals"]:
        candidates["strong_decel"] = _local_minima(t, sig["accel_long_mps2"], HARD_DECEL_MPS2)
    if "speed_mps" in m["signals"]:
        candidates["stopped_intervals"] = _intervals(t[sig["speed_mps"] < 0.3], 1.5 * float(t[1] - t[0]))
    if "yaw_rate_dps" in m["signals"]:
        y = np.abs(sig["yaw_rate_dps"])
        i = int(np.nanargmax(y))
        candidates["max_yaw_rate"] = [{"t_s": _r(t[i]), "value": _r(sig["yaw_rate_dps"][i])}]
    return {
        "bag_id": bag_id,
        "duration_s": m["duration_s"],
        "cameras": m["cameras"],
        "camera_window_s": m["camera_window_s"],
        "has_lidar": m["has_lidar"],
        "signals": m["signals"],
        "stats": m["stats"],
        "candidates": candidates,
        "source": {k: m["source"].get(k) for k in ("dataset", "license") if k in m["source"]},
    }


def _intervals(times: np.ndarray, gap: float) -> list[list[float]]:
    out: list[list[float]] = []
    for x in times:
        if out and x - out[-1][1] <= gap:
            out[-1][1] = _r(x)
        else:
            out.append([_r(x), _r(x)])
    return out[:5]


def get_frames(bag_id: str, camera: str, start_s: float | None = None, end_s: float | None = None,
               max_frames: int = 4, max_side: int = 800) -> dict:
    """Up to max_frames camera frames evenly spread over [start_s, end_s]."""
    m = manifest(bag_id)
    if camera not in m["cameras"]:
        raise ToolError(f"camera {camera!r} not in bag; available: {m['cameras']}")
    max_frames = max(1, min(int(max_frames), MAX_FRAMES))
    max_side = max(256, min(int(max_side), 1280))
    lo, hi = _window(m, start_s, end_s)
    cw = m["camera_window_s"]
    if cw and (hi < cw[0] or lo > cw[1]):
        raise ToolError(f"no camera frames in [{lo}, {hi}] s; cameras cover [{cw[0]}, {cw[1]}] s")

    t0, topic = m["start_ns"], CAMERA_TOPIC.format(camera)
    stamps = _stamps(bag_id, topic, t0 + int(lo * 1e9), t0 + int(hi * 1e9) + 1)
    if not stamps:
        raise ToolError(f"no frames for camera {camera!r} in [{lo}, {hi}] s")
    targets = np.linspace(stamps[0], stamps[-1], max_frames) if len(stamps) > max_frames else stamps
    chosen = sorted({min(stamps, key=lambda s: abs(s - x)) for x in targets})

    def target_of(t: int) -> str:
        return derived_uri(bag_id, "frames", camera, f"{round((t - t0) / 1e6):08d}_{max_side}.jpg")

    images = {t: storage.read_bytes(target_of(t)) for t in chosen if storage.exists(target_of(t))}
    missing = set(chosen) - set(images)
    if missing:
        with storage.open_uri(bag_uri(bag_id)) as f:
            for _s, _c, msg in reader(f).iter_messages(topics=[topic], starting_at=min(missing),
                                                       ending_before=max(missing) + 1, log_time_order=True):
                if msg.log_time in missing:
                    images[msg.log_time] = jpeg_thumbnail(CompressedImage.FromString(msg.data).data, max_side)
                    storage.write_bytes(target_of(msg.log_time), images[msg.log_time])
    frames = []
    for t in chosen:
        w, h = Image.open(io.BytesIO(images[t])).size
        frames.append({"kind": "frame", "camera": camera, "t_s": round((t - t0) / 1e9, 3), "uri": target_of(t),
                       "width": w, "height": h})
    return {"camera": camera, "window_s": [lo, hi], "frames_in_window": len(stamps), "frames": frames}


_BEV_COLORS = np.array([[68, 1, 84], [59, 82, 139], [33, 145, 140], [94, 201, 98], [253, 231, 37]], float)


def _render_bev(pts: np.ndarray, range_m: float, px: int = 800) -> bytes:
    scale = px / (2 * range_m)
    c = px / 2
    keep = (np.abs(pts[:, 0]) < range_m) & (np.abs(pts[:, 1]) < range_m)
    p = pts[keep]
    col = np.clip(c - p[:, 1] * scale, 0, px - 1).astype(int)   # +y (left) -> left of image
    row = np.clip(c - p[:, 0] * scale, 0, px - 1).astype(int)   # +x (forward) -> up
    z = np.clip((p[:, 2] + 2.0) / 5.0, 0, 1) * (len(_BEV_COLORS) - 1)
    rgb = np.stack([np.interp(z, np.arange(len(_BEV_COLORS)), _BEV_COLORS[:, k]) for k in range(3)], 1)
    canvas = np.zeros((px, px, 3), np.uint8)
    for dr, dc in ((0, 0), (0, 1), (1, 0), (1, 1)):
        canvas[np.clip(row + dr, 0, px - 1), np.clip(col + dc, 0, px - 1)] = rgb.astype(np.uint8)
    im = Image.fromarray(canvas)
    d = ImageDraw.Draw(im)
    for r in range(10, int(range_m) + 1, 10):
        d.ellipse([c - r * scale, c - r * scale, c + r * scale, c + r * scale], outline=(90, 90, 90))
        d.text((c + 3, c - r * scale + 2), f"{r} m", fill=(160, 160, 160))
    d.rectangle([c - 0.9 * scale, c - 2.5 * scale, c + 0.9 * scale, c + 2.0 * scale], outline=(255, 60, 60), width=2)
    d.text((6, 6), "BEV, ego at centre, forward = up, colour = height", fill=(200, 200, 200))
    out = io.BytesIO()
    im.save(out, "JPEG", quality=90)
    return out.getvalue()


def get_lidar_bev(bag_id: str, t_s: float, range_m: float = 40.0) -> dict:
    """Bird's-eye-view rendering of LiDAR points merged within +-0.1 s of the nearest sweep to t_s."""
    m = manifest(bag_id)
    if not m["has_lidar"]:
        raise ToolError("this bag has no LiDAR; use camera frames and vehicle signals instead")
    range_m = float(max(10.0, min(float(range_m), 80.0)))
    t0 = m["start_ns"]
    want = t0 + int(float(t_s) * 1e9)
    stamps = _stamps(bag_id, LIDAR_TOPIC)
    if not stamps:
        raise ToolError("this bag has no LiDAR messages")
    near = min(stamps, key=lambda s: abs(s - want))
    actual = round((near - t0) / 1e9, 3)
    target = derived_uri(bag_id, "bev", f"{round(actual * 1000):08d}_{int(range_m)}m.jpg")
    dt = int(LIDAR_MERGE_S * 1e9)
    clouds = []
    with storage.open_uri(bag_uri(bag_id)) as f:
        for _topic, _t, msg in iter_messages(f, [LIDAR_TOPIC], near - dt, near + dt + 1):
            clouds.append(pointcloud_xyzi(msg))
    pts = np.concatenate(clouds)
    if not storage.exists(target):
        storage.write_bytes(target, _render_bev(pts, range_m))
    return {
        "kind": "bev", "t_s": actual, "uri": target, "range_m": range_m, "points": len(pts),
        "points_in_range": int((np.hypot(pts[:, 0], pts[:, 1]) < range_m).sum()),
        "note": "points come only from the sensors' fields of view; empty sectors are not free space",
    }


def get_vehicle_signals(bag_id: str, signals: list[str] | None = None, start_s: float | None = None,
                        end_s: float | None = None, max_points: int = 40) -> dict:
    """Downsampled vehicle signals in a window plus min/max/mean and when extrema occur."""
    m = manifest(bag_id)
    allowed = [s for s in (*STATE_FIELDS, "x_m", "y_m") if s in m["signals"]]
    names = list(signals or [s for s in STATE_FIELDS if s in allowed])
    bad = [s for s in names if s not in allowed]
    if bad:
        raise ToolError(f"signals {bad} not available; available: {allowed}")
    lo, hi = _window(m, start_s, end_s)
    sig = _signals(bag_id)
    sel = (sig["t_s"] >= lo - 1e-6) & (sig["t_s"] <= hi + 1e-6)
    t = sig["t_s"][sel]
    if len(t) == 0:
        raise ToolError(f"no samples in [{lo}, {hi}] s")
    idx = np.unique(np.linspace(0, len(t) - 1, min(len(t), max(2, min(int(max_points), 200)))).astype(int))
    stats, series = {}, {}
    for s in names:
        v = sig[s][sel]
        series[s] = [_r(x, 3) for x in v[idx]]
        stats[s] = {"min": _r(v.min(), 3), "t_min": _r(t[v.argmin()]), "max": _r(v.max(), 3),
                    "t_max": _r(t[v.argmax()]), "mean": _r(v.mean(), 3)}
    return {"kind": "signal", "window_s": [lo, hi], "t_s": [_r(x) for x in t[idx]], "series": series, "stats": stats}


def get_ego_trajectory(bag_id: str, start_s: float | None = None, end_s: float | None = None,
                       max_points: int = 20) -> dict:
    """Ego path in a frame aligned with the initial heading: x forward, y left (metres)."""
    m = manifest(bag_id)
    if "x_m" not in m["signals"]:
        raise ToolError("this bag has no GNSS track")
    lo, hi = _window(m, start_s, end_s)
    sig = _signals(bag_id)
    sel = (sig["t_s"] >= lo - 1e-6) & (sig["t_s"] <= hi + 1e-6)
    t, x, y = sig["t_s"][sel], sig["x_m"][sel], sig["y_m"][sel]
    if len(t) < 2:
        raise ToolError(f"not enough samples in [{lo}, {hi}] s")
    seg = np.hypot(np.diff(x), np.diff(y))
    dist = float(seg.sum())
    # Initial heading from the first ~3 m of travel (GNSS jitter makes single steps noisy).
    # Headings from the first / last ~3 m of travel (single GNSS steps are noisy).
    cum = np.concatenate([[0.0], np.cumsum(seg)])
    i0 = min(int(np.searchsorted(cum, 3.0)), len(x) - 1)
    i1 = max(int(np.searchsorted(cum, dist - 3.0)) - 1, 0)
    h0 = math.atan2(y[i0] - y[0], x[i0] - x[0]) if dist > 0.5 else 0.0
    dx, dy = x - x[0], y - y[0]
    fx = dx * math.cos(h0) + dy * math.sin(h0)
    fy = -dx * math.sin(h0) + dy * math.cos(h0)
    heading_change = None
    if dist > 10.0:
        h1 = math.atan2(y[-1] - y[i1], x[-1] - x[i1])
        heading_change = _r(math.degrees((h1 - h0 + math.pi) % (2 * math.pi) - math.pi), 1)
    idx = np.unique(np.linspace(0, len(t) - 1, min(len(t), max(2, min(int(max_points), 100)))).astype(int))
    return {
        "kind": "trajectory", "window_s": [lo, hi], "distance_m": _r(dist, 1),
        "heading_change_deg": heading_change, "final_offset_m": {"forward": _r(fx[-1], 1), "left": _r(fy[-1], 1)},
        "points": [{"t_s": _r(t[i]), "x": _r(fx[i], 1), "y": _r(fy[i], 1)} for i in idx],
    }


TOOLS = [get_bag_overview, get_frames, get_lidar_bev, get_vehicle_signals, get_ego_trajectory]
