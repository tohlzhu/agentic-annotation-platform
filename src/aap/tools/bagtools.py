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
from aap.bag.index import bag_uri, derived_uri, index_uri
from aap.bag.mcapio import CAMERA_TOPIC, LIDAR_TOPIC, STATE_FIELDS, iter_messages, pointcloud_xyzi, reader

MAX_FRAMES = 8
LIDAR_MERGE_S = 0.1
HARD_DECEL_MPS2 = -3.0


class ToolError(_MCPToolError):
    """An anticipated failure the model should read and correct (bad camera, no LiDAR, ...).

    MCP returns it as an is_error result carrying the message, rather than a generic crash.
    """


@lru_cache(maxsize=1024)
def _manifest_cached(bag_id: str, revision: str) -> str:
    target = index_uri(bag_id, "manifest.json")
    if not storage.exists(target):
        raise ToolError(f"unknown bag_id {bag_id!r}")
    return storage.read_bytes(target).decode()


def manifest(bag_id: str) -> dict:
    target = index_uri(bag_id, "manifest.json")
    fs, path = storage.fs_and_path(target)
    try:
        info = fs.info(path)
    except FileNotFoundError as e:
        raise ToolError(f"unknown bag_id {bag_id!r}") from e
    revision = info.get("etag") or (info.get("ino"), info.get("mtime"), info.get("size"))
    return json.loads(_manifest_cached(bag_id, str(revision)))


def load_signals(bag_id: str) -> dict[str, np.ndarray]:
    bag_id = manifest(bag_id).get("physical_id", bag_id)
    with storage.open_uri(index_uri(bag_id, "signals.parquet")) as f:
        table = pq.read_table(f)
    return {name: table.column(name).to_numpy(zero_copy_only=False).astype(float) for name in table.column_names}


def _stamps(bag_id: str, topic: str, start_ns: int | None = None, end_ns: int | None = None) -> list[int]:
    """Log times on a topic without decoding the payloads (index v1 has no timestamp tables)."""
    with storage.open_uri(bag_uri(bag_id)) as f:
        return [msg.log_time for _s, _c, msg in reader(f).iter_messages(
            topics=[topic], starting_at=start_ns, ending_before=end_ns, log_time_order=True)]


def _has_stamp_index(m: dict) -> bool:
    return int(m.get("index_version", "1")) >= 2


def _read_index(bag_id: str, name: str):
    with storage.open_uri(index_uri(bag_id, name)) as f:
        return pq.read_table(f)


def frame_stamps(bag_id: str, m: dict, camera: str, lo_ns: int, hi_ns: int) -> tuple[list[int], dict]:
    """Frame log times in [lo_ns, hi_ns] and their source sizes {t_ns: (w, h)} (empty for index v1)."""
    if not _has_stamp_index(m):
        return _stamps(bag_id, CAMERA_TOPIC.format(camera), lo_ns, hi_ns + 1), {}
    table = _read_index(bag_id, "frames.parquet")
    cam = table.column("camera").to_numpy(zero_copy_only=False)
    t = table.column("t_ns").to_numpy()
    sel = np.flatnonzero((cam == camera) & (t >= lo_ns) & (t <= hi_ns))
    w, h = table.column("width").to_numpy()[sel], table.column("height").to_numpy()[sel]
    stamps = [int(x) for x in t[sel]]
    return stamps, {s: (int(a), int(b)) for s, a, b in zip(stamps, w, h)}


def thumbnail_size(width: int, height: int, max_side: int) -> tuple[int, int]:
    """Size of jpeg_thumbnail's output for a width x height source (never upscaled)."""
    scale = min(1.0, max_side / max(width, height))
    return max(1, round(width * scale)), max(1, round(height * scale))


def jpeg_thumbnail(data: bytes, max_side: int, quality: int = 80) -> bytes:
    im = Image.open(io.BytesIO(data))
    size = thumbnail_size(*im.size, max_side)
    im.draft("RGB", (2 * size[0], 2 * size[1]))   # JPEG: decode at a reduced scale, still >= 2x the target
    im = im.convert("RGB")
    if im.size != size:
        im = im.resize(size, Image.Resampling.BICUBIC)
    out = io.BytesIO()
    im.save(out, "JPEG", quality=quality)
    return out.getvalue()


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
    bag_id = m.get("physical_id", bag_id)
    sig = load_signals(bag_id)
    t = sig["t_s"]
    candidates: dict[str, list] = {}
    if "accel_long_mps2" in m["signals"]:
        candidates["strong_decel"] = _local_minima(t, sig["accel_long_mps2"], HARD_DECEL_MPS2)
    if "speed_mps" in m["signals"]:
        step = float(t[1] - t[0]) if len(t) > 1 else 0.0
        candidates["stopped_intervals"] = _intervals(t[sig["speed_mps"] < 0.3], 1.5 * step)
    if "yaw_rate_dps" in m["signals"]:
        y = np.abs(sig["yaw_rate_dps"])
        if np.isfinite(y).any():
            i = int(np.nanargmax(np.where(np.isfinite(y), y, np.nan)))
            candidates["max_yaw_rate"] = [{"t_s": _r(t[i]), "value": _r(sig["yaw_rate_dps"][i])}]
    return {
        "bag_id": bag_id,
        "duration_s": m["duration_s"], "checksum":m.get("checksum"),
        "cameras": m["cameras"],
        "camera_window_s": m["camera_window_s"],
        "has_lidar": m["has_lidar"],
        "signals": m["signals"],
        "stats": m["stats"], "quality":m.get("quality",{}),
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
    bag_id = m.get("physical_id", bag_id)
    if camera not in m["cameras"]:
        raise ToolError(f"camera {camera!r} not in bag; available: {m['cameras']}")
    max_frames = max(1, min(int(max_frames), MAX_FRAMES))
    max_side = max(256, min(int(max_side), 1280))
    lo, hi = _window(m, start_s, end_s)
    cw = m["camera_window_s"]
    if cw and (hi < cw[0] or lo > cw[1]):
        raise ToolError(f"no camera frames in [{lo}, {hi}] s; cameras cover [{cw[0]}, {cw[1]}] s")

    t0, topic = m["start_ns"], CAMERA_TOPIC.format(camera)
    stamps, sizes = frame_stamps(bag_id, m, camera, t0 + int(lo * 1e9), t0 + int(hi * 1e9))
    if not stamps:
        raise ToolError(f"no frames for camera {camera!r} in [{lo}, {hi}] s")
    targets = np.linspace(stamps[0], stamps[-1], max_frames) if len(stamps) > max_frames else stamps
    chosen = sorted({min(stamps, key=lambda s: abs(s - x)) for x in targets})

    def target_of(t: int) -> str:
        return derived_uri(bag_id, "frames", camera, f"{round((t - t0) / 1e6):08d}_{max_side}.jpg")

    rendered = {}
    missing = {t for t in chosen if not storage.exists(target_of(t))}
    if missing:
        with storage.open_uri(bag_uri(bag_id)) as f:
            stream = reader(f)
            summary = stream.get_summary()
            # Use separate seeks for remote chunks instead of reading the entire first-to-last span.
            chunks = summary.chunk_indexes if summary else []
            groups = {}
            for stamp in sorted(missing):
                part = next((i for i,c in enumerate(chunks)
                             if c.message_start_time <= stamp <= c.message_end_time), -1)
                groups.setdefault(part, []).append(stamp)
            for stamps_in_chunk in groups.values():
                for _s, _c, msg in stream.iter_messages(topics=[topic], starting_at=stamps_in_chunk[0],
                                                       ending_before=stamps_in_chunk[-1]+1, log_time_order=True):
                    if msg.log_time in missing:
                        rendered[msg.log_time] = jpeg_thumbnail(CompressedImage.FromString(msg.data).data, max_side)
                        storage.write_bytes(target_of(msg.log_time), rendered[msg.log_time])
    frames = []
    for t in chosen:
        if t in sizes:
            w, h = thumbnail_size(*sizes[t], max_side)
        else:   # index v1 has no frame sizes: read the rendered JPEG
            w, h = Image.open(io.BytesIO(rendered.get(t) or storage.read_bytes(target_of(t)))).size
        frames.append({"kind": "frame", "camera": camera, "t_s": round((t - t0) / 1e9, 3), "uri": target_of(t),
                       "width": w, "height": h})
    return {"camera": camera, "window_s": [lo, hi], "frames_in_window": len(stamps), "frames": frames}


def nearest_frame(bag_id: str, camera: str, t_s: float) -> dict:
    """The frame closest to t_s, for people who browse a clip (not a tool of the agent)."""
    m = manifest(bag_id)
    if camera not in m["cameras"]:
        raise ToolError(f"camera {camera!r} not in bag; available: {m['cameras']}")
    t0 = m["start_ns"]
    stamps, _sizes = frame_stamps(m.get("physical_id", bag_id), m, camera, t0, t0 + int(m["duration_s"] * 1e9))
    if not stamps:
        raise ToolError(f"no frames for camera {camera!r}")
    at = (min(stamps, key=lambda s: abs(s - t0 - t_s * 1e9)) - t0) / 1e9
    return get_frames(bag_id, camera, at - 0.0005, at + 0.0005, max_frames=1)["frames"][0]


_BEV_COLORS = np.array([[68, 1, 84], [59, 82, 139], [33, 145, 140], [94, 201, 98], [253, 231, 37]], float)


def _render_bev(pts: np.ndarray, range_m: float, px: int = 800) -> bytes:
    scale = px / (2 * range_m)
    c = px / 2
    keep = (np.abs(pts[:, 0]) < range_m) & (np.abs(pts[:, 1]) < range_m)
    p = pts[keep]
    p = p[np.argsort(p[:, 2], kind="stable")]   # higher points are drawn last, on top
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
    bag_id = m.get("physical_id", bag_id)
    if not m["has_lidar"]:
        raise ToolError("this bag has no LiDAR; use camera frames and vehicle signals instead")
    range_m = float(max(10.0, min(float(range_m), 80.0)))
    t0 = m["start_ns"]
    want = t0 + int(float(t_s) * 1e9)
    if _has_stamp_index(m):
        stamps = _read_index(bag_id, "lidar.parquet").column("t_ns").to_numpy()
    else:
        stamps = np.array(_stamps(bag_id, LIDAR_TOPIC), dtype=np.int64)
    if not len(stamps):
        raise ToolError("this bag has no LiDAR messages")
    near = int(stamps[np.argmin(np.abs(stamps - want))])
    actual = round((near - t0) / 1e9, 3)
    target = derived_uri(bag_id, "bev", f"{round(actual * 1000):08d}_{range_m:g}m.jpg")
    counts_uri = target.removesuffix(".jpg") + ".json"
    if storage.exists(counts_uri):   # written after the image
        counts = json.loads(storage.read_bytes(counts_uri))
    else:
        dt = int(LIDAR_MERGE_S * 1e9)
        with storage.open_uri(bag_uri(bag_id)) as f:
            clouds = [pointcloud_xyzi(msg) for _topic, _t, msg in
                      iter_messages(f, [LIDAR_TOPIC], near - dt, near + dt + 1)]
        pts = np.concatenate(clouds) if clouds else np.empty((0, 4), np.float32)
        storage.write_bytes(target, _render_bev(pts, range_m))
        counts = {"points": len(pts), "points_in_range": int((np.hypot(pts[:, 0], pts[:, 1]) < range_m).sum())}
        storage.write_bytes(counts_uri, json.dumps(counts).encode())
    return {
        "kind": "bev", "t_s": actual, "uri": target, "range_m": range_m, **counts,
        "note": "points come only from the sensors' fields of view; empty sectors are not free space",
    }


def get_vehicle_signals(bag_id: str, signals: list[str] | None = None, start_s: float | None = None,
                        end_s: float | None = None, max_points: int = 40) -> dict:
    """Downsampled vehicle signals in a window plus min/max/mean and when extrema occur."""
    m = manifest(bag_id)
    bag_id = m.get("physical_id", bag_id)
    allowed = [s for s in (*STATE_FIELDS, "x_m", "y_m") if s in m["signals"]]
    names = list(signals or [s for s in STATE_FIELDS if s in allowed])
    bad = [s for s in names if s not in allowed]
    if bad:
        raise ToolError(f"signals {bad} not available; available: {allowed}")
    lo, hi = _window(m, start_s, end_s)
    sig = load_signals(bag_id)
    sel = (sig["t_s"] >= lo - 1e-6) & (sig["t_s"] <= hi + 1e-6)
    t = sig["t_s"][sel]
    if len(t) == 0:
        raise ToolError(f"no samples in [{lo}, {hi}] s")
    idx = np.unique(np.linspace(0, len(t) - 1, min(len(t), max(2, min(int(max_points), 200)))).astype(int))
    stats, series = {}, {}
    for s in names:
        v = sig[s][sel]
        series[s] = [_r(x, 3) for x in v[idx]]
        v = np.where(np.isfinite(v), v, np.nan)
        if np.isnan(v).all():   # signal not sampled in this window
            stats[s] = dict.fromkeys(("min", "t_min", "max", "t_max", "mean"))
            continue
        i, j = int(np.nanargmin(v)), int(np.nanargmax(v))
        stats[s] = {"min": _r(v[i], 3), "t_min": _r(t[i]), "max": _r(v[j], 3), "t_max": _r(t[j]),
                    "mean": _r(np.nanmean(v), 3)}
    quality = {name: sig["quality_"+name][sel][idx].astype(int).tolist()
               for name in names if "quality_"+name in sig}
    return {"kind": "signal", "window_s": [lo, hi], "t_s": [_r(x,3) for x in t[idx]], "series": series,
            "stats": stats, "quality":quality}


def get_ego_trajectory(bag_id: str, start_s: float | None = None, end_s: float | None = None,
                       max_points: int = 20) -> dict:
    """Ego path in a frame aligned with the initial heading: x forward, y left (metres).

    heading_change_deg accumulates the turning along the path (+ left), so a U-turn reads about 180.
    """
    m = manifest(bag_id)
    bag_id = m.get("physical_id", bag_id)
    if "x_m" not in m["signals"]:
        raise ToolError("this bag has no GNSS track")
    lo, hi = _window(m, start_s, end_s)
    sig = load_signals(bag_id)
    sel = (sig["t_s"] >= lo - 1e-6) & (sig["t_s"] <= hi + 1e-6)
    t, x, y = sig["t_s"][sel], sig["x_m"][sel], sig["y_m"][sel]
    ok = np.isfinite(x) & np.isfinite(y)
    t, x, y = t[ok], x[ok], y[ok]
    if len(t) < 2:
        raise ToolError(f"not enough samples in [{lo}, {hi}] s")
    seg = np.hypot(np.diff(x), np.diff(y))
    dist = float(seg.sum())
    # Headings are taken over >= ~3 m of travel (GNSS jitter makes single steps noisy).
    cum = np.concatenate([[0.0], np.cumsum(seg)])
    i0 = min(int(np.searchsorted(cum, 3.0)), len(x) - 1)
    h0 = math.atan2(y[i0] - y[0], x[i0] - x[0]) if dist > 0.5 else 0.0
    dx, dy = x - x[0], y - y[0]
    fx = dx * math.cos(h0) + dy * math.sin(h0)
    fy = -dx * math.sin(h0) + dy * math.cos(h0)
    heading_change = None
    if dist > 10.0:
        k = np.unique(np.searchsorted(cum, np.linspace(0.0, dist, int(dist // 3.0) + 1)).clip(0, len(x) - 1))
        h = np.unwrap(np.arctan2(np.diff(y[k]), np.diff(x[k])))
        heading_change = _r(math.degrees(h[-1] - h[0]), 1)
    idx = np.unique(np.linspace(0, len(t) - 1, min(len(t), max(2, min(int(max_points), 100)))).astype(int))
    return {
        "kind": "trajectory", "window_s": [lo, hi], "distance_m": _r(dist, 1),
        "heading_change_deg": heading_change, "final_offset_m": {"forward": _r(fx[-1], 1), "left": _r(fy[-1], 1)},
        "points": [{"t_s": _r(t[i]), "x": _r(fx[i], 1), "y": _r(fy[i], 1)} for i in idx],
    }


TOOLS = [get_bag_overview, get_frames, get_lidar_bev, get_vehicle_signals, get_ego_trajectory]
