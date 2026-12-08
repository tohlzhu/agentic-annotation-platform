"""A2D2 sensor-fusion preview drive -> canonical MCAP bag.

Input: one extracted drive directory of a2d2-preview.tar (camera/, lidar/, bus_signals_*.json) and the
dataset's cams_lidars.json (sensor poses).
License: CC BY-ND 4.0 - converted bags and derived labels must not be redistributed.
"""

from __future__ import annotations

import glob
import json
import os
from functools import partial

import numpy as np
from PIL import Image

from aap.bag.mcapio import BagWriter
from aap.prep.common import to_jpeg, write_ordered

US = 1000  # microseconds -> nanoseconds


def bag_id_for(drive_dir: str) -> str:
    return "a2d2-" + os.path.basename(os.path.normpath(drive_dir))


def _frames(drive_dir: str, cam_dir: str) -> list[tuple[int, str, str]]:
    """(t_ns, png_path, npz_path) per frame of one camera."""
    out = []
    for meta_path in sorted(glob.glob(os.path.join(drive_dir, "camera", cam_dir, "*.json"))):
        with open(meta_path) as f:
            meta = json.load(f)
        png = os.path.join(os.path.dirname(meta_path), meta["image_png"])
        npz = os.path.join(drive_dir, "lidar", cam_dir, meta["pcld_npz"])
        out.append((meta["cam_tstamp"] * US, png, npz))
    return sorted(out)   # write_ordered needs each stream in time order; file names need not be


def _camera_stream(camera: str, frames, quality: int):
    for t, png, _ in frames:
        def write(w: BagWriter, png=png, t=t):
            with Image.open(png) as im:
                w.image(camera, t, to_jpeg(im, quality))
        yield t, write


def _view_to_vehicle(view: dict) -> tuple[np.ndarray, np.ndarray]:
    """Rotation rows (view axes in the vehicle frame) and origin of an A2D2 camera view."""
    x, y = np.asarray(view["x-axis"], float), np.asarray(view["y-axis"], float)
    return np.stack([x, y, np.cross(x, y)]), np.asarray(view["origin"], float)


def _lidar_stream(frames, rotation: np.ndarray, origin: np.ndarray):
    # Each per-camera npz holds the points seen by that camera, in that camera's view frame.
    for t, _, npz in frames:
        if not os.path.exists(npz):
            continue

        def write(w: BagWriter, npz=npz, t=t):
            with np.load(npz) as z:
                ok = z["pcloud_attr.valid"]
                xyz = z["pcloud_points"][ok] @ rotation + origin
                w.pointcloud(t, xyz.astype(np.float32), z["pcloud_attr.reflectance"][ok].astype(np.float32))
        yield t, write


def _signal(bus: dict, name: str) -> tuple[np.ndarray, np.ndarray]:
    v = np.asarray(bus[name]["values"], dtype=float)
    v = v[np.argsort(v[:, 0], kind="stable")]
    return v[:, 0] * US, v[:, 1]


def _state_stream(bus: dict, t0: int, t1: int):
    t_speed, speed_kmh = _signal(bus, "vehicle_speed")
    sel = (t_speed >= t0) & (t_speed <= t1)
    grid = t_speed[sel]

    def at(name: str) -> np.ndarray:
        t, v = _signal(bus, name)
        return np.interp(grid, t, v)

    steer = at("steering_angle_calculated") * (1 - 2 * np.round(at("steering_angle_calculated_sign")))
    cols = {
        "speed_mps": speed_kmh[sel] / 3.6,
        "accel_long_mps2": at("acceleration_x"),
        "accel_lat_mps2": at("acceleration_y"),
        "yaw_rate_dps": at("angular_velocity_omega_z"),
        "steering_deg": steer,
        "brake_bar": at("brake_pressure"),
        "accel_pedal_pct": at("accelerator_pedal"),
    }
    for k, t in enumerate(grid):
        values = {name: col[k] for name, col in cols.items()}
        yield int(t), partial(lambda w, t, values: w.state(t, values), t=int(t), values=values)


def _gnss_stream(bus: dict, t0: int, t1: int):
    t, lat = _signal(bus, "latitude_degree")

    def at(name: str) -> np.ndarray:
        # Each signal is its own bus channel with its own stamps: resample onto the latitude stamps.
        ts, v = _signal(bus, name)
        return np.interp(t, ts, v)

    lat = lat * (1 - 2 * np.round(at("latitude_direction")))
    lon = at("longitude_degree") * (1 - 2 * np.round(at("longitude_direction")))
    for k in np.nonzero((t >= t0) & (t <= t1))[0]:
        yield int(t[k]), partial(lambda w, t, a, b: w.gnss(t, a, b), t=int(t[k]), a=float(lat[k]), b=float(lon[k]))


def convert_drive(drive_dir: str, out, margin_s: float = 10.0, jpeg_quality: int = 90,
                  cams_lidars: str | None = None) -> dict:
    """Write one MCAP for the drive's camera clip plus +/- margin_s of bus signals.

    LiDAR points are transformed into the vehicle frame (x forward, y left, z up).
    cams_lidars defaults to <drive_dir>/../../cams_lidars.json (the layout of the extracted tar).
    """
    cams_lidars = cams_lidars or os.path.join(drive_dir, os.pardir, os.pardir, "cams_lidars.json")
    with open(cams_lidars) as f:
        views = json.load(f)["cameras"]
    cams = sorted(os.listdir(os.path.join(drive_dir, "camera")))
    frames = {c: _frames(drive_dir, c) for c in cams}
    all_t = [t for fr in frames.values() for t, _, _ in fr]
    t0, t1 = min(all_t) - int(margin_s * 1e9), max(all_t) + int(margin_s * 1e9)
    with open(glob.glob(os.path.join(drive_dir, "bus_signals_*.json"))[0]) as f:
        bus = json.load(f)
    meta = {
        "dataset": "a2d2",
        "drive": os.path.basename(os.path.normpath(drive_dir)),
        "license": "CC BY-ND 4.0",
        "attribution": "A2D2, Audi AG (https://www.a2d2.audi)",
    }
    writer = BagWriter(out, metadata=meta)
    streams = [_camera_stream(c.removeprefix("cam_"), frames[c], jpeg_quality) for c in cams]
    streams += [_lidar_stream(frames[c], *_view_to_vehicle(views[c.removeprefix("cam_")]["view"])) for c in cams]
    streams += [_state_stream(bus, t0, t1), _gnss_stream(bus, t0, t1)]
    n = write_ordered(writer, streams)
    writer.finish()
    return {**meta, "messages": n}
