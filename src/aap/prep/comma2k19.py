"""comma2k19 one-minute segment -> canonical MCAP bag.

Segments are read straight out of the published chunk zips with HTTP range requests,
so a worker only downloads the files it needs (~40 MB per segment). License: MIT.
"""

from __future__ import annotations

import os
import random
import time
import zipfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import partial

import av
import fsspec
import numpy as np

from aap.bag.mcapio import BagWriter
from aap.prep.common import to_jpeg, write_ordered

CHUNK_URL = "https://huggingface.co/datasets/commaai/comma2k19/resolve/main/raw_data/Chunk_{}.zip"
NEEDED = (
    "video.hevc",
    "global_pose/frame_times",
    "processed_log/CAN/speed/",
    "processed_log/CAN/steering_angle/",
    "processed_log/IMU/gyro/",
    "processed_log/GNSS/live_gnss_ublox/",
)


def bag_id_for(segment: str) -> str:
    """'Chunk_1/<dongle>|<route>/<n>' -> 'comma2k19-<dongle>-<route>-<n>'."""
    _, route, seg = segment.split("/")
    return "comma2k19-" + route.replace("|", "-") + f"-{int(seg):02d}"


RETRIES = 5
BACKOFF_S = 5.0


def _retry_after(exc: BaseException) -> float | None:
    """Seconds the server asked to wait for a 429 / 5xx (0 if unspecified); None for other errors."""
    # fsspec reports a failed size probe as FileNotFoundError; the aiohttp response error is its cause.
    while exc is not None and not isinstance(getattr(exc, "status", None), int):
        exc = exc.__cause__
    if exc is None or not (exc.status == 429 or exc.status >= 500):
        return None
    try:
        return float((exc.headers or {}).get("Retry-After", 0))
    except ValueError:
        return 0.0


def _with_retry(fn: Callable[[], object]):
    """The hub rate-limits many concurrent range readers; back off instead of failing the segment."""
    for attempt in range(RETRIES + 1):
        try:
            return fn()
        except Exception as e:
            wait = _retry_after(e)
            if wait is None or attempt == RETRIES:
                raise
            time.sleep(max(wait, BACKOFF_S * 2**attempt * random.uniform(0.5, 1.5)))


@contextmanager
def _open_zip(chunk: int) -> Iterator[zipfile.ZipFile]:
    # ZipFile does not close a file object it was given, so both are closed here.
    with fsspec.open(CHUNK_URL.format(chunk), block_size=4 * 2**20) as f, zipfile.ZipFile(f) as zf:
        yield zf


def list_segments(chunk: int) -> list[str]:
    def names() -> list[str]:
        with _open_zip(chunk) as zf:
            return zf.namelist()
    return sorted({"/".join(p[:3]) for n in _with_retry(names) if len(p := n.split("/")) > 3 and p[2].isdigit()})


def fetch_segment(segment: str, dest: str, zf: zipfile.ZipFile | None = None) -> str:
    """Extract the files the converter needs into dest/<segment>; returns that directory."""
    if zf is None:
        def fetch() -> str:
            with _open_zip(int(segment.split("/")[0].removeprefix("Chunk_"))) as opened:
                return fetch_segment(segment, dest, opened)
        return _with_retry(fetch)
    root = os.path.join(dest, bag_id_for(segment))
    for name in zf.namelist():
        rel = name[len(segment) + 1:]
        if not name.startswith(segment + "/") or name.endswith("/") or not rel.startswith(NEEDED):
            continue
        out = os.path.join(root, rel)
        os.makedirs(os.path.dirname(out), exist_ok=True)
        with zf.open(name) as src, open(out, "wb") as dst:
            while block := src.read(4 * 2**20):
                dst.write(block)
    return root


def _arr(seg_dir: str, rel: str) -> np.ndarray:
    return np.load(os.path.join(seg_dir, rel), allow_pickle=False)


def _camera_stream(seg_dir: str, to_unix_ns, camera_hz: float, quality: int):
    frame_t = _arr(seg_dir, "global_pose/frame_times")
    step = max(round(20 / camera_hz), 1)
    with av.open(os.path.join(seg_dir, "video.hevc"), format="hevc") as container:
        stream = container.streams.video[0]
        stream.thread_type = "AUTO"
        for k, frame in enumerate(container.decode(stream)):
            if k >= len(frame_t):
                break
            if k % step:
                continue
            t = to_unix_ns(frame_t[k])
            jpeg = to_jpeg(frame.to_image(), quality)
            yield t, partial(lambda w, t, jpeg: w.image("front", t, jpeg), t=t, jpeg=jpeg)


def _state_stream(seg_dir: str, to_unix_ns):
    t = _arr(seg_dir, "processed_log/CAN/speed/t")
    speed = _arr(seg_dir, "processed_log/CAN/speed/value").reshape(-1)
    steer = np.interp(t, _arr(seg_dir, "processed_log/CAN/steering_angle/t"),
                      _arr(seg_dir, "processed_log/CAN/steering_angle/value"))
    gyro = _arr(seg_dir, "processed_log/IMU/gyro/value")
    # The IMU is in the device frame (z down); flip so that positive yaw rate is a left turn.
    yaw = -np.degrees(np.interp(t, _arr(seg_dir, "processed_log/IMU/gyro/t"), gyro[:, 2]))
    # No longitudinal accel on the CAN bus here: differentiate speed after a 0.25 s moving average.
    dt = float(np.median(np.diff(t)))
    win = max(int(0.25 / dt), 1)
    smooth = np.convolve(speed, np.ones(win) / win, mode="same")
    accel = np.gradient(smooth, t)
    accel[: win // 2 + 1] = accel[win // 2 + 1]
    accel[-(win // 2 + 1):] = accel[-(win // 2 + 2)]
    for k in range(len(t)):
        values = {
            "speed_mps": speed[k],
            "accel_long_mps2": accel[k],
            "accel_lat_mps2": speed[k] * np.radians(yaw[k]),
            "yaw_rate_dps": yaw[k],
            "steering_deg": steer[k],
        }
        tn = to_unix_ns(t[k])
        yield tn, partial(lambda w, t, values: w.state(t, values), t=tn, values=values)


def _gnss_stream(seg_dir: str, to_unix_ns):
    t = _arr(seg_dir, "processed_log/GNSS/live_gnss_ublox/t")
    v = _arr(seg_dir, "processed_log/GNSS/live_gnss_ublox/value")
    for k in range(len(t)):
        tn = to_unix_ns(t[k])
        yield tn, partial(lambda w, t, a, b, c: w.gnss(t, a, b, c), t=tn, a=v[k, 0], b=v[k, 1], c=v[k, 2])


def convert_segment(seg_dir: str, out, segment: str, camera_hz: float = 10.0, jpeg_quality: int = 85) -> dict:
    gnss_t = _arr(seg_dir, "processed_log/GNSS/live_gnss_ublox/t")
    gnss_v = _arr(seg_dir, "processed_log/GNSS/live_gnss_ublox/value")
    # Logs use boot time; GNSS fixes carry unix ms in column 3, which gives the offset.
    offset_s = float(np.median(gnss_v[:, 3] / 1000.0 - gnss_t))

    def to_unix_ns(t_boot: float) -> int:
        return round((t_boot + offset_s) * 1e9)

    meta = {
        "dataset": "comma2k19",
        "segment": segment,
        "license": "MIT",
        "attribution": "comma2k19, comma.ai (https://github.com/commaai/comma2k19)",
    }
    writer = BagWriter(out, metadata=meta)
    n = write_ordered(writer, [
        _camera_stream(seg_dir, to_unix_ns, camera_hz, jpeg_quality),
        _state_stream(seg_dir, to_unix_ns),
        _gnss_stream(seg_dir, to_unix_ns),
    ])
    writer.finish()
    return {**meta, "messages": n}
