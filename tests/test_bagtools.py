import io
import json
import math

import numpy as np
import pyarrow.parquet as pq
import pytest
from conftest import make_bag
from foxglove_schemas_protobuf.PointCloud_pb2 import PointCloud
from PIL import Image

from aap import storage
from aap.bag.index import bag_uri, build_index, derived_uri, index_uri
from aap.bag.mcapio import STATE_FIELDS, STATE_TOPIC, BagWriter, iter_messages, pointcloud_xyzi
from aap.prep.common import to_jpeg
from aap.tools import bagtools

BAG = "bagtools-bag"


@pytest.fixture(scope="module", autouse=True)
def data_root(tmp_path_factory):
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("AAP_DATA_ROOT", str(tmp_path_factory.mktemp("data")))
        bagtools._manifest_cached.cache_clear()
        make_bag(BAG)
        yield
    bagtools._manifest_cached.cache_clear()


def _tiny_bag(bag_id: str, state=(), gnss=(), images=()) -> str:
    """state: (t_s, {field: value}); gnss: (t_s, lat, lon); images: t_s of 320x180 front frames."""
    with storage.open_uri(bag_uri(bag_id), "wb") as f:
        w = BagWriter(f)
        for t in images:
            w.image("front", int(t * 1e9), to_jpeg(Image.new("RGB", (320, 180))))
        for t, values in state:
            w.state(int(t * 1e9), values)
        for t, lat, lon in gnss:
            w.gnss(int(t * 1e9), lat, lon)
        w.finish()
    build_index(bag_id)
    return bag_id


def _forbid(monkeypatch, *names):
    def fail(*_a, **_k):
        raise AssertionError("cache hit must not touch the bag")
    for name in names:
        monkeypatch.setattr(bagtools, name, fail)


def test_index_lists_frame_and_lidar_stamps_without_rendering():
    m = bagtools.manifest(BAG)
    assert m["index_version"] == "2" and m["frames"] == 201 and m["camera_window_s"] == [0.0, 20.0]
    with storage.open_uri(index_uri(BAG, "frames.parquet")) as f:
        frames = pq.read_table(f).to_pydict()
    assert set(frames["camera"]) == {"front"} and len(frames["t_ns"]) == 201
    assert set(frames["width"]) == {320} and set(frames["height"]) == {180}
    with storage.open_uri(index_uri(BAG, "lidar.parquet")) as f:
        assert len(pq.read_table(f)) == 21
    assert not storage.exists(index_uri(BAG, "keyframes.parquet")) and not storage.exists(derived_uri(BAG))


def test_get_frames_sizes_come_from_the_index(monkeypatch):
    first = bagtools.get_frames(BAG, "front", 2.0, 6.0, max_frames=3, max_side=256)
    assert [f["t_s"] for f in first["frames"]] == [2.0, 4.0, 6.0]
    for f in first["frames"]:
        with Image.open(f["uri"]) as im:
            assert (f["width"], f["height"]) == (256, 144) == im.size
    _forbid(monkeypatch, "reader")
    monkeypatch.setattr(storage, "read_bytes", lambda _t: pytest.fail("cached JPEG must not be read"))
    assert bagtools.get_frames(BAG, "front", 2.0, 6.0, max_frames=3, max_side=256) == first
    assert bagtools.thumbnail_size(320, 180, 800) == (320, 180)


def test_index_v1_falls_back_to_scanning_the_bag():
    bag = make_bag("bagtools-v1")
    target = index_uri(bag, "manifest.json")
    m = json.loads(storage.read_bytes(target))
    storage.write_bytes(target, json.dumps({**m, "index_version": "1"}).encode())
    for name in ("frames.parquet", "lidar.parquet"):
        fs, path = storage.fs_and_path(index_uri(bag, name))
        fs.rm(path)
    bagtools._manifest_cached.cache_clear()
    frames = bagtools.get_frames(bag, "front", 2.0, 6.0, max_frames=3, max_side=256)["frames"]
    assert [(f["t_s"], f["width"], f["height"]) for f in frames] == [(2.0, 256, 144), (4.0, 256, 144),
                                                                     (6.0, 256, 144)]
    assert bagtools.get_lidar_bev(bag, 4.6)["t_s"] == 5.0


def test_bev_cache_hit_skips_decoding_and_keeps_fractional_ranges(monkeypatch):
    bev = bagtools.get_lidar_bev(BAG, 4.6, range_m=40)
    assert bev["t_s"] == 5.0 and bev["points"] == 500 and 0 < bev["points_in_range"] < 500
    other = bagtools.get_lidar_bev(BAG, 4.6, range_m=40.5)
    assert other["uri"] != bev["uri"] and other["uri"].endswith("_40.5m.jpg")
    _forbid(monkeypatch, "iter_messages", "pointcloud_xyzi")
    assert bagtools.get_lidar_bev(BAG, 4.6, range_m=40) == bev


def test_signals_are_not_extrapolated_and_nan_is_skipped():
    def state(t, **kw):
        return t, {**dict.fromkeys(STATE_FIELDS), "speed_mps": 5.0 + t, **kw}
    bag = _tiny_bag("bagtools-gap", images=(0.0, 3.0), gnss=[(1.0, 48.0, 11.0), (2.0, 48.0001, 11.0)],
                    # yaw has two samples, both between grid points: available but never on the grid
                    state=[state(1.0), state(1.01, yaw_rate_dps=1.0), state(1.02, yaw_rate_dps=2.0),
                           *(state(round(1.1 + 0.1 * k, 1)) for k in range(10))])
    sig = bagtools.load_signals(bag)
    speed = dict(zip(sig["t_s"], sig["speed_mps"]))
    assert math.isnan(speed[0.5]) and math.isnan(speed[2.5]) and speed[1.5] == pytest.approx(6.5)
    assert np.isnan(sig["x_m"][sig["t_s"] > 2.0]).all()
    assert np.isnan(sig["yaw_rate_dps"]).all() and "yaw_rate_dps" in bagtools.manifest(bag)["signals"]
    overview = bagtools.get_bag_overview(bag)
    assert "max_yaw_rate" not in overview["candidates"] and overview["stats"]["distance_m"] > 0
    stats = bagtools.get_vehicle_signals(bag, ["speed_mps", "yaw_rate_dps"])["stats"]
    assert stats["speed_mps"] == {"min": 6.0, "t_min": 1.0, "max": 7.0, "t_max": 2.0, "mean": 6.5}
    assert set(stats["yaw_rate_dps"].values()) == {None}
    assert bagtools.get_ego_trajectory(bag)["distance_m"] > 0


def test_overview_of_a_single_sample_bag():
    stopped = {**dict.fromkeys(STATE_FIELDS), "speed_mps": 0.0}
    bag = _tiny_bag("bagtools-short", state=[(0.0, stopped), (0.0, stopped)])
    assert bagtools.get_bag_overview(bag)["candidates"]["stopped_intervals"] == [[0.0, 0.0]]


def test_heading_change_accumulates_turns():
    """30 m north, a full left-hand loop of radius 10 m, 30 m north: +360, not the net 0."""
    pts = [(0.0, y) for y in np.arange(0.0, 30.0, 1.0)]
    pts += [(-10 + 10 * math.cos(a), 30 + 10 * math.sin(a)) for a in np.arange(0.0, 2 * math.pi, 0.1)]
    pts += [(0.0, 30 + y) for y in np.arange(0.0, 30.0, 1.0)]
    r = 6_378_137.0
    gnss = [(0.1 * i, 48.0 + math.degrees(y / r), 11.0 + math.degrees(x / (r * math.cos(math.radians(48.0)))))
            for i, (x, y) in enumerate(pts)]
    traj = bagtools.get_ego_trajectory(_tiny_bag("bagtools-loop", gnss=gnss))
    assert traj["heading_change_deg"] == pytest.approx(360, abs=15)


def test_state_writes_non_finite_values_as_null():
    buf = io.BytesIO()
    w = BagWriter(buf)
    w.state(0, {"speed_mps": math.inf, "accel_long_mps2": math.nan, "yaw_rate_dps": 1.5})
    w.finish()
    buf.seek(0)
    [(_topic, _t, msg)] = list(iter_messages(buf, [STATE_TOPIC]))
    assert (msg["speed_mps"], msg["accel_long_mps2"], msg["yaw_rate_dps"]) == (None, None, 1.5)


def test_pointcloud_layout_is_validated():
    assert pointcloud_xyzi(PointCloud(point_stride=16, data=b"")).shape == (0, 4)
    assert pointcloud_xyzi(PointCloud(point_stride=20, data=bytes(40))).shape == (2, 4)
    for stride, n in ((0, 0), (12, 24), (18, 36), (16, 20)):
        with pytest.raises(ValueError, match="unsupported PointCloud layout"):
            pointcloud_xyzi(PointCloud(point_stride=stride, data=bytes(n)))


def test_bag_ids_cannot_leave_their_directory():
    for bad in ("../x", "a/b", "", ".."):
        with pytest.raises(ValueError, match="invalid bag id"):
            index_uri(bad, "manifest.json")
