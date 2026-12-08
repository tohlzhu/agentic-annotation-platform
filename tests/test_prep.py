import os
import zipfile

import aiohttp
import pytest

from aap import storage
from aap.bag.index import derived_uri, index_uri
from aap.prep import a2d2, comma2k19, job


@pytest.fixture(autouse=True)
def data_root(tmp_path, monkeypatch):
    monkeypatch.setenv("AAP_DATA_ROOT", str(tmp_path / "data"))


def test_failed_forced_reconversion_does_not_leave_the_bag_prepared(tmp_path):
    item = {"dataset": "a2d2", "source": str(tmp_path / "raw" / "20180101_000000")}   # no such drive
    bag_id = job.bag_id_of(item)
    for target in (index_uri(bag_id, "manifest.json"), index_uri(bag_id, "keyframes.parquet"),
                   derived_uri(bag_id, "frames", "front", "00000000_800.jpg")):
        storage.write_bytes(target, b"{}")
    assert job.prepare(item)["status"] == "skipped"
    assert job.prepare(item, force=True)["status"] == "failed"
    assert not storage.exists(storage.uri("index", bag_id)) and not storage.exists(derived_uri(bag_id))
    assert job.prepare(item)["status"] == "failed"   # retried, not skipped


def test_all_failed_run_keeps_the_previous_manifest(tmp_path, monkeypatch):
    (tmp_path / "raw" / "20180101_000000" / "camera").mkdir(parents=True)
    monkeypatch.setattr(job, "run_local", lambda items, force, _workers: [job.prepare(i, force) for i in items])
    target = storage.uri("manifests", "e1.txt")
    storage.write_bytes(target, b"a2d2-old\n")
    assert job.main(["--name", "e1", "--a2d2-root", str(tmp_path / "raw")]) == 1
    assert storage.read_bytes(target) == b"a2d2-old\n"


def test_a2d2_gnss_channels_are_aligned_by_time():
    bus = {"latitude_degree": {"values": [[2, 48.2], [0, 48.0], [1, 48.1]]},
           "longitude_degree": {"values": [[0, 11.0], [1, 11.1], [2, 11.2], [3, 11.3]]},
           "latitude_direction": {"values": [[0, 0.0]]},
           "longitude_direction": {"values": [[0, 1.0], [3, 1.0]]}}   # 1 = west
    fixes = [(t, p.keywords["a"], p.keywords["b"]) for t, p in a2d2._gnss_stream(bus, 0, 10**9)]
    assert fixes == [(0, 48.0, -11.0), (1000, 48.1, -11.1), (2000, 48.2, -11.2)]


def test_comma2k19_zip_handles_are_closed(tmp_path, monkeypatch):
    seg = "Chunk_1/dongle|2018-01-01--00-00-00/3"
    with zipfile.ZipFile(tmp_path / "Chunk_1.zip", "w") as zf:
        for rel in ("video.hevc", "global_pose/frame_times", "processed_log/CAN/speed/t", "preview.png"):
            zf.writestr(f"{seg}/{rel}", b"x")
    monkeypatch.setattr(comma2k19, "CHUNK_URL", str(tmp_path / "Chunk_{}.zip"))
    opened = []

    class Spy(zipfile.ZipFile):
        def __init__(self, file, *a, **k):
            super().__init__(file, *a, **k)
            opened.append((self, file))

    monkeypatch.setattr(zipfile, "ZipFile", Spy)
    assert comma2k19.list_segments(1) == [seg]
    root = comma2k19.fetch_segment(seg, str(tmp_path / "out"))
    assert sorted(os.path.relpath(os.path.join(d, f), root) for d, _, fs in os.walk(root) for f in fs) == [
        "global_pose/frame_times", "processed_log/CAN/speed/t", "video.hevc"]
    assert len(opened) == 2 and all(zf.fp is None and src.closed for zf, src in opened)


def test_comma2k19_backs_off_on_rate_limits(monkeypatch):
    def http_error(status, **headers):
        return aiohttp.ClientResponseError(None, (), status=status, headers=headers)

    def probe_failed(cause):   # fsspec hides a failed size probe behind FileNotFoundError
        e = FileNotFoundError("https://hub/Chunk_1.zip")
        e.__cause__ = cause
        return e

    sleeps, calls = [], []
    monkeypatch.setattr(comma2k19.time, "sleep", sleeps.append)

    def flaky(errors):
        def fn():
            calls.append(1)
            if errors:
                raise errors.pop(0)
            return "ok"
        return fn

    assert comma2k19._with_retry(flaky([http_error(429, **{"Retry-After": "30"}), probe_failed(http_error(503))])) == "ok"
    assert sleeps[0] == 30 and 0 < sleeps[1] < 30
    for permanent in (FileNotFoundError("https://hub/Chunk_9.zip"), probe_failed(http_error(403))):
        with pytest.raises(type(permanent)):
            comma2k19._with_retry(flaky([permanent]))
    assert len(sleeps) == 2
    calls.clear()
    with pytest.raises(aiohttp.ClientResponseError):
        comma2k19._with_retry(flaky([http_error(429) for _ in range(comma2k19.RETRIES + 1)]))
    assert len(calls) == comma2k19.RETRIES + 1
