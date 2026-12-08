"""MCAP read/write helpers for the canonical topic convention used by the platform.

Converters map each source dataset onto these topics; everything downstream (index,
tools, agent) only relies on the convention, not on the dataset:

  /camera/<name>/image/compressed   foxglove.CompressedImage (jpeg)
  /lidar/points                     foxglove.PointCloud (x, y, z, intensity float32, vehicle frame)
  /vehicle/state                    JSON  {speed_mps, accel_long_mps2, accel_lat_mps2, yaw_rate_dps,
                                           steering_deg, brake_bar, accel_pedal_pct}  (null if absent)
  /gnss/fix                         foxglove.LocationFix
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterator
from typing import IO, Any

import numpy as np
from foxglove_schemas_protobuf.CompressedImage_pb2 import CompressedImage
from foxglove_schemas_protobuf.LocationFix_pb2 import LocationFix
from foxglove_schemas_protobuf.PackedElementField_pb2 import PackedElementField
from foxglove_schemas_protobuf.PointCloud_pb2 import PointCloud
from mcap.decoder import DecoderFactory as BaseDecoderFactory
from mcap.reader import make_reader
from mcap.writer import CompressionType, Writer
from mcap_protobuf.decoder import DecoderFactory as ProtobufDecoderFactory
from mcap_protobuf.schema import register_schema

CAMERA_TOPIC = "/camera/{}/image/compressed"
LIDAR_TOPIC = "/lidar/points"
STATE_TOPIC = "/vehicle/state"
GNSS_TOPIC = "/gnss/fix"
STATE_FIELDS = (
    "speed_mps", "accel_long_mps2", "accel_lat_mps2", "yaw_rate_dps", "steering_deg", "brake_bar", "accel_pedal_pct",
)
_STATE_SCHEMA = {
    "type": "object",
    "properties": {k: {"type": ["number", "null"]} for k in STATE_FIELDS},
}


def camera_of(topic: str) -> str | None:
    parts = topic.split("/")
    if len(parts) == 5 and parts[1] == "camera" and parts[3:] == ["image", "compressed"]:
        return parts[2]
    return None


def _ts(msg, t_ns: int) -> None:
    msg.timestamp.seconds, msg.timestamp.nanos = divmod(t_ns, 1_000_000_000)


class BagWriter:
    def __init__(self, out: IO[bytes], metadata: dict[str, str] | None = None):
        self._w = Writer(out, chunk_size=4 * 1024 * 1024, compression=CompressionType.ZSTD)
        self._w.start(profile="", library="aap-bag-writer")
        self._channels: dict[str, int] = {}
        self._schemas: dict[str, int] = {}
        if metadata:
            self._w.add_metadata("aap", metadata)

    def _proto_channel(self, topic: str, cls) -> int:
        if topic not in self._channels:
            name = cls.DESCRIPTOR.full_name
            if name not in self._schemas:
                self._schemas[name] = register_schema(self._w, cls)
            self._channels[topic] = self._w.register_channel(topic, "protobuf", self._schemas[name])
        return self._channels[topic]

    def _json_channel(self, topic: str, schema: dict) -> int:
        if topic not in self._channels:
            sid = self._w.register_schema(topic.strip("/").replace("/", "."), "jsonschema", json.dumps(schema).encode())
            self._channels[topic] = self._w.register_channel(topic, "json", sid)
        return self._channels[topic]

    def _add(self, channel: int, t_ns: int, data: bytes) -> None:
        self._w.add_message(channel_id=channel, log_time=t_ns, publish_time=t_ns, data=data)

    def image(self, camera: str, t_ns: int, jpeg: bytes) -> None:
        msg = CompressedImage(frame_id=camera, data=jpeg, format="jpeg")
        _ts(msg, t_ns)
        self._add(self._proto_channel(CAMERA_TOPIC.format(camera), CompressedImage), t_ns, msg.SerializeToString())

    def pointcloud(self, t_ns: int, xyz: np.ndarray, intensity: np.ndarray, frame_id: str = "vehicle") -> None:
        pts = np.empty(len(xyz), dtype=[("x", "<f4"), ("y", "<f4"), ("z", "<f4"), ("i", "<f4")])
        pts["x"], pts["y"], pts["z"], pts["i"] = xyz[:, 0], xyz[:, 1], xyz[:, 2], intensity
        fields = [PackedElementField(name=n, offset=4 * k, type=PackedElementField.FLOAT32)
                  for k, n in enumerate(("x", "y", "z", "intensity"))]
        msg = PointCloud(frame_id=frame_id, point_stride=16, fields=fields, data=pts.tobytes())
        msg.pose.orientation.w = 1.0
        _ts(msg, t_ns)
        self._add(self._proto_channel(LIDAR_TOPIC, PointCloud), t_ns, msg.SerializeToString())

    def state(self, t_ns: int, values: dict[str, float | None]) -> None:
        payload = {k: (None if values.get(k) is None or not math.isfinite(values[k]) else round(float(values[k]), 5))
                   for k in STATE_FIELDS}
        self._add(self._json_channel(STATE_TOPIC, _STATE_SCHEMA), t_ns, json.dumps(payload).encode())

    def gnss(self, t_ns: int, lat: float, lon: float, alt: float = 0.0) -> None:
        msg = LocationFix(frame_id="gnss", latitude=lat, longitude=lon, altitude=alt)
        _ts(msg, t_ns)
        self._add(self._proto_channel(GNSS_TOPIC, LocationFix), t_ns, msg.SerializeToString())

    def finish(self) -> None:
        self._w.finish()


class _JsonDecoderFactory(BaseDecoderFactory):
    def decoder_for(self, message_encoding: str, schema):
        if message_encoding == "json":
            return lambda data: json.loads(data)
        return None


def reader(stream: IO[bytes]):
    return make_reader(stream, decoder_factories=[ProtobufDecoderFactory(), _JsonDecoderFactory()])


def iter_messages(stream: IO[bytes], topics: list[str], start_ns: int | None = None,
                  end_ns: int | None = None) -> Iterator[tuple[str, int, Any]]:
    """Yield (topic, log_time_ns, decoded) in log-time order; end_ns is exclusive."""
    for _schema, channel, message, decoded in reader(stream).iter_decoded_messages(
        topics=topics, starting_at=start_ns, ending_before=end_ns, log_time_order=True
    ):
        yield channel.topic, message.log_time, decoded


def summary(stream: IO[bytes]) -> dict:
    """Topics, schemas, message counts and the time span from the MCAP summary section."""
    r = reader(stream)
    s = r.get_summary()
    if s is None or s.statistics is None:
        raise ValueError("MCAP file has no summary/statistics section; re-write it with an indexed writer")
    topics = {}
    for cid, ch in s.channels.items():
        topics[ch.topic] = {
            "schema": s.schemas[ch.schema_id].name if ch.schema_id in s.schemas else "",
            "encoding": ch.message_encoding,
            "count": s.statistics.channel_message_counts.get(cid, 0),
        }
    meta = {}
    for m in r.iter_metadata():
        if m.name == "aap":
            meta = dict(m.metadata)
    return {
        "start_ns": s.statistics.message_start_time,
        "end_ns": s.statistics.message_end_time,
        "topics": topics,
        "metadata": meta,
    }


def pointcloud_xyzi(msg: PointCloud) -> np.ndarray:
    """Decode a PointCloud written by BagWriter into an (N, 4) float32 array."""
    stride = msg.point_stride
    if stride < 16 or stride % 4 or len(msg.data) % stride:
        raise ValueError(f"unsupported PointCloud layout: point_stride={stride}, {len(msg.data)} bytes of data")
    return np.frombuffer(msg.data, dtype="<f4").reshape(-1, stride // 4)[:, :4]
