"""Freeze upstream MCAP selections. Times in candidate files use absolute sensor nanoseconds."""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from mcap.writer import Writer

from aap import results, storage
from aap.bag.index import bag_uri, build_index, index_uri
from aap.bag.mcapio import reader


def clip(source: str, start: int, end: int, metadata: dict) -> str:
    """Copy only encoded messages inside the observation window. Never expose future frames to tools."""
    target = "clip-" + results.digest([source, metadata["checksum"], start, end])
    if storage.exists(index_uri(target, "manifest.json")):
        return target
    with TemporaryDirectory() as tmp:
        local = Path(tmp) / "clip.mcap"
        with storage.open_uri(bag_uri(source)) as f, local.open("wb") as out:
            writer = Writer(out)
            writer.start()
            writer.add_metadata("aap", metadata["source"])
            channels = {}
            for schema, channel, msg in reader(f).iter_messages(starting_at=start, ending_before=end + 1):
                if channel.id not in channels:
                    sid = writer.register_schema(schema.name, schema.encoding, schema.data) if schema else 0
                    channels[channel.id] = writer.register_channel(
                        channel.topic, channel.message_encoding, sid, channel.metadata
                    )
                writer.add_message(
                    channels[channel.id], msg.log_time, msg.data, msg.publish_time, msg.sequence
                )
            writer.finish()
        if not channels:
            raise ValueError("No messages in observation window")
        with local.open("rb") as src, storage.open_uri(bag_uri(target), "wb") as dst:
            import shutil

            shutil.copyfileobj(src, dst)
        build_index(target, local_path=str(local))
    return target


def resolve(line: str, config: dict, *, materialize: bool = True) -> dict:
    """Plain names keep historical replica syntax. JSONL always treats bag_id literally."""
    structured = line.startswith("{")
    item = json.loads(line) if structured else {"bag_id": line}
    logical = storage.check_id(item["bag_id"], "bag id")

    def meta(name):
        return results.read_json(index_uri(name, "manifest.json"))

    m = meta(logical)
    if not structured and not m and "~" in logical:
        logical = logical.split("~", 1)[0]
        m = meta(logical)
    if not m:
        if config.get("strict") or structured:
            raise ValueError(f"Missing index for {logical}")
        # Legacy workflows record missing input as an explicit failed member.
        return {"task_id": line, "bag_id": logical, "source": {}, "source_key": None}
    physical = m.get("physical_id", logical)
    start, end = item.get("start_ns", m["start_ns"]), item.get("end_ns", m["end_ns"])
    if (
        not isinstance(start, int)
        or not isinstance(end, int)
        or not m["start_ns"] <= start < end <= m["end_ns"]
    ):
        raise ValueError(f"Observation window outside {logical}")
    checksum = m.get("checksum")
    if not checksum or item.get("checksum", checksum) != checksum:
        raise ValueError(f"Re-index {logical} or correct source checksum")
    if not m["cameras"]:
        raise ValueError(f"Missing camera in {logical}")
    if not set(item.get("required_sensors", [])) <= set(
        m["cameras"] + m["signals"] + (["lidar"] if m["has_lidar"] else [])
    ):
        raise ValueError(f"Required sensor missing in {logical}")
    available = m["cameras"]
    if (start, end) != (m["start_ns"], m["end_ns"]):
        from aap.tools import bagtools

        present = [
            camera for camera in available if bagtools.frame_stamps(physical, m, camera, start, end)[0]
        ]
        if not present or (set(item.get("required_sensors", [])) & set(available)) - set(present):
            raise ValueError(f"Missing camera frames inside the selected window of {logical}")
        if not materialize:
            m = {**m, "cameras": present}
    if (start, end) != (m["start_ns"], m["end_ns"]) and materialize:
        physical = clip(physical, start, end, m)
        m = meta(physical)
        sensors = m["cameras"] + m["signals"] + (["lidar"] if m["has_lidar"] else [])
        if not m["cameras"] or not set(item.get("required_sensors", [])) <= set(sensors):
            raise ValueError(f"Missing required sensor in the selected window of {logical}")
    fields = (
        "dataset",
        "snapshot",
        "clock",
        "calibration",
        "reason",
        "airflow_run",
        "preprocessing",
        "required_sensors",
        "replica",
        "license",
        "region",
        "project",
        "redacted",
        "context",
    )
    source = {k: item[k] for k in fields if k in item}
    if "context" in item:
        from aap.traffic import observation

        source["context"] = observation(item["context"], start, end)
    source.update(
        bag_id=logical,
        clip_id=storage.check_id(item.get("clip_id", logical)),
        start_ns=start,
        end_ns=end,
        checksum=checksum,
        origin_ns=m["start_ns"],
        cameras=m["cameras"],
        indexed_checksum=m["checksum"],
    )
    identity = {
        k: v for k, v in source.items() if k not in ("reason", "airflow_run", "indexed_checksum", "origin_ns")
    }
    identity["cameras"] = available
    key = results.digest(
        [
            identity,
            config["model_version"],
            config["tools_version"],
            config["project"],
            config.get("recipe_digest"),
            config.get("judge_version"),
            config.get("budget"),
        ]
    )
    task = line
    if structured or config.get("versioned") or physical != logical:
        task = "task-" + results.digest([key, line if not structured else item.get("replica")])
    return {"task_id": task, "bag_id": physical, "source": source, "source_key": key}
