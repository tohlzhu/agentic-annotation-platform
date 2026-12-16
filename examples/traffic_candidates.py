"""Create paired, synthetic counterfactuals for traffic-analysis in a dedicated demo lake."""

import argparse
import json
from pathlib import Path

from aap.tools.bagtools import manifest


def candidates():
    meta = manifest("demo-A")
    if meta["source"].get("dataset") != "synthetic":
        raise ValueError("Use only the generated demo data")
    for i, kind in enumerate(["inward", "parallel", "lost"]):
        start, end = (i * 7) * 10**9, (i * 7 + 5) * 10**9
        samples = [
            {
                "timestamp_ns": start + j * 10**9,
                "forward_m": 15 - j * 0.3,
                "lateral_m": 3.5 - (j * 0.5 if i == 0 else 0),
            }
            for j in range(6)
        ]
        outputs = [
            {
                "version": v,
                "timestamp_ns": end,
                "perception": "adjacent car" if i != 2 else None,
                "prediction": "parallel" if v == "v1" else "approaching" if not i else "parallel",
                "planning": "hold speed" if v == "v1" or i else "increase headway",
            }
            for v in ("v1", "v2")
        ]
        yield {
            "dataset": "synthetic-actors",
            "snapshot": "v1",
            "bag_id": "demo-A",
            "clip_id": "pair-" + kind,
            "checksum": meta["checksum"],
            "start_ns": start,
            "end_ns": end,
            "clock": "sensor",
            "calibration": "synthetic-ego-frame",
            "required_sensors": ["front", "speed_mps"],
            "context": {
                "tracks": [{"actor_id": "adjacent", "continuous": i != 2, "samples": samples}],
                "outputs": outputs,
                "trigger": "adjacent lane monitoring",
                "prediction_end_ns": end + 2 * 10**9,
            },
        }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path)
    with p.parse_args().output.open("x") as f:
        for item in candidates():
            print(json.dumps(item), file=f)
