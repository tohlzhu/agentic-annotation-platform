"""Deterministic test votes from the scene generator. These are not human gold labels."""

import json

from aap.tools.bagtools import manifest

for clip in "ABCDE":
    m = manifest("demo-" + clip)
    if m["source"].get("dataset") != "synthetic":
        raise ValueError("Only the generated fixtures are supported")
    events = [{"type": "hard_brake", "start_s": 8, "end_s": 10}] if clip == "B" else []
    truth = {
        "labels": ["weather=clear", "lighting=day", "road_type=urban"],
        "events": events,
        "eligible": clip != "D",
    }
    print(
        json.dumps(
            {
                "checksum": m["checksum"],
                "clip_id": clip,
                "start_ns": m["start_ns"],
                "end_ns": m["end_ns"],
                "split": "blind",
                "strata": {
                    "scene": "braking" if events else "other",
                    "region": "synthetic",
                    "lighting": "day",
                    "sensors": "gap" if clip == "D" else "complete",
                },
                "votes": [{"reviewer": f"test-fixture-{i}", "truth": truth} for i in range(2)],
            }
        )
    )
