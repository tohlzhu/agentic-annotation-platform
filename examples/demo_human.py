"""Walk through the human-in-the-loop demo over HTTP: instruct the agent on C, take over D, review the rest, publish.

Works with `aap demo` (the real model behind LiteLLM, about $0.02) and `aap demo --offline`. The workbench shows
the same batch, so it can be followed in the browser.
"""

import argparse
import time
import uuid

import httpx2

INSTRUCTION = ("轨迹工具的 y 轴向左为正：y 从 0 变到 -4 m 表示自车向右移动。"
               "请取 7–11 s 的侧视画面核对，再确定变道方向。")


def walk(api, label):
    def post(url, **args):
        response = api.post(url, json=args)
        if response.status_code >= 400:
            raise ValueError((url, response.status_code, response.text[:300]))
        return response.json()

    def rows():
        batch = api.get("/batches/" + label).raise_for_status().json()
        return batch, {r["clip"]: r for r in batch["rows"]}

    def until(condition, timeout_s=180):
        for _ in range(timeout_s):
            batch, clips = rows()
            if condition(batch, clips):
                return batch, clips
            time.sleep(1)
        raise TimeoutError((batch["state"], batch["counts"]))

    def step_in(clip, action, **body):
        return post(f"/batches/{label}/reviews/{clip['task']}/{action}", operation_id=uuid.uuid4().hex, **body)

    def view(clip):
        return api.get(f"/batches/{label}/tasks/{clip['task']}").raise_for_status().json()

    config = api.get("/config").json()
    post("/batches", batch_id=label, dataset="driving.jsonl", recipe=next(iter(config["recipes"])), budget=1,
         concurrency=5, wait_s=900, hold=["C", "D"])
    _, clips = until(lambda _b, c: c["C"]["state"] == c["D"]["state"] == "held")
    print("C and D wait at their checkpoint; no model call yet:", clips["C"]["calls"], clips["D"]["calls"], flush=True)

    step_in(clips["C"], "hint", note=INSTRUCTION)
    # D has no vehicle signals between 7 and 11 s: a person looks at that moment and writes the annotation.
    seen = api.get(f"/batches/{label}/tasks/{clips['D']['task']}/look", params={"camera": "side", "t_s": 9}).json()
    frame = {"source": "frame", "camera": seen["camera"], "t_s": seen["t_s"]}
    annotation = {
        "scene": {"weather": "clear", "lighting": "day", "road_type": "urban", "confidence": 1, "evidence": [frame]},
        "events": [], "corner_case": {"is_corner_case": False, "reason": ""},
        "summary": "Steady cruise; vehicle signals are missing between 7 and 11 s, the images show nothing unusual.",
    }
    done = step_in(clips["D"], "accept", revision=0, note="Signals missing, judged from the images", annotation=annotation)
    assert done["status"] == "accepted"

    # Whatever the evaluator did not accept is a person's decision.
    _, clips = until(lambda _b, c: all(r["revision"] or r["state"] == "needs_review" for r in c.values()))
    for name, row in clips.items():
        if row["state"] == "needs_review":
            record = view(row)
            answer = {**record["annotation"], "scene": {**record["annotation"]["scene"], "confidence": 1}}
            if answer["corner_case"]["is_corner_case"] is None:
                answer["corner_case"] = {"is_corner_case": False, "reason": ""}
            try:
                step_in(row, "accept", revision=0, note="Checked in the demo", annotation=answer)
            except ValueError as refused:
                print(name, "not acceptable:", refused, flush=True)
                step_in(row, "reject", revision=0, note="Evidence does not hold")
    batch, clips = until(lambda b, _c: b["state"] == "completed" and b["delivery"])
    for name, row in clips.items():
        events = [e["type"] for e in (row["annotation"] or {}).get("events", [])]
        print(f"{name}  {row['state']:<12} {'person' if row['human'] else 'agent':<7} {row['calls']} calls  "
              f"${row['cost']:.4f}  {events}", flush=True)
    assert clips["C"]["human"] and view(clips["C"])["interventions"][0]["note"] == INSTRUCTION
    assert clips["D"]["calls"] == 0 and any(e.get("by") == "reviewer" for e in view(clips["D"])["evidence"])
    assert batch["reserved"] == 0 and batch["delivery"]["ready"]
    post(f"/batches/{label}/actions/publish", operation_id=uuid.uuid4().hex, revision=batch["delivery"]["revision"])
    released = api.get(f"/batches/{label}/results?training=true").json()["rows"]
    print("Published", len(released), "labels, total", f"${batch['cost']:.4f}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8090")
    parser.add_argument("--label", default="collab-" + uuid.uuid4().hex[:8])
    args = parser.parse_args()
    with httpx2.Client(base_url=args.url + "/api", timeout=90) as client:
        walk(client, args.label)
