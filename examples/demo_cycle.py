"""Exercise an offline aap demo with the actual HTTP API. Use a new run label to repeat."""

import argparse
import time
import uuid

import httpx


def cycle(api, label, *, exercise_budget=False):
    def post(url, **args):
        response = api.post(url, json=args)
        if response.status_code >= 400:
            raise ValueError((url, response.status_code, response.text[:300]))
        return response.json()

    def detail(name):
        resp = api.get("/batches/" + name)
        resp.raise_for_status()
        return resp.json()

    def until(name, condition):
        for _ in range(180):
            current = detail(name)
            if condition(current):
                return current
            time.sleep(0.5)
        raise TimeoutError((current["state"], current["counts"]))

    def action(name, op, **params):
        return post(f"/batches/{name}/actions/{op}", operation_id=uuid.uuid4().hex, **params)

    cfg = api.get("/config").json()
    assert cfg["demo"] and not cfg["live"]
    request = {
        "dataset": "driving.jsonl",
        "recipe": next(iter(cfg["recipes"])),
        "batch_id": label,
        "budget": 0.0001 if exercise_budget else 1,
        "wait_s": 90,
        "fault": True,
    }
    missing = post("/preflight", **{**request, "dataset": "missing-index.jsonl"})
    assert [r["clip"] for r in missing["issues"]] == ["E"]
    blocked = api.post("/batches", json={**request, "dataset": "missing-index.jsonl"})
    assert blocked.status_code == 422
    preview = post("/preflight", **request)
    assert preview["count"] == 5 and preview["duplicates"] == 1 and preview["preview_jpeg"]
    assert not post("/batches", **request)["existing"]
    assert post("/batches", **request)["existing"]
    if exercise_budget:
        until(label, lambda b: b["state"] == "paused")
        action(label, "resume", budget=1)
    b = until(
        label,
        lambda b: (
            b["counts"].get("needs_review") == 2
            and b["counts"].get("failed") == 1
            and b["counts"].get("accepted") == 2
        ),
    )
    print("First pass", b["counts"], flush=True)
    assert not b["published"]
    overlap = label + "-overlap"
    post(
        "/batches",
        **{
            **request,
            "batch_id": overlap,
            "clips": ["C"],
            "scenario": label,
            "budget": request["budget"],
            "fault": False,
        },
    )
    time.sleep(1)
    assert detail(overlap)["state"] == "running"
    for row in b["rows"]:
        if row["state"] != "needs_review":
            continue
        task = row["task"]
        root = f"/batches/{label}"
        review = root + "/reviews/" + task
        post(review + "/claim", operation_id=uuid.uuid4().hex)
        record = api.get(root + "/tasks/" + task).json()
        action_name = "accept" if row["clip"] == "C" else "reject"
        ann = record["annotation"]
        assert ann and record["evidence"] and record["signals"]
        if action_name == "accept":
            ann["summary"] = "Lateral movement confirmed in side view"
        result = post(
            review + "/" + action_name,
            revision=record["revision"],
            note="Synthetic assessment",
            operation_id=uuid.uuid4().hex,
            annotation=ann if action_name == "accept" else None,
        )
        assert result["status"] in ("accepted", "rejected"), result
    until(label, lambda b: b["state"] == "completed")
    reused = until(overlap, lambda b: b["state"] == "completed")
    assert reused["counts"] == {"accepted": 1} and reused["delivery"]["reused"] == 1
    action(label, "retry", budget=1)
    complete = until(label, lambda b: b["state"] == "completed" and b["delivery"]["ready"])
    assert complete["counts"] == {"accepted": 4, "rejected": 1}
    bill = api.get(f"/batches/{label}/billing").raise_for_status().json()
    assert not bill["pending"] and bill["cost_usd"] == 0
    assert abs(complete["simulated"] - bill["simulation_usd"]) < 1e-8
    assert sum(r["calls"] for r in complete["rows"]) == len(bill["events"])
    assert reused["cost"] == reused["simulated"] == 0
    revision = complete["delivery"]["revision"]
    first = action(label, "export")["data"]
    assert first == action(label, "export")["data"]
    action(label, "publish", revision=revision)
    audit = api.get(f"/batches/{label}/results").json()
    train = api.get(f"/batches/{label}/results?training=true").json()
    assert len(audit["rows"]) == 5
    assert {row["source"]["clip_id"] for row in train["rows"]} == set("ABCE")
    action(label, "ack", revision=revision, note="demo-cycle")
    # A downstream failure points at the published annotation, even after a later correction.
    released = next(row for row in train["rows"] if row["source"]["clip_id"] == "C")
    case = {
        "task_id": released["task_id"],
        "revision": revision,
        "training_snapshot": "synthetic-train-v1",
        "kind": "log_sim",
        "case_id": "lane-change",
        "model_version": "candidate-v2",
        "outcome": "missed",
    }
    feedback = f"/batches/{label}/feedback"
    event = post(feedback, **case)
    assert event == post(feedback, **case) and event["annotation_revision"] == released["revision"]
    next_batch = label + "-feedback"
    follow = {
        **request,
        "batch_id": next_batch,
        "dataset": event["dataset"],
        "budget": 1,
        "wait_s": 0,
        "fault": False,
    }
    post("/batches", **follow)
    assert post("/batches", **follow)["existing"]
    rerun = until(next_batch, lambda b: b["state"] == "completed")
    assert rerun["n"] == 1 and rerun["rows"][0]["task"] != case["task_id"]
    assert not rerun["published"]
    cancel = label + "-cancel"
    post("/batches", **{**request, "batch_id": cancel, "budget": 0.4, "fault": False, "concurrency": 1})
    action(cancel, "cancel")
    until(cancel, lambda b: b["state"] == "canceled")
    for _ in range(30):
        preview = action(cancel, "cleanup")["data"]
        if not preview["workflows"]:
            break
        time.sleep(0.5)
    assert preview["workflows"] == 0 and preview["exclusive_bytes"] > 0
    action(cancel, "archive")
    assert action(cancel, "archive")["data"]["exclusive_bytes"] == 0
    assert api.get(f"/batches/{label}/results?training=true").json() == train
    print("Verified", label, complete["counts"], train["receipt"]["snapshot_id"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8090")
    parser.add_argument("--label", default="cycle-" + uuid.uuid4().hex[:8])
    parser.add_argument("--budget-pause", action="store_true")
    args = parser.parse_args()
    with httpx.Client(base_url=args.url + "/api", timeout=90) as client:
        cycle(client, args.label, exercise_budget=args.budget_pause)
