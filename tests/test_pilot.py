"""Contract tests for the isolated pilot, downstream evaluation and traffic-analysis."""

import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx2
import jwt
import pytest
from conftest import RECIPES_DIR, make_bag
from cryptography.hazmat.primitives.asymmetric import rsa
from temporalio.testing import ActivityEnvironment

from aap import activities, candidates, quality, recipes, results, storage, traffic, web
from aap.agent import graph
from aap.bag.index import bag_uri, index_uri
from aap.bag.mcapio import reader


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.setenv("AAP_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("AAP_PG_DSN", raising=False)
    monkeypatch.setenv("AAP_RECIPES_DIR", str(RECIPES_DIR))
    monkeypatch.delenv("AAP_TOOLS_URL", raising=False)
    recipes.load_all()
    return tmp_path


async def test_clip_isolation_and_identities(lake):
    bag = make_bag("a~1")
    config = {"model_version": "a", "project": "p", "tools_version": "v1"}
    source = {"bag_id": bag, "clip_id": "left", "start_ns": 0, "end_ns": 5_000_000_000}
    left = candidates.resolve(json.dumps(source), config)
    assert left["source"]["bag_id"] == bag
    right = candidates.resolve(
        json.dumps({**source, "clip_id": "right", "start_ns": 6_000_000_000, "end_ns": 9_000_000_000}), config
    )
    assert left["task_id"] != right["task_id"]
    for member in (left, right):
        with storage.open_uri(bag_uri(member["bag_id"])) as stream:
            times = [msg.log_time for _, _, msg in reader(stream).iter_messages()]
            assert min(times) == member["source"]["start_ns"]
            assert max(times) == member["source"]["end_ns"]
    assert left == candidates.resolve(json.dumps(source), config)
    assert (
        left["task_id"] != candidates.resolve(json.dumps(source), {**config, "model_version": "b"})["task_id"]
    )
    manifest = lake / "input"
    manifest.write_text(bag + "\n")
    args = {
        "manifest_uri": str(manifest),
        "recipe_version": next(iter(recipes.load_all())),
        "batch_id": "drive",
        "shard_size": 1,
        "versioned": True,
    }
    plan = await activities.freeze(args)
    path = index_uri(bag, "manifest.json")
    web.put(path, {**results.read_json(path), "checksum": "changed"})
    with pytest.raises(ValueError, match="Source changed"):
        await activities.freeze(args)
    assert results.batch_plan("drive") == plan


def test_tracks_and_attribution():
    sample = {"timestamp_ns": 5, "lateral_m": 3, "forward_m": 10}
    track = {"actor_id": "car", "continuous": False, "samples": [sample]}
    context = {"tracks": [track], "prediction_end_ns": 20}
    obs = traffic.observation(context, 0, 10)
    with pytest.raises(ValueError, match="outside observation"):
        traffic.observation(context, 0, 4)
    with pytest.raises(ValueError, match="Future module"):
        traffic.observation({**context, "outputs": [{"version": "v1", "timestamp_ns": 11}]}, 0, 10)
    case = {"hypothesis": "late detection", "open_questions": []}
    ann = {
        "taxonomy": "road-1",
        "intents": [{"actor_id": "car", "intent": "cut_in"}],
        "tags": [],
        "diagnosis": case,
    }
    assert {"broken_track", "insufficient_module_evidence", "engineer_confirmation_required"} <= set(
        traffic.checks(ann, {"context": obs})
    )
    ann["intents"][0]["intent"] = "abstain"
    obs["outputs"] = [
        {"version": v, "timestamp_ns": 9, "perception": "adjacent", "prediction": "keep", "planning": "hold"}
        for v in ("ref", "new")
    ]
    assert traffic.checks(ann, {"context": obs}, human=True) == []
    obs["outputs"][1]["timestamp_ns"] = 8
    assert "insufficient_module_evidence" in traffic.checks(ann, {"context": obs}, human=True)


def test_independent_holdout_and_arbitration():
    source = {"checksum": "fixture", "clip_id": "a", "start_ns": 0, "end_ns": 10**10}
    expected = {
        "labels": ["weather=clear"],
        "events": [{"type": "stop", "start_s": 2, "end_s": 6}],
        "eligible": True,
    }
    row = {
        **source,
        "split": "blind",
        "strata": {"region": "JP", "lighting": "day", "sensors": "ok", "scene": "road"},
        "votes": [{"reviewer": i, "truth": expected} for i in ("r1", "r2")],
    }
    with pytest.raises(ValueError, match="distinct"):
        quality.freeze([{**row, "votes": [row["votes"][0]] * 2}])
    with pytest.raises(ValueError, match="Holdout"):
        quality.freeze([row, {**row, "split": "development", "clip_id": "b"}])
    row["votes"][1]["truth"] = {"labels": [], "eligible": False}
    with pytest.raises(ValueError, match="arbitration"):
        quality.freeze([row])
    row["votes"].append({"reviewer": "arbiter", "truth": expected})
    holdout = quality.freeze([row])
    result = {
        "source": source,
        "status": "accepted",
        "annotation": {"scene": {"weather": "rain"}, "events": [{"type": "stop", "start_s": 4, "end_s": 6}]},
    }
    scores = quality.score(holdout, [result])
    assert scores["all"]["mean_event_iou"] == 0.5
    assert scores["region=JP"]["false_accept_among_released"]["rate"] == 1
    assert scores["all"]["labels"]["event=stop"]["recall"]["rate"] == 1
    with pytest.raises(ValueError, match="Missing"):
        quality.score(holdout, [])
    holdout["samples"][0]["clip_id"] = "edited"
    with pytest.raises(ValueError, match="digest"):
        quality.score(holdout, [result])


async def test_first_frame_and_prompt_limits(lake, monkeypatch):
    spec = recipes.load(RECIPES_DIR / "scene-event-tagging")
    spec["budget"].update(max_images=1, max_input_tokens=100)
    env = ActivityEnvironment()
    state = {"recipe": spec, "bag_id": make_bag("limits")}
    observed = await env.run(graph.observe, state)
    assert observed["images"] == 1
    chat = AsyncMock()
    monkeypatch.setattr(graph.llm, "chat", chat)
    output = await env.run(graph.call_model, {**state, **observed})
    assert output["failure"] == "TaskLimitExceeded"
    chat.assert_not_called()
    spec["budget"]["max_input_tokens"] = 100000
    chat.return_value = (
        {"content": "", "tool_calls": [{"function": {"name": "get_frames"}}]},
        {"calls": 1, "prompt_tokens": 3400, "completion_tokens": 50},
    )
    output = await env.run(graph.call_model, {**state, **observed})
    assert output["failure"] == "ForcedSubmissionIgnored"
    assert output["usage"]["calls"] == 1


async def test_project_and_publish_roles(lake, monkeypatch):
    for key, value in {
        "AAP_PROJECT": "test",
        "AAP_ISSUER": "https://example.invalid",
        "AAP_AUDIENCE": "pilot",
        "AAP_JWKS_URL": "https://example.invalid/keys",
    }.items():
        monkeypatch.setenv(key, value)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    monkeypatch.setattr(
        jwt.PyJWKClient, "get_signing_key_from_jwt", lambda *a: SimpleNamespace(key=key.public_key())
    )

    def auth(*roles):
        claims = {
            "sub": "test",
            "roles": list(roles),
            "exp": int(time.time()) + 120,
            "aud": "pilot",
            "iss": "https://example.invalid",
        }
        return {"Authorization": "Bearer " + jwt.encode(claims, key, algorithm="RS256")}

    for project in ("test", "other"):
        web.put(
            storage.uri("manifests", project + ".jsonl"),
            {"project": project, "clip_id": "sample", "bag_id": "b"},
        )
    web.put(results.batch_prefix("private") + "/plan.json", {"project": "other"})
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=web.create_app()), base_url="http://test"
    ) as c:
        assert (await c.get("/api/config")).status_code == 401
        assert (await c.get("/api/config", headers=auth("aap.other.reader"))).status_code == 403
        reader_role = auth("aap.test.reader")
        assert (await c.get("/api/config", headers=reader_role)).json()["datasets"] == ["test.jsonl"]
        assert (await c.get("/api/datasets/other.jsonl", headers=reader_role)).json() == []
        assert (await c.get("/api/batches/private", headers=reader_role)).status_code == 404
        body = {
            "batch_id": "sample",
            "recipe": "demo",
            "dataset": "test.jsonl",
            "budget": 1,
            "policy": "automatic",
        }
        assert (await c.post("/api/batches", headers=auth("aap.test.operator"), json=body)).status_code == 403
        hold = "/api/batches/private/reviews/t/hold"      # stepping in is for reviewers
        body = {"operation_id": "one"}
        assert (await c.post(hold, headers=auth("aap.test.operator"), json=body)).status_code == 403
        assert (await c.post(hold, headers=auth("aap.test.reviewer"), json=body)).status_code == 404
    assert len(list((lake / "audit").glob("*.json"))) >= 4


def test_traffic_taxonomy_multiple_labels():
    present = [
        {"label": name, "state": "present", "reason": "fixture"}
        for name in ("glare", "occlusion", "work_zone")
    ]
    ann = {"taxonomy": "road-1", "tags": present, "diagnosis": None, "intents": []}
    assert traffic.groups(ann) == {"visibility", "road_layout"}
    assert quality.labels(ann) == {"tag=glare", "tag=occlusion", "tag=work_zone"}
    present.append({**present[0], "state": "unknown"})
    assert "duplicate_tag" in traffic.checks(ann, {})


async def test_first_limit_is_separate_from_billable_calls(lake):
    from aap import cli

    spec = recipes.load(RECIPES_DIR / "scene-event-tagging")
    rv = spec["recipe_version"]
    manifest = lake / "names.txt"
    manifest.write_text("first\n")
    await activities.freeze(
        {"batch_id": "report", "manifest_uri": str(manifest), "recipe_version": rv, "shard_size": 1}
    )
    record = {
        "task_id": "first",
        "bag_id": "first",
        "recipe_version": rv,
        "batch_id": "report",
        "status": "failed",
        "run_id": "one",
        "attempts": 1,
        "tool_log": [],
        "usage": {},
        "steps": 0,
        "images": 0,
        "elapsed_s": 1,
        "started_at": "2026-01-01T00:00:00+00:00",
        "finished_at": "2026-01-01T00:00:01+00:00",
        "calls": [{"error": "BudgetExhausted"}],
        "error": {"type": "BudgetExhausted"},
    }
    await results.commit(record)
    await results.commit(
        {
            **record,
            "run_id": "two",
            "status": "needs_review",
            "error": None,
            "calls": [{"model": "m", "cost_usd": 0.01, "calls": 1}],
            "unknown_calls": 1,
            "unknown_usd": 0.02,
        }
    )
    report = await cli.report(SimpleNamespace(batch_id="report", recipe_version=rv))
    assert report["call_count"] == 1
    assert report["blocked_or_failed_calls"] == {"BudgetExhausted": 1}
    assert report["cost_usd"] == pytest.approx(0.03) and report["unknown_calls"] == 1
