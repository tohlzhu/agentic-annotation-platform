import asyncio

import numpy as np
import pytest
from conftest import RECIPES_DIR
from temporalio.testing import ActivityEnvironment

from aap import activities, evaluator, recipes
from aap.gateway.mock import example_from_schema


def _recipe() -> dict:
    return recipes.load(RECIPES_DIR / "scene-event-tagging")


def _annotation(events=(), conf=0.9, scene_ref=None) -> dict:
    return {
        "scene": {"weather": "clear", "lighting": "day", "road_type": "urban", "confidence": conf,
                  "evidence": [scene_ref or {"source": "frame", "camera": "front", "t_s": 1.0}]},
        "events": list(events), "corner_case": {"is_corner_case": False, "reason": ""}, "summary": "s",
    }


EVIDENCE = [{"kind": "frame", "camera": "front", "t_s": 1.0, "uri": "u"},
            {"kind": "bev", "t_s": 5.0, "uri": "b", "range_m": 40},
            {"kind": "signal", "window_s": [6.0, 12.0], "signals": ["accel_long_mps2"]}]


def _brake(start=8.0, end=10.0) -> dict:
    return {"type": "hard_brake", "start_s": start, "end_s": end, "confidence": 0.9,
            "evidence": [{"source": "signal", "t_s": 7.0, "end_s": 11.0}]}


def test_evidence_must_have_been_fetched():
    assert evaluator.check_evidence(_annotation([_brake()]), EVIDENCE) == []
    bad = _annotation([{**_brake(), "evidence": [{"source": "signal", "t_s": 0.0, "end_s": 20.0}]}],
                      scene_ref={"source": "frame", "camera": "rear", "t_s": 1.0})
    issues = evaluator.check_evidence(bad, EVIDENCE)
    assert len(issues) == 2 and issues[0].startswith("scene/evidence/0") and issues[1].startswith("events/0")


def test_rules_check_signals():
    t = np.round(np.arange(0, 20.01, 0.1), 3)
    accel = np.where((t >= 8) & (t < 10), -5.0, 0.0)
    signals = {"t_s": t, "accel_long_mps2": accel, "yaw_rate_dps": np.zeros_like(t)}
    recipe = _recipe()
    assert evaluator.check_rules(recipe, _annotation([_brake()]), signals) == []
    issues = evaluator.check_rules(recipe, _annotation([_brake(2.0, 3.0),
                                                        {**_brake(), "type": "turn_left"}]), signals)
    assert len(issues) == 2 and "expected <= -3.0" in issues[0] and "expected >= 3.0" in issues[1]


def test_low_confidence_and_sampling():
    recipe = _recipe()
    assert evaluator.low_confidence(recipe, _annotation(conf=0.3)) == ["scene: confidence 0.3 < 0.6"]
    picks = [evaluator.sampled(f"bag-{i}", 0.2) for i in range(1000)]
    assert 150 < sum(picks) < 250 and picks == [evaluator.sampled(f"bag-{i}", 0.2) for i in range(1000)]


@pytest.mark.parametrize("ref", [
    {"source": "signal", "t_s": 999.0, "end_s": 0.0},     # inverted window outside the fetched one
    {"source": "signal", "t_s": 11.0, "end_s": 7.0},      # inverted window inside it
    {"source": "frame", "t_s": 1.0},                       # no camera is not a wildcard
    {"source": "bev", "t_s": 6.0},
])
def test_evidence_refs_are_matched_exactly(ref):
    assert evaluator.check_evidence(_annotation(scene_ref=ref), EVIDENCE) != []


def test_bev_ref_and_schema():
    assert evaluator.check_evidence(_annotation(scene_ref={"source": "bev", "t_s": 5.0}), EVIDENCE) == []
    recipe = _recipe()
    errors = recipes.validate_annotation(recipe, _annotation(scene_ref={"source": "frame", "t_s": 1.0}), 20.0)
    assert errors == ["scene/evidence/0: 'camera' is a required property"]
    # The mock backend's minimal instance must stay schema-valid (load tests run on it).
    assert recipes.validate_annotation(recipe, example_from_schema(recipe["schema"]), 20.0) == []


def _signals(**cols) -> dict:
    t = np.round(np.arange(0, 20.01, 0.1), 3)
    return {"t_s": t, **{k: f(t) for k, f in cols.items()}}


def test_missing_signal_is_unverifiable_not_skipped():
    recipe = _recipe()
    signals = _signals(accel_long_mps2=lambda t: np.full_like(t, np.nan), yaw_rate_dps=np.zeros_like)
    ann = _annotation([_brake()])
    assert evaluator.check_rules(recipe, ann, signals) == []
    assert evaluator.unverifiable(recipe, ann, signals) == [
        "events/0 (hard_brake): accel_long_mps2 is not available in this bag, the rule can't be checked"]


def test_start_rule_needs_pulling_away():
    recipe = _recipe()
    signals = _signals(speed_mps=lambda t: np.clip(10 - t, 0, None))      # comes to rest at 10 s
    start = {**_brake(9.0, 11.0), "type": "start"}
    assert evaluator.check_rules(recipe, _annotation([{**start, "type": "stop"}]), signals) == []
    issues = evaluator.check_rules(recipe, _annotation([start]), signals)
    assert len(issues) == 1 and "expected >= 1.0" in issues[0]
    signals = _signals(speed_mps=lambda t: np.clip(t - 10, 0, None))      # pulls away at 10 s
    assert evaluator.check_rules(recipe, _annotation([start]), signals) == []


def test_claims_follow_conventions_not_recipe_keys():
    ann = {"objects": [{"label": "cone", "confidence": 0.2, "start_s": 3.0, "end_s": 2.0,
                        "evidence": [{"source": "frame", "camera": "front", "t_s": 9.0}]}],
           "notes": {"text": "no evidence key, not a claim"}}
    assert [p for p, _c in recipes.claims(ann)] == ["objects/0"]
    assert evaluator.check_evidence(ann, EVIDENCE) == [
        "objects/0/evidence/0: frame at t_s=9.0 was not fetched in this session"]
    assert evaluator.low_confidence(_recipe(), ann) == ["objects/0: confidence 0.2 < 0.6"]
    recipe = {"schema": {"type": "object"}}
    assert recipes.validate_annotation(recipe, ann, 20.0) == [
        "objects/0: need start_s <= end_s <= 20.0 (bag duration)"]


def test_feedback_omits_confidence():
    ev = {"checks": {"evidence": ["e1"], "rules": ["r1"], "unverifiable": ["u1"], "confidence": ["c1"]}}
    text = evaluator.feedback(ev)
    assert "e1" in text and "r1" in text and "u1" not in text and "c1" not in text


@pytest.fixture
def judge_calls(monkeypatch):
    calls, replies = [], []

    async def chat(alias, messages, **kw):
        calls.append(messages)
        return {"content": replies.pop(0)}, {"prompt_tokens": 1, "completion_tokens": 1}

    monkeypatch.setattr(evaluator.llm, "chat", chat)
    monkeypatch.setattr(evaluator, "data_uri", lambda uri: f"data:{uri}")
    return calls, replies


async def test_judge_dedupes_and_includes_bevs(judge_calls):
    calls, replies = judge_calls
    replies.append('{"agree": true, "score": 0.9, "issues": []}')
    evidence = [*EVIDENCE, {"kind": "frame", "camera": "front", "t_s": 1.0, "uri": "u"}]
    ann = _annotation([{**_brake(), "evidence": [{"source": "frame", "camera": "front", "t_s": 1.0},
                                                 {"source": "bev", "t_s": 5.0}]}])
    verdict, _usage = await evaluator.judge(_recipe(), ann, evidence, "r")
    assert verdict == {"agree": True, "score": 0.9, "issues": [], "images": 2}
    urls = [p["image_url"]["url"] for p in calls[0][1]["content"] if p["type"] == "image_url"]
    assert urls == ["data:u", "data:b"]


async def test_judge_without_images_makes_no_call(judge_calls):
    calls, _replies = judge_calls
    ann = _annotation(scene_ref={"source": "signal", "t_s": 6.0, "end_s": 12.0})
    verdict, usage = await evaluator.judge(_recipe(), ann, EVIDENCE, "r")
    assert calls == [] and usage == {} and verdict["agree"] is False and verdict["images"] == 0


@pytest.mark.parametrize("reply", ['{"agree": "false"}', '{"agree": true, "issues": "looks wrong"}',
                                   '{"agree": true, "issues": [1]}', '[true]', "not json", ""])
async def test_judge_verdict_is_parsed_strictly(judge_calls, reply):
    _calls, replies = judge_calls
    replies.append(reply)
    verdict, _usage = await evaluator.judge(_recipe(), _annotation(), EVIDENCE, "r")
    assert verdict["agree"] is False and verdict["issues"] == ["judge returned no valid JSON verdict"]


async def test_evaluation_heartbeats_only_while_it_waits():
    beats, env = [], ActivityEnvironment()
    env.on_heartbeat = lambda *details: beats.append(details)

    async def evaluation(seconds):
        await asyncio.sleep(seconds)
        return seconds

    assert await env.run(activities._heartbeat_while, evaluation(0.01), 0.1) == 0.01 and beats == []
    assert await env.run(activities._heartbeat_while, evaluation(0.25), 0.1) == 0.25 and beats
