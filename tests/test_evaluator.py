import numpy as np
from conftest import RECIPES_DIR

from aap import evaluator, recipes


def _recipe() -> dict:
    return recipes.load(RECIPES_DIR / "scene-event-tagging")


def _annotation(events=(), conf=0.9, scene_ref=None) -> dict:
    return {
        "scene": {"weather": "clear", "lighting": "day", "road_type": "urban", "confidence": conf,
                  "evidence": [scene_ref or {"source": "frame", "camera": "front", "t_s": 1.0}]},
        "events": list(events), "corner_case": {"is_corner_case": False}, "summary": "s",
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
