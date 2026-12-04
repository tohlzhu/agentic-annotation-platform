"""Independent evaluation of a submitted annotation (docs/design.md §5.5).

L0 (schema, times inside the bag) already ran in the agent's finalize node. Here:
  L1 evidence  every cited frame / BEV / signal window was really fetched in this session
  L2 rules     events agree with the vehicle signals (thresholds from the recipe)
  L3 judge     a sampled LLM judge checks the claims against the cited images
plus a confidence floor. Verdict: accept | retry (once, with feedback) | review.
"""

from __future__ import annotations

import asyncio
import hashlib
import json

import numpy as np

from aap import llm
from aap.agent.graph import data_uri
from aap.tools import bagtools

ACCEPT, RETRY, REVIEW = "accept", "retry", "review"
TIME_TOL_S = 0.05      # frame / BEV timestamps are reported with ms precision
WINDOW_TOL_S = 0.5

JUDGE_PROMPT = (
    "You review an automatic annotation of a recorded drive of an autonomous-driving test vehicle. "
    "You get the annotation and the camera frames it cites. Decide whether the scene description and "
    "the events are supported by these frames (timing claims that need vehicle signals can't be "
    "checked here; accept them unless the frames contradict them). Reply with a JSON object: "
    '{"agree": true|false, "score": <0..1>, "issues": ["..."]}.'
)


def _claims(annotation: dict) -> list[tuple[str, dict]]:
    return [("scene", annotation["scene"]), *((f"events/{i}", e) for i, e in enumerate(annotation["events"]))]


def check_evidence(annotation: dict, evidence: list[dict]) -> list[str]:
    frames = [(e["camera"], e["t_s"]) for e in evidence if e["kind"] == "frame"]
    bevs = [e["t_s"] for e in evidence if e["kind"] == "bev"]
    windows = [e["window_s"] for e in evidence if e["kind"] in ("signal", "trajectory")]
    issues = []
    for path, claim in _claims(annotation):
        for j, ref in enumerate(claim["evidence"]):
            t = ref["t_s"]
            if ref["source"] == "frame":
                ok = any(abs(ft - t) <= TIME_TOL_S and ref.get("camera") in (None, cam) for cam, ft in frames)
            elif ref["source"] == "bev":
                ok = any(abs(bt - t) <= TIME_TOL_S for bt in bevs)
            else:
                end = ref.get("end_s", t)
                ok = any(lo - WINDOW_TOL_S <= t and end <= hi + WINDOW_TOL_S for lo, hi in windows)
            if not ok:
                issues.append(f"{path}/evidence/{j}: {ref['source']} at t_s={t} was not fetched in this session")
    return issues


def check_rules(recipe: dict, annotation: dict, signals: dict[str, np.ndarray]) -> list[str]:
    rules = recipe.get("rules") or {}
    pad = rules.get("pad_s", 1.0)
    t = signals["t_s"]
    issues = []
    for i, ev in enumerate(annotation["events"]):
        rule = (rules.get("events") or {}).get(ev["type"])
        if not rule or rule["signal"] not in signals:
            continue
        v = signals[rule["signal"]]
        sel = (t >= ev["start_s"] - pad) & (t <= ev["end_s"] + pad) & np.isfinite(v)
        if not sel.any():
            issues.append(f"events/{i} ({ev['type']}): no {rule['signal']} samples in the event window")
            continue
        lo, hi = float(v[sel].min()), float(v[sel].max())
        if "min_le" in rule and not lo <= rule["min_le"]:
            issues.append(f"events/{i} ({ev['type']} {ev['start_s']}-{ev['end_s']} s): min {rule['signal']} is "
                          f"{lo:.2f}, expected <= {rule['min_le']}")
        if "max_ge" in rule and not hi >= rule["max_ge"]:
            issues.append(f"events/{i} ({ev['type']} {ev['start_s']}-{ev['end_s']} s): max {rule['signal']} is "
                          f"{hi:.2f}, expected >= {rule['max_ge']}")
    return issues


def low_confidence(recipe: dict, annotation: dict) -> list[str]:
    floor = recipe["acceptance"]["min_confidence"]
    return [f"{path}: confidence {c['confidence']} < {floor}" for path, c in _claims(annotation)
            if c["confidence"] < floor]


def sampled(task_id: str, rate: float) -> bool:
    """Deterministic sampling, so a retried activity makes the same decision."""
    return int(hashlib.sha256(task_id.encode()).hexdigest()[:8], 16) / 0xFFFFFFFF < rate


async def judge(recipe: dict, annotation: dict, evidence: list[dict], run_id: str) -> tuple[dict, dict]:
    cited = {(r.get("camera"), r["t_s"]) for _p, c in _claims(annotation) for r in c["evidence"]
             if r["source"] == "frame"}
    frames = [e for e in evidence if e["kind"] == "frame"
              and any(abs(e["t_s"] - t) <= TIME_TOL_S and cam in (None, e["camera"]) for cam, t in cited)]
    frames = frames[: recipe["acceptance"]["judge_max_images"]]
    parts: list[dict] = [{"type": "text", "text": "Annotation:\n" + json.dumps(annotation)}]
    for f in frames:
        uri = await asyncio.to_thread(data_uri, f["uri"])
        parts += [{"type": "text", "text": f"camera={f['camera']} t_s={f['t_s']}"},
                  {"type": "image_url", "image_url": {"url": uri}}]
    msg, usage = await llm.chat(recipe["judge_alias"], [{"role": "system", "content": JUDGE_PROMPT},
                                                        {"role": "user", "content": parts}],
                                run_id=run_id, response_format={"type": "json_object"}, max_tokens=512)
    try:
        out = json.loads(msg["content"] or "")
        verdict = {"agree": bool(out["agree"]), "score": out.get("score"), "issues": list(out.get("issues") or [])}
    except (ValueError, KeyError, TypeError):
        verdict = {"agree": False, "score": None, "issues": ["judge returned no valid JSON verdict"]}
    return {**verdict, "images": len(frames)}, usage


async def evaluate(recipe: dict, task_id: str, bag_id: str, annotation: dict, evidence: list[dict],
                   attempt: int, run_id: str) -> dict:
    signals = await asyncio.to_thread(bagtools._signals, bag_id)
    checks = {"evidence": check_evidence(annotation, evidence),
              "rules": check_rules(recipe, annotation, signals),
              "confidence": low_confidence(recipe, annotation)}
    result: dict = {"checks": checks, "judge": None, "usage": {}}
    if checks["rules"] and attempt == 1:
        return {**result, "verdict": RETRY}
    if any(checks.values()):
        return {**result, "verdict": REVIEW}
    if sampled(task_id, recipe["acceptance"]["judge_sample_rate"]):
        result["judge"], result["usage"] = await judge(recipe, annotation, evidence, run_id)
        if not result["judge"]["agree"]:
            return {**result, "verdict": REVIEW}
    return {**result, "verdict": ACCEPT}


def feedback(evaluation: dict) -> str:
    issues = [i for v in evaluation["checks"].values() for i in v]
    return ("The evaluator rejected this annotation: " + "; ".join(issues[:10])
            + ". Check the vehicle signals for these events, fix or remove them, and call submit_annotation again.")
