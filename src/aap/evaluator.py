"""Independent evaluation of a submitted annotation (docs/design.md §5.5).

L0 (schema, times inside the bag) already ran in the agent's finalize node. Here:
  L1 evidence  every cited frame / BEV / signal window was really fetched in this session
  L2 rules     timed claims agree with the vehicle signals (thresholds from the recipe); a rule
               whose signal the bag lacks makes the claim unverifiable
  L3 judge     a sampled LLM judge checks the claims against the cited images
plus a confidence floor. Claims are found by the conventions in aap.recipes, not by recipe-specific
keys. Verdict: accept | retry (once, with feedback, on L2 issues) | review.
"""

from __future__ import annotations

import asyncio
import hashlib
import json

import numpy as np

from aap import llm, recipes
from aap.agent.graph import data_uri
from aap.tools import bagtools

ACCEPT, RETRY, REVIEW = "accept", "retry", "review"
TIME_TOL_S = 0.05      # frame / BEV timestamps are reported with ms precision
WINDOW_TOL_S = 0.5

JUDGE_PROMPT = (
    "You review an automatic annotation of a recorded drive of an autonomous-driving test vehicle. "
    "You get the annotation and the camera frames and LiDAR bird's-eye views it cites. Decide whether the "
    "scene description and the events are supported by these images (timing claims that need vehicle "
    "signals can't be checked here; accept them unless the images contradict them). Reply with a JSON "
    'object: {"agree": true|false, "score": <0..1>, "issues": ["..."]}.'
)


def _cites(ref: dict, item: dict) -> bool:
    """Whether an evidence ref of the annotation names this fetched frame / BEV."""
    if ref["source"] != item["kind"] or abs(item["t_s"] - ref["t_s"]) > TIME_TOL_S:
        return False
    return ref["source"] == "bev" or ref.get("camera") == item["camera"]


def check_evidence(annotation: dict, evidence: list[dict]) -> list[str]:
    images = [e for e in evidence if e["kind"] in ("frame", "bev")]
    windows = [e["window_s"] for e in evidence if e["kind"] in ("signal", "trajectory")]
    issues = []
    for path, claim in recipes.claims(annotation):
        for j, ref in enumerate(claim["evidence"]):
            t = ref["t_s"]
            if ref["source"] in ("frame", "bev"):
                ok = any(_cites(ref, e) for e in images)
            else:
                end = ref.get("end_s", t)
                ok = any(lo - WINDOW_TOL_S <= t <= end <= hi + WINDOW_TOL_S for lo, hi in windows)
            if not ok:
                issues.append(f"{path}/evidence/{j}: {ref['source']} at t_s={t} was not fetched in this session")
    return issues


def _ruled(recipe: dict, annotation: dict) -> list[tuple[str, dict, dict]]:
    """(path, claim, rule) for every timed claim whose `type` has an L2 rule."""
    rules = (recipe.get("rules") or {}).get("events") or {}
    return [(p, c, rules[c["type"]]) for p, c in recipes.claims(annotation)
            if "start_s" in c and "end_s" in c and isinstance(c.get("type"), str) and c["type"] in rules]


def _available(signals: dict[str, np.ndarray], name: str) -> bool:
    return name in signals and bool(np.isfinite(signals[name]).any())


def check_rules(recipe: dict, annotation: dict, signals: dict[str, np.ndarray]) -> list[str]:
    pad = (recipe.get("rules") or {}).get("pad_s", 1.0)
    t = signals["t_s"]
    issues = []
    for path, ev, rule in _ruled(recipe, annotation):
        if not _available(signals, rule["signal"]):
            continue  # reported by unverifiable()
        v = signals[rule["signal"]]
        sel = (t >= ev["start_s"] - pad) & (t <= ev["end_s"] + pad) & np.isfinite(v)
        if not sel.any():
            issues.append(f"{path} ({ev['type']}): no {rule['signal']} samples in the event window")
            continue
        w = v[sel]
        what = f"{path} ({ev['type']} {ev['start_s']}-{ev['end_s']} s)"
        if "min_le" in rule and not w.min() <= rule["min_le"]:
            issues.append(f"{what}: min {rule['signal']} is {w.min():.2f}, expected <= {rule['min_le']}")
        if "max_ge" in rule and not w.max() >= rule["max_ge"]:
            issues.append(f"{what}: max {rule['signal']} is {w.max():.2f}, expected >= {rule['max_ge']}")
        if "delta_ge" in rule and not w[-1] - w[0] >= rule["delta_ge"]:
            issues.append(f"{what}: {rule['signal']} changes by {w[-1] - w[0]:+.2f}, expected >= "
                          f"{rule['delta_ge']}")
    return issues


def unverifiable(recipe: dict, annotation: dict, signals: dict[str, np.ndarray]) -> list[str]:
    """Ruled claims whose signal the bag doesn't have: a retry can't fix them, a person has to look."""
    return [f"{path} ({c['type']}): {rule['signal']} is not available in this bag, the rule can't be checked"
            for path, c, rule in _ruled(recipe, annotation) if not _available(signals, rule["signal"])]


def low_confidence(recipe: dict, annotation: dict) -> list[str]:
    floor = recipe["acceptance"]["min_confidence"]
    return [f"{path}: confidence {c['confidence']} < {floor}" for path, c in recipes.claims(annotation)
            if isinstance(c.get("confidence"), (int, float)) and c["confidence"] < floor]


def sampled(task_id: str, rate: float) -> bool:
    """Deterministic sampling, so a retried activity makes the same decision."""
    return int(hashlib.sha256(task_id.encode()).hexdigest()[:8], 16) / 0xFFFFFFFF < rate


def _verdict(content: str | None) -> dict:
    try:
        out = json.loads(content or "")
    except ValueError:
        out = None
    issues = (out.get("issues") or []) if isinstance(out, dict) else None
    if not (isinstance(out, dict) and isinstance(out.get("agree"), bool) and isinstance(issues, list)
            and all(isinstance(i, str) for i in issues)):
        return {"agree": False, "score": None, "issues": ["judge returned no valid JSON verdict"]}
    return {"agree": out["agree"], "score": out.get("score"), "issues": issues}


async def judge(recipe: dict, annotation: dict, evidence: list[dict], run_id: str) -> tuple[dict, dict]:
    refs = [r for _p, c in recipes.claims(annotation) for r in c["evidence"] if r["source"] in ("frame", "bev")]
    images, seen = [], set()
    for e in evidence:
        key = (e["kind"], e.get("camera"), e.get("t_s"))
        if e["kind"] in ("frame", "bev") and key not in seen and any(_cites(r, e) for r in refs):
            seen.add(key)
            images.append(e)
    images = images[: recipe["acceptance"]["judge_max_images"]]
    if not images:
        # Nothing the judge could look at: don't spend a call, let a person decide.
        return {"agree": False, "score": None, "issues": ["the annotation cites no image the judge can check"],
                "images": 0}, {}
    parts: list[dict] = [{"type": "text", "text": "Annotation:\n" + json.dumps(annotation)}]
    for e in images:
        uri = await asyncio.to_thread(data_uri, e["uri"])
        caption = (f"camera={e['camera']} t_s={e['t_s']}" if e["kind"] == "frame"
                   else f"LiDAR BEV t_s={e['t_s']} range_m={e.get('range_m')}")
        parts += [{"type": "text", "text": caption}, {"type": "image_url", "image_url": {"url": uri}}]
    msg, usage = await llm.chat(recipe["judge_alias"], [{"role": "system", "content": JUDGE_PROMPT},
                                                        {"role": "user", "content": parts}],
                                run_id=run_id, response_format={"type": "json_object"}, max_tokens=512)
    return {**_verdict(msg["content"]), "images": len(images)}, usage


async def evaluate(recipe: dict, task_id: str, bag_id: str, annotation: dict, evidence: list[dict],
                   attempt: int, run_id: str) -> dict:
    signals = await asyncio.to_thread(bagtools.load_signals, bag_id)
    checks = {"evidence": check_evidence(annotation, evidence),
              "rules": check_rules(recipe, annotation, signals),
              "unverifiable": unverifiable(recipe, annotation, signals),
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
    """Retry prompt: only the checks the agent can fix by fetching and citing; never the confidence floor,
    which would just teach it to raise its numbers."""
    issues = evaluation["checks"]["evidence"] + evaluation["checks"]["rules"]
    return ("The evaluator rejected this annotation: " + "; ".join(issues[:10])
            + ". Check the vehicle signals for these events, fix or remove them, and call submit_annotation again.")
