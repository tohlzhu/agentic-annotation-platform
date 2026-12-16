"""Keep observation data, predictions and post-hoc ground truth separate."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

ROAD_1 = {
    "visibility": {"glare", "occlusion", "poor_visibility"},
    "road_layout": {"work_zone"},
    "traffic": {"dense_traffic"},
    "other": {"normal", "other"},
}


def groups(ann):
    if ann.get("taxonomy") != "road-1":
        return set()
    present = {tag["label"] for tag in ann["tags"] if tag["state"] == "present"}
    return {group for group, labels in ROAD_1.items() if present & labels}


class Sample(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    timestamp_ns: int
    lateral_m: float
    forward_m: float


class Track(BaseModel):
    model_config = ConfigDict(extra="forbid")
    actor_id: str = Field(min_length=1, max_length=100)
    continuous: bool
    samples: list[Sample] = Field(min_length=1, max_length=64)


class Output(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: str = Field(min_length=1, max_length=80)
    timestamp_ns: int
    perception: str | None = None
    prediction: str | None = None
    planning: str | None = None


class Observation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tracks: list[Track] = Field(default_factory=list, max_length=20)
    outputs: list[Output] = Field(default_factory=list, max_length=4)
    trigger: str = Field(default="", max_length=256)
    prediction_end_ns: int | None = None


def observation(data, start, end):
    obs = Observation.model_validate(data)
    if obs.tracks and (not obs.prediction_end_ns or obs.prediction_end_ns <= end):
        raise ValueError("Prediction must follow the observation window")
    if len({t.actor_id for t in obs.tracks}) != len(obs.tracks):
        raise ValueError("Duplicate actor identity")
    for track in obs.tracks:
        stamps = [s.timestamp_ns for s in track.samples]
        if stamps != sorted(set(stamps)) or stamps[0] < start or stamps[-1] > end:
            raise ValueError("Track outside observation window or unordered")
    if any(not start <= o.timestamp_ns <= end for o in obs.outputs):
        raise ValueError("Future module output is not observation data")
    if len({o.version for o in obs.outputs}) != len(obs.outputs):
        raise ValueError("Duplicate output version")
    return obs.model_dump()


def checks(ann, source, *, human=False):
    if "taxonomy" not in ann:
        return []
    context = source.get("context", {})
    tracks = {t["actor_id"]: t for t in context.get("tracks", [])}
    errors = []
    tag_names = [tag["label"] for tag in ann["tags"]]
    if len(set(tag_names)) != len(tag_names):
        errors.append("duplicate_tag")
    for tag in ann["tags"]:
        if not tag["reason"].strip():
            errors.append("tag_reason_missing")
        if tag["state"] == "proposed" and not human:
            errors.append("new_tag_requires_review")
    seen = set()
    for intent in ann["intents"]:
        actor = intent["actor_id"]
        if actor not in tracks or actor in seen:
            errors.append("invalid_actor")
        elif not tracks[actor]["continuous"] and intent["intent"] != "abstain":
            errors.append("broken_track")
        seen.add(actor)
    if set(tracks) != seen:
        errors.append("missing_intent_or_abstention")
    case = ann["diagnosis"]
    if context.get("trigger") and not case:
        errors.append("missing_diagnosis")
    if case:
        outputs = context.get("outputs", [])
        complete = (
            outputs
            and len({out["timestamp_ns"] for out in outputs}) == 1
            and all(all(o.get(k) for k in ("perception", "prediction", "planning")) for o in outputs)
        )
        if not complete and case["hypothesis"]:
            errors.append("insufficient_module_evidence")
        if not complete and not case["open_questions"]:
            errors.append("missing_follow_up")
        if not human:
            errors.append("engineer_confirmation_required")
    return errors
