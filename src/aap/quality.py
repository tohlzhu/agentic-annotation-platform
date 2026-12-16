"""Freeze independently reviewed holdouts and compare a particular delivery against them."""

import argparse
import asyncio
import json
import math
from collections import Counter, defaultdict
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from aap import results


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class Event(Strict):
    type: str
    start_s: float = Field(ge=0)
    end_s: float = Field(gt=0)


class Truth(Strict):
    labels: set[str]
    events: list[Event] = []
    eligible: bool


class Vote(Strict):
    reviewer: str = Field(min_length=1)
    truth: Truth


class Sample(Strict):
    checksum: str = Field(min_length=1)
    clip_id: str
    start_ns: int
    end_ns: int
    split: str = Field(pattern="^(blind|development)$")
    strata: dict[str, str]
    votes: list[Vote] = Field(min_length=2, max_length=3)


def identity(row):
    return tuple(row[k] for k in ("checksum", "clip_id", "start_ns", "end_ns"))


def freeze(rows):
    """One row per clip. A third, distinct reviewer resolves disagreements."""
    frozen, sources, seen = [], {}, set()
    for data in rows:
        sample = Sample.model_validate(data)
        key = identity(data)
        if key in seen or sample.end_ns <= sample.start_ns:
            raise ValueError("Duplicate clip or invalid window")
        seen.add(key)
        if sources.setdefault(sample.checksum, sample.split) != sample.split:
            raise ValueError("Holdout source also used in development")
        if not {"scene", "sensors", "region", "lighting"} <= sample.strata.keys():
            raise ValueError("Missing quality stratum")
        votes = sample.votes
        if len({v.reviewer for v in votes}) != len(votes):
            raise ValueError("Reviewers must be distinct")
        if (votes[0].truth != votes[1].truth) != (len(votes) == 3):
            raise ValueError("Supply an arbitration vote exactly when reviewers disagree")
        for v in votes:
            if any(
                not e.start_s < e.end_s <= (sample.end_ns - sample.start_ns) / 1e9 for e in v.truth.events
            ):
                raise ValueError("Event outside observation window")
        if sample.split == "blind":
            frozen.append({**data, "truth": data["votes"][-1]["truth"]})
    if not frozen:
        raise ValueError("No blind samples")
    return {"schema": 1, "samples": frozen, "digest": results.digest(frozen)}


def labels(annotation):
    ann = annotation or {}
    out = {k + "=" + v for k, v in ann.get("scene", {}).items() if k in ("weather", "lighting", "road_type")}
    out.update("tag=" + t["label"] for t in ann.get("tags", []) if t["state"] == "present")
    out.update("intent=" + t["actor_id"] + "=" + t["intent"] for t in ann.get("intents", []))
    out.update("event=" + e["type"] for e in ann.get("events", []))
    return out


def wilson(n, total):
    if not total:
        return None
    z = 1.959964
    p = n / total
    a = p + z * z / (2 * total)
    d = z * math.sqrt((p * (1 - p) + z * z / (4 * total)) / total)
    return {
        "n": total,
        "count": n,
        "rate": p,
        "ci95": [(a - d) / (1 + z * z / total), (a + d) / (1 + z * z / total)],
    }


def iou(a, b):
    if a["type"] != b["type"]:
        return 0
    overlap = min(a["end_s"], b["end_s"]) - max(a["start_s"], b["start_s"])
    return max(0, overlap) / (max(a["end_s"], b["end_s"]) - min(a["start_s"], b["start_s"]))


def metrics(pairs):
    confusion = defaultdict(Counter)
    accepted = errors = abstain = manual = 0
    overlaps = []
    for sample, row in pairs:
        truth = sample["truth"]
        target = set(truth["labels"]) | labels(truth)
        ann = row.get("annotation") or {}
        actual = labels(ann)
        for label in target | actual:
            confusion[label][
                "tp" if label in target and label in actual else "fp" if label in actual else "fn"
            ] += 1
        if row["status"] == "accepted":
            accepted += 1
            errors += int(not truth["eligible"] or target != actual)
        abstain += int(
            row["status"] == "undecidable" or any(i["intent"] == "abstain" for i in ann.get("intents", []))
        )
        manual += int(bool(row.get("review")) or row["status"] == "needs_review")
        predictions = list(ann.get("events", []))
        for event in truth.get("events", []):
            best = max(predictions, key=lambda e: iou(event, e), default=None)
            overlap = iou(event, best) if best else 0
            if overlap:
                predictions.remove(best)
            overlaps.append(overlap)
    for counts in confusion.values():
        counts["tn"] = len(pairs) - sum(counts.values())
    return {
        "n": len(pairs),
        "false_accept_among_released": wilson(errors, accepted),
        "abstention": wilson(abstain, len(pairs)),
        "manual": wilson(manual, len(pairs)),
        "mean_event_iou": sum(overlaps) / len(overlaps) if overlaps else None,
        "labels": {
            k: {
                "confusion": dict(v),
                "recall": wilson(v["tp"], v["tp"] + v["fn"]),
                "precision": wilson(v["tp"], v["tp"] + v["fp"]),
            }
            for k, v in confusion.items()
        },
    }


def score(gold, rows):
    if gold["digest"] != results.digest(gold["samples"]):
        raise ValueError("Holdout digest mismatch")
    wanted = {identity(s): s for s in gold["samples"]}
    matched = {}
    for row in rows:
        key = identity(row["source"])
        if key in wanted:
            if key in matched:
                raise ValueError("Duplicate holdout prediction")
            matched[key] = row
    if matched.keys() != wanted.keys():
        raise ValueError("Missing holdout predictions")
    groups = defaultdict(list)
    for key, sample in wanted.items():
        pair = (sample, matched[key])
        groups["all"].append(pair)
        for name, value in sample["strata"].items():
            groups[f"{name}={value}"].append(pair)
    return {k: metrics(p) for k, p in groups.items()}


async def evaluate(args):
    delivery = results.receipt(args.batch_id, args.revision)
    if not delivery:
        raise ValueError("Unknown delivery")
    gold = json.loads(args.gold.read_text())
    rows = [r async for g in results.snapshot_records(args.batch_id, delivery) for r in g]
    report = score(gold, rows)
    measure = report["all"]["false_accept_among_released"]
    allowed = None
    if args.max_false_accept is not None:
        if not 0 <= args.max_false_accept <= 1:
            raise ValueError("Rate must be between 0 and 1")
        allowed = bool(measure and measure["ci95"][1] <= args.max_false_accept)
    print(
        json.dumps(
            {
                "batch_id": args.batch_id,
                "revision": args.revision,
                "gold": gold["digest"],
                "snapshot_id": str(delivery["snapshot_id"]),
                "allowed": allowed,
                "scores": report,
            }
        )
    )
    if allowed is False:
        raise SystemExit(2)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    commands = p.add_subparsers(required=True, dest="command")
    build = commands.add_parser("freeze")
    build.add_argument("--reviews", type=Path, required=True)
    build.add_argument("--output", type=Path, required=True)
    test = commands.add_parser("score")
    test.add_argument("--gold", type=Path, required=True)
    test.add_argument("--batch-id", required=True)
    test.add_argument("--revision", type=int, required=True)
    test.add_argument("--max-false-accept", type=float)
    args = p.parse_args()
    if args.command == "freeze":
        gold = freeze(json.loads(line) for line in args.reviews.read_text().splitlines() if line)
        with args.output.open("xb") as out:
            out.write(results.encoded(gold))
        print(gold["digest"])
    else:
        asyncio.run(evaluate(args))
