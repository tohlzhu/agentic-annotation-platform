"""Regressions from the independent review (V01-V10)."""

import asyncio
import json

import pytest
from conftest import RECIPES_DIR

from aap import activities, evaluator, recipes, results, storage
from aap.bag.index import bag_uri, build_index
from aap.bag.mcapio import BagWriter
from aap.tools import bagtools


@pytest.fixture
def plan(tmp_path, monkeypatch):
    monkeypatch.setenv("AAP_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("AAP_ICEBERG_CATALOG_URI", f"sqlite:///{tmp_path}/catalog.db")
    monkeypatch.delenv("AAP_PG_DSN", raising=False)
    rv = recipes.load(RECIPES_DIR / "scene-event-tagging")["recipe_version"]
    recipes.load_all(str(RECIPES_DIR))
    manifest = tmp_path / "manifest"
    manifest.write_text("first\nsecond\nfirst\n")
    return {"batch_id": "delivery", "recipe_version": rv, "manifest_uri": str(manifest), "shard_size": 2}


async def test_plan_freezes_version_and_members(plan):
    old = await activities.plan_shards(plan)
    assert old["n_tasks"] == 2
    assert (await activities.plan_shards(plan)) == old
    storage.write_bytes(plan["manifest_uri"], b"second\n")
    with pytest.raises(ValueError):
        await activities.plan_shards(plan)
    with pytest.raises(ValueError):
        await results.export_batch("delivery", "other")
    storage.write_bytes(plan["manifest_uri"], b"")
    with pytest.raises(ValueError):
        await activities.plan_shards({**plan, "batch_id": "empty"})


async def test_stale_commit_and_concurrent_reviews(plan):
    rv = plan["recipe_version"]
    record = {
        "status": "needs_review",
        "task_id": "first",
        "recipe_version": rv,
        "run_id": "1",
        "bag_id": "first",
    }
    await results.commit(record)

    async def change(accept):
        return await results.apply_review(
            "first", rv, {"accept": accept, "note": "checked"}, expected_revision=1, operation_id=str(accept)
        )

    decision = await asyncio.gather(change(True), change(False), return_exceptions=True)
    assert sum(isinstance(d, ValueError) for d in decision) == 1
    winner = isinstance(decision[0], dict)
    await change(winner)
    await results.commit(record)
    current = json.loads(storage.read_bytes(results.result_uri(rv, "first")))
    assert current["revision"] == 2 and current["review"]["accept"] is winner
    assert (await results.current(rv, "first")) == current


def test_evidence_column_time_and_window(plan):
    ref = {"source": "signal", "t_s": 8, "end_s": 10}
    ann = {"events": [{"type": "hard_brake", "start_s": 8, "end_s": 10, "evidence": [ref]}]}
    proof = [{"kind": "signal", "signals": ["yaw_rate_dps"], "window_s": [0, 11]}]
    spec = recipes.get(plan["recipe_version"])
    assert evaluator.check_evidence(ann, proof, spec)
    proof[0]["signals"] = ["accel_long_mps2"]
    assert not evaluator.check_evidence(ann, proof, spec)
    ref.update(t_s=0, end_s=3)
    assert evaluator.check_evidence(ann, proof, spec)
    ref.pop("end_s")
    assert evaluator.check_evidence(ann, proof, spec)
    assert evaluator.check_evidence({}, [], spec)


def test_gap_and_refresh(plan):
    for end in [11, 13]:
        with storage.open_uri(bag_uri("hole"), "wb") as f:
            w = BagWriter(f)
            for sec in (0, 1, 10, end):
                w.state(sec * 10**9, {"speed_mps": sec})
            w.finish()
        build_index("hole")
        assert bagtools.manifest("hole")["duration_s"] == end
        gap = bagtools.get_vehicle_signals("hole", ["speed_mps"], 3, 8)
        assert gap["stats"]["speed_mps"]["mean"] is None


async def test_shared_revision_and_old_publication_stay_reproducible(plan):
    rv = plan["recipe_version"]
    storage.write_bytes(plan["manifest_uri"], b"first\n")
    for batch in ("owner", "subscriber"):
        await activities.freeze({**plan, "batch_id": batch})
    data = {
        "task_id": "first",
        "bag_id": "first",
        "batch_id": "owner",
        "status": "accepted",
        "recipe_version": rv,
        "usage": {},
        "annotation": {"scene": {"weather": "clear"}},
        "finished_at": "2026-01-01T00:00:00+00:00",
        "attempts": 1,
        "steps": 1,
        "images": 0,
        "tool_log": [],
        "elapsed_s": 1,
        "source": {"clip_id": "first"},
    }
    await results.commit(data)
    for batch in ("owner", "subscriber"):
        first = await results.export_batch(batch, rv)
        assert first["accepted_automatic"] == 1
        assert first["reused"] == int(batch == "subscriber")
        await results.publish(batch, 1, "publisher")
    await results.apply_review(
        "first",
        rv,
        {"accept": True, "note": "correct weather"},
        annotation={"scene": {"weather": "rain"}},
        expected_revision=1,
        operation_id="op",
    )
    for batch in ("owner", "subscriber"):
        with pytest.raises(ValueError, match="New result"):
            await results.publish(batch, 1, "publisher")
        old = results.receipt(batch, 1)
        new = await results.export_batch(batch, rv)
        assert new["revision"] == 2 and new["accepted_manual"] == 1
        assert new["snapshot_id"] != old["snapshot_id"]
        assert results.read_json(results.batch_prefix(batch) + "/publication.json")["revision"] == 1
        for receipt, weather in [(old, "clear"), (new, "rain")]:
            rows = [r async for group in results.snapshot_records(batch, receipt) for r in group]
            assert rows[0]["annotation"]["scene"]["weather"] == weather
        await results.publish(batch, 2, "publisher")
        await results.publish(batch, 2, "publisher", withdraw=True)
        assert not results.read_json(results.batch_prefix(batch) + "/publication.json")["active"]
