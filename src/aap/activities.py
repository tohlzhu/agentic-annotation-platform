"""Temporal activities outside the agent graph: batch planning, evaluation, commit and export."""

from __future__ import annotations

import asyncio
import json

from temporalio import activity

from aap import budget, evaluator, llm, recipes, results, storage


async def freeze(inp: dict) -> dict:
    """Durable idempotency independent of Temporal's history retention."""
    import os

    from aap import candidates

    batch, rv = inp["batch_id"], inp["recipe_version"]
    prefix = results.batch_prefix(batch)
    if inp.get("frozen"):
        plan = results.batch_plan(batch)
        if plan["submission_digest"] != inp["frozen"] or plan["recipe_version"] != rv:
            raise ValueError("Frozen plan conflict")
        return plan
    spec = recipes.get(rv)
    config = {"recipe_version":rv, "recipe_digest":spec["digest"],
              "model_version":inp.get("model_version") or os.getenv("AAP_MODEL_VERSION",spec["model_alias"]),
              "tools_version":os.getenv("AAP_TOOLS_VERSION","mcp-v2"), "project":inp.get("project","default"),
              "versioned":inp.get("versioned",False), "strict":inp.get("strict",False),
              "budget":inp.get("budget")}
    config["judge_version"]=inp.get("judge_version")
    raw = await asyncio.to_thread(storage.read_bytes, inp["manifest_uri"])
    lines = [(i,x.strip()) for i,x in enumerate(raw.decode().splitlines(),1)
             if x.strip() and not x.lstrip().startswith("#")]
    if not lines:
        raise ValueError("Empty manifest")
    size = inp["shard_size"]
    parameters = {k:inp[k] for k in ("shard_size","bag_window","shard_concurrency","shards_per_run",
                  "review_wait_s","export","actor","fault","policy","submission_key","hold") if k in inp}
    key = results.digest([config,parameters,lines])
    async with results.locked(prefix):
        saved = results.read_json(prefix+"/plan.json")
        if saved:
            if saved.get("submission_digest") != key:
                raise ValueError("Batch already bound to different input or options")
            # The logical name can move to another source between two submissions.
            for index in range(saved["n_shards"]):
                members = results.read_json(results.shard_uri(saved["shard_prefix"],index))
                if results.digest(members)!=saved["shard_hashes"][index]:
                    raise ValueError("Shard digest mismatch")
                for member in members:
                    source = member["source"]
                    if source:
                        from aap.bag.index import index_uri
                        current=results.read_json(index_uri(source["bag_id"], "manifest.json"),{})
                        if current.get("checksum")!=source.get("checksum"):
                            raise ValueError("Source changed. Choose a new batch ID")
            return saved
        resolved, rows, clip_keys = {}, {}, {}
        for number,line in lines:
            if line not in resolved:
                item = json.loads(line) if line.startswith("{") else {}
                if "start_ns" in item or "end_ns" in item:
                    key_parts=[item.get(k) for k in ("bag_id","start_ns","end_ns")]
                    async with results.locked("clip/"+results.digest(key_parts)):
                        resolved[line] = await asyncio.to_thread(candidates.resolve,line,config)
                else:
                    resolved[line] = await asyncio.to_thread(candidates.resolve,line,config)
            member = resolved[line]
            if line.startswith("{"):
                source=member["source"]
                clip_key=(source.get("dataset"),source.get("snapshot"),source["bag_id"],source["clip_id"],source.get("replica"))
                if clip_keys.setdefault(clip_key,member["task_id"])!=member["task_id"]:
                    raise ValueError("Use a unique clip_id for every observation window")
            row = rows.setdefault(member["task_id"], {**member,"lines":[]})
            if member["source_key"] != row["source_key"]:
                raise ValueError("Ambiguous task identity")
            row["lines"].append(number)
        members = list(rows.values())
        if inp.get("fault"):
            members[-1]["fault"] = "missing_index"
        for member in members:
            if member["source"].get("clip_id") in inp.get("hold", []):
                member["hold"] = True   # stop before the first model turn and wait for a person
        frozen = results.digest(members)
        shard_prefix = prefix+"/"+frozen
        hashes = []
        for i in range(0,len(members),size):
            group = members[i:i+size]
            uri = results.shard_uri(shard_prefix,i//size)
            hashes.append(results.digest(group))
            await asyncio.to_thread(storage.write_bytes,uri,results.encoded(group))
        plan = {**config,"batch_id":batch,"n_tasks":len(rows),"input_rows":len(lines),
                "n_shards": len(hashes),"shard_prefix":shard_prefix,"shard_hashes":hashes,
                "manifest_uri":inp["manifest_uri"],"shard_size":size,"parameters":parameters,
                "submission_digest":key,"digest":frozen,"recipe":spec}
        storage.write_bytes(prefix+"/input.txt",raw)
        storage.write_bytes(prefix+"/plan.json",results.encoded(plan))
        return plan


@activity.defn
async def plan_shards(inp: dict) -> dict:
    plan = await freeze(inp)
    return {k:v for k,v in plan.items() if k != "shard_hashes"}


@activity.defn
async def load_shard(target: str) -> list:
    data = await asyncio.to_thread(storage.read_bytes,target)
    if not data.startswith(b"["):
        return storage.read_lines(target)
    group = json.loads(data)
    config = member_config(target)
    index = int(target.rsplit("-",1)[-1].split(".")[0])
    if results.digest(group) != config["shard_hashes"][index]:
        raise ValueError("Shard digest mismatch")
    records = {r["task_id"]: r for r in await results.records_for(config["recipe_version"], group)}
    for member in group:
        r = records.get(member["task_id"])
        if r and r["status"] != "failed":
            member["reusable"] = True
    return group


def member_config(target):
    return results.read_json(target.rsplit("/",2)[0]+"/plan.json")


@activity.defn
async def await_result(inp: dict) -> str:
    client = activity.client()
    handle = client.get_workflow_handle(inp["workflow_id"])
    status = (await handle.describe()).status
    if status and status.name != "RUNNING":
        record = await results.current(inp["recipe_version"], inp["task_id"])
        if not record or record.get("source_key") != inp.get("source_key"):
            raise ValueError("Owner closed without a matching result")
        await budget.settle(inp["batch_id"], inp["task_id"], 0)   # the owner's batch paid for it
        return "failed" if record["status"] == "failed" else "already_done"
    return "waiting"


@activity.defn
async def evaluate_annotation(inp: dict) -> dict:
    info = activity.info()
    evaluation = evaluator.evaluate(inp.get("recipe") or recipes.get(inp["recipe_version"]), inp["task_id"], inp["bag_id"],
                                    inp["annotation"], inp["evidence"], inp["attempt"],
                                    run_id=f"{info.workflow_id}/{info.workflow_run_id}",
                                    source=inp.get("source"), judge_model=inp.get("judge_version"))
    return await llm.heartbeat_while(evaluation)


@activity.defn
async def reserve_budget(inp: dict) -> str:
    plan = await asyncio.to_thread(results.batch_plan, inp["batch_id"])
    return await budget.reserve(inp["batch_id"], inp["task_id"], llm.task_ceiling(plan["recipe"]), inp["limit"])


@activity.defn
async def commit_result(record: dict) -> dict:
    if record.get("review",None) and record["status"]=="accepted" and record.get("recipe"):
        record["evidence_ids"]=evaluator.evidence_ids(record["recipe"],record["annotation"],record["evidence"])
    record.update(await asyncio.to_thread(llm.close_run, record["trace_id"]))
    out = await results.commit(record)
    if record["batch_id"]:
        await budget.settle(record["batch_id"], record["task_id"], results.cost(record))
    await asyncio.to_thread(llm.close_run, record["trace_id"], delete=True)
    return out


@activity.defn
async def export_batch(inp: dict) -> dict:
    delivery = await llm.heartbeat_while(results.export_batch(inp["batch_id"],inp["recipe_version"]))
    plan = results.batch_plan(inp["batch_id"])
    if delivery["ready"] and plan["parameters"].get("policy") == "automatic":
        await results.publish(inp["batch_id"],delivery["revision"],plan["parameters"]["actor"])
    return delivery


@activity.defn
async def validate_decision(record: dict) -> dict:
    """{"errors", "evidence"}: evidence is what the reviewer cites beyond the agent's own."""
    extra = await asyncio.to_thread(evaluator.cited_beyond, record["recipe"], record)
    candidate = {**record, "evidence": [*record["evidence"], *extra]}
    return {"errors": await asyncio.to_thread(evaluator.validate_review, record["recipe"], candidate), "evidence": extra}


EVAL_ACTIVITIES = [evaluate_annotation]
IO_ACTIVITIES = [await_result, plan_shards, load_shard, reserve_budget, validate_decision, commit_result, export_batch]
