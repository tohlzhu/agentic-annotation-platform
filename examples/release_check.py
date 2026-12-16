"""Validate MCP contracts and replay exported Temporal histories. Live probes are opt-in and billed."""

import argparse
import asyncio
import base64
import io
import json
import uuid
from pathlib import Path

from PIL import Image
from temporalio.client import WorkflowHistory
from temporalio.langgraph import LangGraphPlugin
from temporalio.worker import Replayer

from aap import cli, llm, recipes
from aap.agent.graph import GRAPH_NAME, build_graph
from aap.tools import client as tools
from aap.workflows import WORKFLOWS


async def probe(spec, batch, limit):
    model = await cli.deployment(spec)
    target = io.BytesIO()
    Image.new("RGB", (128, 128), "green").save(target, "PNG")
    url = "data:image/png;base64," + base64.b64encode(target.getvalue()).decode()
    messages = [
        {
            "role": "user",
            "content": [
                {"type": "text", "text": "What color? Reply with green."},
                {"type": "image_url", "image_url": {"url": url}},
            ],
        }
    ]
    tool = {
        "name": "probe",
        "parameters": {"type": "object", "properties": {"color": {"type": "string"}}, "required": ["color"]},
    }
    options = {"run_id": batch, "max_tokens": 256, "aap_limit": limit, "aap_batch": batch}
    msg, usage = await llm.chat(
        spec["model_alias"],
        messages,
        tools=[{"type": "function", "function": tool}],
        tool_choice={"type": "function", "function": {"name": "probe"}},
        aap_model=model,
        **options,
    )
    call = msg["tool_calls"][0]["function"]
    if (
        call["name"] != "probe"
        or json.loads(call["arguments"])["color"].lower() != "green"
        or usage.get("unknown")
    ):
        raise ValueError("Image/tool probe failed")
    messages[0]["content"][0]["text"] = 'Return JSON {"color":"green"} if the image is green.'
    msg, judge = await llm.chat(
        spec["judge_alias"], messages, response_format={"type": "json_object"}, **options
    )
    if json.loads(msg["content"])["color"].lower() != "green" or judge.get("unknown"):
        raise ValueError("Judge probe failed")
    print("Probe passed", model, sum(x["_details"].get("cost_usd", 0) for x in (usage, judge)))


async def main(args):
    loaded = recipes.load_all()
    if not loaded:
        raise ValueError("No enabled recipes")
    batch = "probe-" + uuid.uuid4().hex
    pairs = set()
    for rv, spec in loaded.items():
        contract = await asyncio.wait_for(tools.specs(spec["tools"]), 20)
        if {fn["function"]["name"] for fn in contract} != set(spec["tools"]):
            raise ValueError(f"Missing tools for {rv}")
        print("Ready", rv, spec["digest"])
        pair = (spec["model_alias"], spec["judge_alias"])
        if args.live_budget and pair not in pairs:
            await probe(spec, batch, args.live_budget)
            pairs.add(pair)

    async def histories():
        for path in sorted(args.histories.glob("*.json")):
            if path.name != "retries.json":
                yield WorkflowHistory.from_json(path.stem, json.loads(path.read_bytes()))

    replay = Replayer(workflows=WORKFLOWS, plugins=[LangGraphPlugin(graphs={GRAPH_NAME: build_graph()})])
    n = 0
    async with replay.workflow_replay_iterator(histories()) as stream:
        async for result in stream:
            if result.replay_failure:
                raise result.replay_failure
            n += 1
    if not n:
        raise ValueError("No replay histories found")
    print("Replayed histories", n)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("histories", type=Path)
    parser.add_argument("--live-budget", type=float, help="Also send a synthetic image to each alias pair")
    args = parser.parse_args()
    if args.live_budget is not None and not 0 < args.live_budget <= 300:
        parser.error("Provide a positive probe budget up to $300")
    asyncio.run(main(args))
