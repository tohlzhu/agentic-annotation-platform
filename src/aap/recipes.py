"""Annotation recipes: versioned agent definitions (prompt, tools, budget, output schema, acceptance rules).

A recipe is a directory with recipe.yaml plus the schema and prompt files it names. Its version is
`<version>+<first 8 hex chars of sha256 over the three files>`. Workers load every recipe under
AAP_RECIPES_DIR at start-up (load_all), and workflows carry only the version string, so workflow
code reads recipes from memory and stays deterministic.

The schema is the recipe's own; the platform relies only on these conventions:
- an object with an `evidence` list is a claim. Its refs are {source: frame|bev|signal, t_s, camera
  (frame), end_s (signal)}; the evaluator checks them (L1) and shows the cited images to the judge (L3);
- a claim with a numeric `confidence` is subject to acceptance.min_confidence;
- an object with `start_s`/`end_s` must lie inside the bag; a timed claim's `type` selects its L2 rule.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterator
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator
from temporalio.exceptions import ApplicationError

_registry: dict[str, dict] = {}


def load(path: str | Path) -> dict:
    path = Path(path)
    raw = (path / "recipe.yaml").read_bytes()
    spec = yaml.safe_load(raw)
    schema_raw = (path / spec["output_schema"]).read_bytes()
    prompt_raw = (path / spec["prompt"]).read_bytes()
    digest = hashlib.sha256(raw + b"\0" + schema_raw + b"\0" + prompt_raw).hexdigest()[:8]
    return {**spec, "recipe_version": f"{spec['version']}+{digest}", "schema": json.loads(schema_raw),
            "prompt": prompt_raw.decode()}


def load_all(root: str | None = None) -> dict[str, dict]:
    root = root or os.environ.get("AAP_RECIPES_DIR", "recipes")
    for entry in sorted(Path(root).iterdir()):
        if (entry / "recipe.yaml").exists():
            recipe = load(entry)
            _registry[recipe["recipe_version"]] = recipe
    return dict(_registry)


def get(recipe_version: str) -> dict:
    try:
        return _registry[recipe_version]
    except KeyError:
        raise ApplicationError(f"recipe {recipe_version!r} is not loaded on this worker; deploy it to every worker",
                               type="RecipeNotFound", non_retryable=True) from None


def _objects(node: object, path: str = "") -> Iterator[tuple[str, dict]]:
    if isinstance(node, dict):
        yield path or "<root>", node
        items = node.items()
    elif isinstance(node, list):
        items = enumerate(node)
    else:
        return
    for k, v in items:
        yield from _objects(v, f"{path}/{k}" if path else str(k))


def claims(annotation: object) -> list[tuple[str, dict]]:
    """Every object with an `evidence` list, with its path (`scene`, `events/0`)."""
    return [(p, o) for p, o in _objects(annotation) if isinstance(o.get("evidence"), list)]


def validate_annotation(recipe: dict, annotation: object, duration_s: float) -> list[str]:
    """Schema errors plus the checks JSON schema can't express (times inside the bag)."""
    errors = [f"{'/'.join(map(str, e.absolute_path)) or '<root>'}: {e.message}"
              for e in Draft202012Validator(recipe["schema"]).iter_errors(annotation)]
    if errors:
        return errors
    for path, o in _objects(annotation):
        if "start_s" in o and "end_s" in o:
            start, end = o["start_s"], o["end_s"]
            if not (isinstance(start, (int, float)) and isinstance(end, (int, float))
                    and start <= end <= duration_s + 0.5):
                errors.append(f"{path}: need start_s <= end_s <= {duration_s} (bag duration)")
    return errors
