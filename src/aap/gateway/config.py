"""Gateway configuration: YAML with ${VAR} / ${VAR:-default} environment expansion."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field

_ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def expand_env(text: str) -> str:
    def repl(m: re.Match[str]) -> str:
        name, default = m.group(1), m.group(2)
        if name in os.environ:
            return os.environ[name]
        if default is not None:
            return default
        raise KeyError(f"environment variable {name} is referenced by the gateway config but not set")

    return _ENV_REF.sub(repl, text)


class Limits(BaseModel):
    tpm: int | None = None
    rpm: int | None = None
    max_concurrency: int = 64


class Price(BaseModel):
    """USD per million tokens."""

    input: float = 0.0
    cached_input: float = 0.0
    output: float = 0.0


class AliasConfig(BaseModel):
    backend: Literal["azure_foundry", "openai_compatible", "mock"]
    model: str
    base_url: str | None = None
    auth: Literal["entra", "api_key", "none"] = "none"
    api_key_env: str | None = None
    limits: Limits = Field(default_factory=Limits)
    price_per_mtok: Price = Field(default_factory=Price)
    timeout_s: float = 180.0
    mock: dict = Field(default_factory=dict)


class GatewayConfig(BaseModel):
    aliases: dict[str, AliasConfig]
    budget_usd: float | None = None
    state_file: str | None = None
    max_retries: int = 3
    entra_scope: str = "https://cognitiveservices.azure.com/.default"


def _expand_tree(node):
    if isinstance(node, str):
        return expand_env(node)
    if isinstance(node, dict):
        return {k: _expand_tree(v) for k, v in node.items()}
    if isinstance(node, list):
        return [_expand_tree(v) for v in node]
    return node


def load_config(path: str | Path) -> GatewayConfig:
    # Expand after parsing so references inside YAML comments are ignored.
    raw = _expand_tree(yaml.safe_load(Path(path).read_text()))
    if raw.get("budget_usd") in ("", None):
        raw["budget_usd"] = None
    if raw.get("state_file") == "":
        raw["state_file"] = None
    return GatewayConfig.model_validate(raw)
