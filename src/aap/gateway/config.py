"""Gateway configuration: YAML with ${VAR} / ${VAR:-default} environment expansion."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field, model_validator

_ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def expand_env(text: str) -> str:
    """Shell semantics: ${VAR:-default} uses the default when VAR is unset or empty; ${VAR} must be set."""
    def repl(m: re.Match[str]) -> str:
        name, default = m.group(1), m.group(2)
        value = os.environ.get(name)
        if default is not None:
            return value or default
        if value is None:
            raise KeyError(f"environment variable {name} is referenced by the gateway config but not set")
        return value

    return _ENV_REF.sub(repl, text)


class Limits(BaseModel):
    tpm: int | None = Field(default=None, gt=0)
    rpm: int | None = Field(default=None, gt=0)
    max_concurrency: int = Field(default=64, ge=1)


class Price(BaseModel):
    """USD per million tokens."""

    input: float = Field(default=0.0, ge=0)
    cached_input: float = Field(default=0.0, ge=0)
    output: float = Field(default=0.0, ge=0)


class AliasConfig(BaseModel):
    # azure_foundry and openai_compatible take the same code path (OpenAI Chat Completions); the label
    # documents the upstream, and `auth` decides how the gateway authenticates to it.
    backend: Literal["azure_foundry", "openai_compatible", "mock"]
    model: str
    base_url: str | None = None
    auth: Literal["entra", "api_key", "none"] = "none"
    api_key_env: str | None = None
    limits: Limits = Field(default_factory=Limits)
    price_per_mtok: Price = Field(default_factory=Price)
    timeout_s: float = Field(default=180.0, gt=0)
    mock: dict = Field(default_factory=dict)

    @model_validator(mode="after")
    def _check(self) -> AliasConfig:
        if self.backend != "mock" and not self.base_url:
            raise ValueError(f"backend {self.backend} requires base_url")
        if self.auth == "api_key" and not self.api_key_env:
            raise ValueError("auth api_key requires api_key_env")
        return self


class GatewayConfig(BaseModel):
    aliases: dict[str, AliasConfig]
    budget_usd: float | None = Field(default=None, ge=0)
    state_file: str | None = None
    max_retries: int = Field(default=3, ge=0)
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
