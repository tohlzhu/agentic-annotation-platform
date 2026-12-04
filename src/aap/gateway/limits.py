"""Token-aware rate limiting and the spend budget gate."""

from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path

IMAGE_TOKEN_ESTIMATE = 300
DEFAULT_COMPLETION_ESTIMATE = 1024


def estimate_tokens(body: dict) -> int:
    """Rough upper bound of tokens a chat request consumes (text chars/3 + images + max output)."""
    chars, images = 0, 0
    for msg in body.get("messages", []):
        content = msg.get("content")
        if isinstance(content, str):
            chars += len(content)
        elif isinstance(content, list):
            for part in content:
                if part.get("type") == "image_url":
                    images += 1
                else:
                    chars += len(part.get("text", ""))
        for call in msg.get("tool_calls") or []:
            chars += len(call.get("function", {}).get("arguments", ""))
    chars += len(json.dumps(body.get("tools", [])))
    max_out = body.get("max_completion_tokens") or body.get("max_tokens") or DEFAULT_COMPLETION_ESTIMATE
    return chars // 3 + images * IMAGE_TOKEN_ESTIMATE + int(max_out)


class TokenBucket:
    """Per-minute bucket. Acquisition may overdraw on correction, which delays later callers."""

    def __init__(self, per_minute: int):
        self.capacity = float(per_minute)
        self.rate = per_minute / 60.0
        self.tokens = self.capacity
        self.updated = time.monotonic()

    def _refill(self) -> None:
        now = time.monotonic()
        self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
        self.updated = now

    async def acquire(self, n: float) -> None:
        n = min(n, self.capacity)
        while True:
            self._refill()
            if self.tokens >= n:
                self.tokens -= n
                return
            await asyncio.sleep(max((n - self.tokens) / self.rate, 0.01))

    def correct(self, delta: float) -> None:
        """Charge (positive) or refund (negative) the difference between estimate and actual usage."""
        self._refill()
        self.tokens = min(self.capacity, self.tokens - delta)


class BudgetExhausted(Exception):
    pass


class Budget:
    """Cumulative spend in USD, persisted so a restart does not reset the cap."""

    def __init__(self, limit_usd: float | None, state_file: str | None):
        self.limit = limit_usd
        self.state_file = Path(state_file) if state_file else None
        self.spent = 0.0
        self._last_flush = 0.0
        if self.state_file and self.state_file.exists():
            self.spent = float(json.loads(self.state_file.read_text()).get("spent_usd", 0.0))

    def check(self) -> None:
        if self.limit is not None and self.spent >= self.limit:
            raise BudgetExhausted(f"model budget exhausted: spent ${self.spent:.4f} of ${self.limit:.2f}")

    def add(self, usd: float) -> None:
        self.spent += usd
        if self.state_file and time.monotonic() - self._last_flush > 1.0:
            self.flush()

    def flush(self) -> None:
        if not self.state_file:
            return
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps({"spent_usd": self.spent, "limit_usd": self.limit}))
        os.replace(tmp, self.state_file)
        self._last_flush = time.monotonic()

    @property
    def remaining(self) -> float | None:
        return None if self.limit is None else max(self.limit - self.spent, 0.0)
