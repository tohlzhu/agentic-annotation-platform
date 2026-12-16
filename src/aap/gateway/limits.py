"""Token-aware rate limiting and the spend budget gate."""

from __future__ import annotations

import asyncio
import fcntl
import json
import math
import os
import time
from contextlib import contextmanager
from pathlib import Path

IMAGE_TOKEN_ESTIMATE = 300
DEFAULT_COMPLETION_ESTIMATE = 1024


def estimate_split(body: dict) -> tuple[int, int]:
    """Rough upper bound of (input, output) tokens of a chat request: text chars/3 + images, max output."""
    chars, images = 0, 0
    for msg in body.get("messages") or []:
        if not isinstance(msg, dict):
            continue
        content = msg.get("content")
        if isinstance(content, str):
            chars += len(content)
        elif isinstance(content, list):
            for part in content:
                if not isinstance(part, dict):
                    continue
                if part.get("type") == "image_url":
                    images += 1
                else:
                    chars += len(part.get("text") or "")
        for call in msg.get("tool_calls") or []:
            chars += len((call.get("function") or {}).get("arguments") or "")
    chars += len(json.dumps(body.get("tools") or []))
    max_out = next((body[k] for k in ("max_completion_tokens", "max_tokens") if body.get(k) is not None),
                   DEFAULT_COMPLETION_ESTIMATE)
    return chars // 3 + images * IMAGE_TOKEN_ESTIMATE, int(max_out)


def estimate_tokens(body: dict) -> int:
    return sum(estimate_split(body))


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
    """Serialize reservations on the shared state volume. Interrupted requests stay reserved."""

    def __init__(self, limit_usd: float | None, state_file: str | None):
        self.limit = limit_usd
        self.state_file = Path(state_file) if state_file else None
        self.spent = 0.0
        self.pending = {}
        self.overruns = 0
        self._read()

    @property
    def reserved(self):
        return sum(self.pending.values())

    def _read(self):
        if self.state_file and self.state_file.exists():
            state = json.loads(self.state_file.read_text())
            self.spent = float(state["spent_usd"])
            self.pending = state.get("pending", {})
            self.overruns = state.get("overruns",0)

    @contextmanager
    def _locked(self):
        if not self.state_file:
            yield
            return
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        with self.state_file.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self._read()
            yield
            tmp = self.state_file.with_suffix(".tmp")
            tmp.write_text(json.dumps({"spent_usd":self.spent,"pending":self.pending,
                                       "limit_usd":self.limit,"overruns":self.overruns}))
            os.replace(tmp,self.state_file)

    def reserve(self, usd: float, request_id: str):
        with self._locked():
            if request_id in self.pending:
                raise BudgetExhausted("Prior request still awaiting settlement")
            if self.limit is not None and self.spent + self.reserved + usd > self.limit:
                raise BudgetExhausted("Insufficient budget including pending reservations")
            self.pending[request_id] = usd

    def settle(self, request_id: str, usd: float):
        if not math.isfinite(usd) or usd < 0:
            raise ValueError("Invalid settlement")
        with self._locked():
            estimate = self.pending.pop(request_id)
            self.overruns += int(usd > estimate + 1e-10)
            self.spent += usd

    def flush(self):
        self._read()

    @property
    def remaining(self) -> float | None:
        return None if self.limit is None else max(self.limit - self.spent - self.reserved, 0.0)
