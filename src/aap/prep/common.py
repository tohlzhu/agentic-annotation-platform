"""Helpers shared by converters: time-ordered writing of heterogeneous streams."""

from __future__ import annotations

import heapq
import io
from collections.abc import Callable, Iterable, Iterator

from PIL import Image

from aap.bag.mcapio import BagWriter

Event = tuple[int, Callable[[BagWriter], None]]


def write_ordered(writer: BagWriter, streams: Iterable[Iterator[Event]]) -> int:
    """Merge per-stream iterators (each already sorted by time) and write events in log-time order."""
    n = 0
    for _t, write in heapq.merge(*streams, key=lambda e: e[0]):
        write(writer)
        n += 1
    return n


def to_jpeg(im: Image.Image, quality: int = 90) -> bytes:
    out = io.BytesIO()
    im.convert("RGB").save(out, "JPEG", quality=quality)
    return out.getvalue()
