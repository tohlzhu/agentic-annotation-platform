"""Object-store access through fsspec: local paths, or az:// (Azure Blob / ADLS via Entra ID)."""

from __future__ import annotations

import os
import re
import uuid

import fsspec
from fsspec.implementations.local import LocalFileSystem

_AZURE_SCHEMES = ("az://", "abfs://", "abfss://")
_ID = re.compile(r"[A-Za-z0-9._~+-]+")


def data_root() -> str:
    return os.environ.get("AAP_DATA_ROOT", "./data").rstrip("/")


def uri(*parts: str) -> str:
    """Join a path under AAP_DATA_ROOT, e.g. uri('bags', 'x.mcap')."""
    return "/".join([data_root(), *(p.strip("/") for p in parts)])


def check_id(value: str, what: str = "id") -> str:
    """Bag, task, batch and recipe ids become path segments; reject anything that could leave its directory."""
    if not isinstance(value, str) or not _ID.fullmatch(value) or value in (".", ".."):
        raise ValueError(f"invalid {what} {value!r}: use letters, digits and . _ ~ + - only")
    return value


def fs_and_path(target: str) -> tuple[fsspec.AbstractFileSystem, str]:
    opts = {}
    if target.startswith(_AZURE_SCHEMES):
        # No key or SAS: adlfs falls back to DefaultAzureCredential (workload identity, az login).
        opts = {"account_name": os.environ["AZURE_STORAGE_ACCOUNT_NAME"], "anon": False}
    fs, path = fsspec.core.url_to_fs(target, **opts)
    return fs, path


def open_uri(target: str, mode: str = "rb", **kwargs):
    fs, path = fs_and_path(target)
    if "w" in mode:
        parent = path.rsplit("/", 1)[0]
        if parent and parent != path:
            fs.makedirs(parent, exist_ok=True)
    return fs.open(path, mode, **kwargs)


def read_bytes(target: str) -> bytes:
    with open_uri(target, "rb") as f:
        return f.read()


def write_bytes(target: str, data: bytes) -> None:
    """Concurrent readers never see a partial object: blobs commit on close, local files are renamed in."""
    fs, path = fs_and_path(target)
    if not isinstance(fs, LocalFileSystem):
        with open_uri(target, "wb") as f:
            f.write(data)
        return
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = f"{path}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise


def read_lines(target: str) -> list[str]:
    """Non-empty lines that are not `#` comments, stripped (manifests: one id per line)."""
    lines = read_bytes(target).decode().splitlines()
    return [x.strip() for x in lines if x.strip() and not x.lstrip().startswith("#")]


def exists(target: str) -> bool:
    fs, path = fs_and_path(target)
    return fs.exists(path)


def listdir(target: str) -> list[str]:
    fs, path = fs_and_path(target)
    if not fs.exists(path):
        return []
    return sorted(p.rsplit("/", 1)[-1] for p in fs.ls(path, detail=False))
