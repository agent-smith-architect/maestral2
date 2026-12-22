"""Shared helpers for safety hardening offline tests."""

from __future__ import annotations

import os

import pytest

from maestral.models import (
    IndexEntry,
    ItemType,
)
from maestral.utils.hashing import DropboxContentHasher


def _kernel_leases_available() -> bool:
    import tempfile

    import maestral.sync as _ms

    if _ms.fcntl is None or _ms._F_SETLEASE is None or _ms._F_RDLCK is None:
        return False
    fd = -1
    tmp_path = ""
    try:
        fd, tmp_path = tempfile.mkstemp(prefix="maestral_lease_probe_")
        os.close(fd)
        fd = os.open(tmp_path, os.O_RDONLY)
        _ms.fcntl.fcntl(fd, _ms._F_SETLEASE, _ms._F_RDLCK)
        if _ms._F_UNLCK is not None:
            try:
                _ms.fcntl.fcntl(fd, _ms._F_SETLEASE, _ms._F_UNLCK)
            except OSError:
                pass
        return True
    except OSError:
        return False
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


def _require_kernel_leases() -> None:
    if not _kernel_leases_available():
        pytest.skip("Requires Linux F_SETLEASE kernel read-lease support")


def _make_index_entry(
    path: str,
    *,
    rev: str = "123",
    item_type: ItemType = ItemType.File,
    last_sync: float = 100.0,
    dbx_id: str | None = None,
    content_hash_val: str | None = None,
) -> IndexEntry:
    return IndexEntry(
        dbx_path_lower=path.lower(),
        dbx_path_cased=path,
        dbx_id=dbx_id or f"id:{path}",
        item_type=item_type,
        last_sync=last_sync,
        rev=rev if item_type is ItemType.File else "folder",
        content_hash=(
            content_hash_val
            if content_hash_val is not None
            else ("abc" if item_type is ItemType.File else "folder")
        ),
        symlink_target=None,
    )


def _r10_hash_bytes(data: bytes) -> str:
    h = DropboxContentHasher()
    h.update(data)
    return h.hexdigest()
