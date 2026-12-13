from __future__ import annotations

import os
import unicodedata
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from watchdog.events import (
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
)

from maestral.core import (
    DeletedMetadata,
    FileMetadata,
    FolderMetadata,
    Metadata,
    WriteMode,
)
from maestral.exceptions import FolderConflictError, NotFoundError
from maestral.main import Maestral
from maestral.models import (
    ChangeType,
    IndexEntry,
    ItemType,
    SyncDirection,
    SyncEvent,
    SyncStatus,
)
from maestral.utils.path import content_hash, is_fs_case_sensitive, normalize


class _FakeRemote:
    """Minimal case-insensitive Dropbox client stub for offline collision tests."""

    def __init__(self) -> None:
        self.items: dict[str, Metadata] = {}
        self.contents: dict[str, bytes] = {}
        self.upload_calls: list[dict[str, Any]] = []
        self.move_calls: list[tuple[str, str]] = []
        self.remove_calls: list[tuple[str, str | None]] = []
        self._seq = 0

    def get_metadata(
        self, dbx_path: str, include_deleted: bool = False, **kwargs: Any
    ) -> Metadata | None:
        return self.items.get(normalize(dbx_path))

    def upload(
        self,
        local_path: str,
        dbx_path: str,
        *,
        autorename: bool = False,
        write_mode: WriteMode = WriteMode.Add,
        update_rev: str | None = None,
        sync_event: SyncEvent | None = None,
        **kwargs: Any,
    ) -> FileMetadata:
        try:
            data = Path(local_path).read_bytes()
        except FileNotFoundError as exc:
            raise NotFoundError("File not found", local_path=local_path) from exc
        self.upload_calls.append(
            {
                "dbx_path": dbx_path,
                "write_mode": write_mode,
                "update_rev": update_rev,
                "data": data,
            }
        )
        digest, _ = content_hash(local_path)
        assert digest is not None
        self._seq += 1
        now = datetime.now(tz=timezone.utc)
        norm_display = unicodedata.normalize("NFC", dbx_path)
        md = FileMetadata(
            name=Path(norm_display).name,
            path_lower=normalize(norm_display),
            path_display=norm_display,
            id=f"id:upload:{self._seq}",
            client_modified=now,
            server_modified=now,
            rev=f"rev_{self._seq}",
            size=len(data),
            symlink_target=None,
            shared=False,
            modified_by=None,
            is_downloadable=True,
            content_hash=digest,
        )
        self.items[md.path_lower] = md
        self.contents[md.path_lower] = data
        return md

    def make_dir(self, dbx_path: str, autorename: bool = False) -> FolderMetadata:
        key = normalize(dbx_path)
        if isinstance(self.items.get(key), FolderMetadata):
            raise FolderConflictError("Folder already exists", dbx_path=dbx_path)
        self._seq += 1
        norm_display = unicodedata.normalize("NFC", dbx_path)
        md = FolderMetadata(
            name=Path(norm_display).name,
            path_lower=normalize(norm_display),
            path_display=norm_display,
            id=f"id:dir:{self._seq}",
            shared=False,
        )
        self.items[md.path_lower] = md
        return md

    def move(
        self, dbx_path_from: str, dbx_path_to: str, autorename: bool = False
    ) -> Metadata:
        self.move_calls.append((dbx_path_from, dbx_path_to))
        src_key = normalize(dbx_path_from)
        src_md = self.items.pop(src_key, None)
        if not isinstance(src_md, FileMetadata):
            raise NotFoundError("Source not found", dbx_path=dbx_path_from)
        dst_display = unicodedata.normalize("NFC", dbx_path_to)
        dst_key = normalize(dst_display)
        moved = FileMetadata(
            name=Path(dst_display).name,
            path_lower=dst_key,
            path_display=dst_display,
            id=src_md.id,
            client_modified=src_md.client_modified,
            server_modified=src_md.server_modified,
            rev=src_md.rev,
            size=src_md.size,
            symlink_target=src_md.symlink_target,
            shared=src_md.shared,
            modified_by=src_md.modified_by,
            is_downloadable=src_md.is_downloadable,
            content_hash=src_md.content_hash,
        )
        self.items[dst_key] = moved
        if src_key in self.contents:
            self.contents[dst_key] = self.contents.pop(src_key)
        return moved

    def remove(self, dbx_path: str, parent_rev: str | None = None) -> Metadata:
        self.remove_calls.append((dbx_path, parent_rev))
        key = normalize(dbx_path)
        existing = self.items.pop(key, None)
        self.contents.pop(key, None)
        if existing is None:
            raise NotFoundError("Not found", dbx_path=dbx_path)
        return DeletedMetadata(
            name=existing.name,
            path_lower=existing.path_lower,
            path_display=existing.path_display,
        )


@dataclass
class _CollisionEnv:
    m: Maestral
    dbx: Path
    remote: _FakeRemote

    def seed_file(
        self,
        rel_path: str,
        content: bytes,
        *,
        rev: str = "rev_orig",
        dbx_id: str = "id:orig",
        last_sync: float = 1_000.0,
    ) -> Path:
        local_path = self.dbx / rel_path
        local_path.parent.mkdir(parents=True, exist_ok=True)
        local_path.write_bytes(content)
        os.utime(local_path, (last_sync, last_sync))
        digest, _ = content_hash(str(local_path))
        assert digest is not None

        dbx_path = "/" + rel_path.lstrip("/")
        dbx_lower = normalize(dbx_path)
        entry = IndexEntry(
            dbx_path_cased=dbx_path,
            dbx_path_lower=dbx_lower,
            dbx_id=dbx_id,
            item_type=ItemType.File,
            last_sync=last_sync,
            rev=rev,
            content_hash=digest,
            symlink_target=None,
        )
        with self.m.sync._database_access():
            self.m.sync._index_table.save(entry)

        md = FileMetadata(
            name=local_path.name,
            path_lower=dbx_lower,
            path_display=dbx_path,
            id=dbx_id,
            client_modified=datetime.fromtimestamp(last_sync, tz=timezone.utc),
            server_modified=datetime.fromtimestamp(last_sync, tz=timezone.utc),
            rev=rev,
            size=len(content),
            symlink_target=None,
            shared=False,
            modified_by=None,
            is_downloadable=True,
            content_hash=digest,
        )
        self.remote.items[dbx_lower] = md
        self.remote.contents[dbx_lower] = content
        return local_path

    def seed_folder(self, rel_path: str, *, dbx_id: str = "id:folder") -> Path:
        local_path = self.dbx / rel_path
        local_path.mkdir(parents=True, exist_ok=True)
        dbx_path = "/" + rel_path.lstrip("/")
        dbx_lower = normalize(dbx_path)
        entry = IndexEntry(
            dbx_path_cased=dbx_path,
            dbx_path_lower=dbx_lower,
            dbx_id=dbx_id,
            item_type=ItemType.Folder,
            last_sync=1_000.0,
            rev="folder",
            content_hash="folder",
            symlink_target=None,
        )
        with self.m.sync._database_access():
            self.m.sync._index_table.save(entry)
        self.remote.items[dbx_lower] = FolderMetadata(
            name=local_path.name,
            path_lower=dbx_lower,
            path_display=dbx_path,
            id=dbx_id,
            shared=False,
        )
        return local_path

    def apply_fs_events(self, fs_events: list[Any]) -> list[SyncEvent]:
        sync_events = self.m.sync._sync_events_from_fs_events(fs_events)
        return self.m.sync.apply_local_changes(sync_events)

    def flush_rescanned(self) -> list[SyncEvent]:
        queued = self.m.sync.fs_events.drain_queued_events()
        cleaned = self.m.sync._clean_local_events(queued)
        return self.apply_fs_events(cleaned)


@pytest.fixture
def env(m: Maestral, tmp_path: Path) -> Iterator[_CollisionEnv]:
    dbx = tmp_path / "Dropbox"
    dbx.mkdir()
    if not is_fs_case_sensitive(str(dbx)):
        pytest.skip("Requires a case-sensitive filesystem")

    m.sync.dropbox_path = str(dbx)
    m.sync.fs_events.enable()
    m.sync.local_cursor = 1_000.0
    remote = _FakeRemote()

    with (
        patch.object(m.sync.client, "get_metadata", side_effect=remote.get_metadata),
        patch.object(m.sync.client, "upload", side_effect=remote.upload),
        patch.object(m.sync.client, "make_dir", side_effect=remote.make_dir),
        patch.object(m.sync.client, "move", side_effect=remote.move),
        patch.object(m.sync.client, "remove", side_effect=remote.remove),
    ):
        yield _CollisionEnv(m=m, dbx=dbx, remote=remote)


def test_live_case_sibling_creation_preserves_indexed_and_preexisting_conflict(
    env: _CollisionEnv,
) -> None:
    orig = env.seed_file("report.txt", b"original report", rev="rev_orig")
    preexisting_cc = env.dbx / "Report (case conflict).txt"
    preexisting_cc.write_bytes(b"preexisting conflict copy")
    sibling = env.dbx / "Report.txt"
    sibling.write_bytes(b"new sibling content")

    sync_events = env.m.sync._sync_events_from_fs_events([FileCreatedEvent(str(sibling))])
    assert sync_events[0].change_type is ChangeType.Added
    results = env.m.sync.apply_local_changes(sync_events)

    assert env.remote.upload_calls == []
    assert results[0].status is SyncStatus.Conflict
    assert orig.read_bytes() == b"original report"
    assert preexisting_cc.read_bytes() == b"preexisting conflict copy"
    assert not sibling.exists()
    numbered_cc = env.dbx / "Report (case conflict 1).txt"
    assert numbered_cc.read_bytes() == b"new sibling content"

    followup = env.flush_rescanned()
    assert followup[0].status is SyncStatus.Done
    assert env.remote.upload_calls == [
        {
            "dbx_path": "/Report (case conflict 1).txt",
            "write_mode": WriteMode.Add,
            "update_rev": None,
            "data": b"new sibling content",
        }
    ]
    assert env.remote.contents["/report.txt"] == b"original report"
    orig_entry = env.m.sync.get_index_entry("/report.txt")
    assert orig_entry is not None
    assert orig_entry.dbx_path_cased == "/report.txt"
    assert orig_entry.rev == "rev_orig"


def test_direct_modified_event_on_unindexed_sibling_does_not_overwrite(
    env: _CollisionEnv,
) -> None:
    orig = env.seed_file("report.txt", b"original content", rev="rev_orig")
    sibling = env.dbx / "Report.txt"
    sibling.write_bytes(b"sibling overwrite attempt")
    digest, _ = content_hash(str(sibling))

    event = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        sync_time=1_010.0,
        dbx_path="/Report.txt",
        dbx_path_lower="/report.txt",
        local_path=str(sibling),
        content_hash=digest,
        change_type=ChangeType.Modified,
        status=SyncStatus.Queued,
        size=len(b"sibling overwrite attempt"),
        completed=0,
    )
    status = env.m.sync._on_local_file_modified(event)

    assert status is SyncStatus.Conflict
    assert env.remote.upload_calls == []
    assert orig.read_bytes() == b"original content"
    assert (env.dbx / "Report (case conflict).txt").read_bytes() == b"sibling overwrite attempt"


def test_editing_original_indexed_file_keeps_fast_path_and_sibling_intact(
    env: _CollisionEnv,
) -> None:
    orig = env.seed_file("report.txt", b"original content", rev="rev_orig")
    sibling = env.dbx / "Report.txt"
    sibling.write_bytes(b"unindexed sibling")
    orig.write_bytes(b"edited original")

    with patch("maestral.sync.get_existing_equivalent_paths") as mock_scan:
        results = env.apply_fs_events([FileModifiedEvent(str(orig))])

    mock_scan.assert_not_called()
    assert results[0].status is SyncStatus.Done
    assert orig.read_bytes() == b"edited original"
    assert sibling.read_bytes() == b"unindexed sibling"
    assert env.remote.upload_calls == [
        {
            "dbx_path": "/report.txt",
            "write_mode": WriteMode.Update,
            "update_rev": "rev_orig",
            "data": b"edited original",
        }
    ]

    # Processing the sibling's own event afterwards moves it aside cleanly.
    sibling_res = env.apply_fs_events([FileCreatedEvent(str(sibling))])
    env.flush_rescanned()
    assert sibling_res[0].status is SyncStatus.Conflict
    assert env.remote.contents["/report.txt"] == b"edited original"
    assert env.remote.contents["/report (case conflict).txt"] == b"unindexed sibling"


def test_case_only_rename_without_two_siblings_live_and_startup_scan(
    env: _CollisionEnv,
) -> None:
    # 1) Live case-only rename.
    orig = env.seed_file("report.txt", b"live content", rev="rev_orig")
    renamed = env.dbx / "Report.txt"
    orig.rename(renamed)

    results = env.apply_fs_events([FileMovedEvent(str(orig), str(renamed))])
    assert results[0].status is SyncStatus.Done
    assert env.remote.remove_calls == []
    assert env.remote.move_calls == [("/report.txt", "/Report.txt")]
    assert not (env.dbx / "Report (case conflict).txt").exists()
    entry = env.m.sync.get_index_entry("/report.txt")
    assert entry is not None
    assert entry.dbx_path_cased == "/Report.txt"

    # 2) Offline case-only rename via startup scan.
    offline_orig = env.seed_file("notes.txt", b"offline content", rev="rev_notes", dbx_id="id:notes")
    offline_renamed = env.dbx / "Notes.txt"
    offline_orig.rename(offline_renamed)

    env.m.sync.upload_local_changes_while_inactive()
    assert env.remote.remove_calls == [("/notes.txt", "rev_notes")]
    assert env.remote.upload_calls == [
        {
            "dbx_path": "/Notes.txt",
            "write_mode": WriteMode.Add,
            "update_rev": None,
            "data": b"offline content",
        }
    ]
    assert not (env.dbx / "Notes (case conflict).txt").exists()
    notes_entry = env.m.sync.get_index_entry("/notes.txt")
    assert notes_entry is not None
    assert notes_entry.dbx_path_cased == "/Notes.txt"


def test_deleting_unindexed_colliding_sibling_keeps_indexed_file(
    env: _CollisionEnv,
) -> None:
    orig = env.seed_file("report.txt", b"original report", rev="rev_orig")
    env.m.sync._pending_uploads.add("/report.txt")

    results = env.apply_fs_events([FileDeletedEvent(str(env.dbx / "Report.txt"))])

    assert results[0].status is SyncStatus.Skipped
    assert env.remote.remove_calls == []
    assert orig.read_bytes() == b"original report"
    assert env.m.sync.get_index_entry("/report.txt") is not None
    assert "/report.txt" in env.m.sync._pending_uploads


def test_startup_scan_with_offline_case_siblings_and_edited_original(
    env: _CollisionEnv,
) -> None:
    orig = env.seed_file("report.txt", b"original report", rev="rev_orig")
    orig.write_bytes(b"edited original offline")
    os.utime(orig, (1_500.0, 1_500.0))
    sibling = env.dbx / "Report.txt"
    sibling.write_bytes(b"offline sibling")
    os.utime(sibling, (1_500.0, 1_500.0))

    env.seed_folder("folder")
    orig_child = env.seed_file(
        "folder/a.txt", b"original child", rev="rev_child", dbx_id="id:child"
    )
    colliding_dir = env.dbx / "Folder"
    colliding_dir.mkdir()
    (colliding_dir / "a.txt").write_bytes(b"sibling folder child")

    env.m.sync.upload_local_changes_while_inactive()
    env.flush_rescanned()

    assert orig.read_bytes() == b"edited original offline"
    assert not sibling.exists()
    assert (env.dbx / "Report (case conflict).txt").read_bytes() == b"offline sibling"
    assert orig_child.read_bytes() == b"original child"
    assert not colliding_dir.exists()
    assert (env.dbx / "Folder (case conflict)" / "a.txt").read_bytes() == b"sibling folder child"

    assert env.remote.contents["/report.txt"] == b"edited original offline"
    assert env.remote.contents["/report (case conflict).txt"] == b"offline sibling"
    assert env.remote.contents["/folder/a.txt"] == b"original child"
    assert env.remote.contents["/folder (case conflict)/a.txt"] == b"sibling folder child"


def test_unicode_sibling_collision_live_and_startup_scan(env: _CollisionEnv) -> None:
    nfc_name = unicodedata.normalize("NFC", "café.txt")
    nfd_name = unicodedata.normalize("NFD", "café.txt")

    probe_nfc = env.dbx / nfc_name
    probe_nfd = env.dbx / nfd_name
    probe_nfc.write_bytes(b"probe")
    try:
        fd = os.open(probe_nfd, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        os.close(fd)
    except FileExistsError:
        pytest.skip("Filesystem normalizes NFC and NFD filenames")
    probe_nfc.unlink()
    probe_nfd.unlink()

    orig = env.seed_file(nfc_name, b"original nfc", rev="rev_nfc")
    nfd_path = env.dbx / nfd_name

    # 1) Live NFD sibling creation.
    nfd_path.write_bytes(b"live nfd sibling")
    results = env.apply_fs_events([FileCreatedEvent(str(nfd_path))])
    assert results[0].status is SyncStatus.Conflict
    assert env.remote.upload_calls == []
    assert orig.read_bytes() == b"original nfc"
    assert not nfd_path.exists()
    env.flush_rescanned()

    # 2) Startup scan detects an offline NFD sibling even with older mtime.
    nfd_path.write_bytes(b"offline nfd sibling")
    os.utime(nfd_path, (500.0, 500.0))
    env.m.sync.upload_local_changes_while_inactive()
    env.flush_rescanned()

    assert orig.read_bytes() == b"original nfc"
    assert not nfd_path.exists()
    assert (env.dbx / f"{Path(nfc_name).stem} (unicode conflict).txt").read_bytes() == b"live nfd sibling"
    assert (env.dbx / f"{Path(nfc_name).stem} (unicode conflict 1).txt").read_bytes() == b"offline nfd sibling"
    assert env.remote.contents[normalize("/" + nfc_name)] == b"original nfc"


def test_move_into_existing_sibling_rescans_both_paths(env: _CollisionEnv) -> None:
    original = env.seed_file("report.txt", b"original")
    other = env.seed_file("other.txt", b"new", rev="other", dbx_id="id:other")
    dest = other.rename(env.dbx / "Report.txt")

    env.apply_fs_events([FileMovedEvent(str(other), str(dest))])
    env.flush_rescanned()

    assert not env.remote.move_calls
    assert env.remote.remove_calls == [("/other.txt", "other")]
    assert original.read_bytes() == env.remote.contents["/report.txt"] == b"original"
    assert env.remote.contents["/report (case conflict).txt"] == b"new"
