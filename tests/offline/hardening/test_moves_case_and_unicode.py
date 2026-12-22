"""Hardening tests for moves, case changes, Unicode normalization, siblings, and conflicts."""

from __future__ import annotations

import errno
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest
from watchdog.events import (
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
)

from maestral import core
from maestral.core import FileMetadata
from maestral.exceptions import (
    SyncError,
)
from maestral.models import (
    ChangeType,
    IndexEntry,
    ItemType,
    SyncDirection,
    SyncEvent,
    SyncStatus,
)
from maestral.sync import SyncEngine
from maestral.utils.path import content_hash, move

from ._helpers import (
    _make_index_entry,
    _r10_hash_bytes,
)


def test_move_of_unindexed_sibling_preserves_original(sync: SyncEngine) -> None:
    root = Path(sync.dropbox_path)
    original = root / "report.txt"
    sibling = root / "Report.txt"
    original.write_bytes(b"original")
    if sibling.exists():
        pytest.skip("Two case variants require a case-sensitive filesystem")
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/report.txt"))
    sibling.write_bytes(b"new sibling")
    renamed = sibling.rename(root / "unique.txt")
    event = SyncEvent.from_file_system_event(FileMovedEvent(str(sibling), str(renamed)), sync)
    with (
        patch.object(sync.client, "remove") as remove,
        patch.object(sync.client, "move") as move,
        patch.object(sync, "rescan") as rescan,
    ):
        assert sync._on_local_moved(event) is SyncStatus.Skipped
        remove.assert_not_called()
        move.assert_not_called()
        rescan.assert_called_once_with(str(renamed))
    assert original.read_bytes() == b"original" and renamed.read_bytes() == b"new sibling"


def test_unicode_only_and_case_only_moves_do_not_delete_source(
    sync: SyncEngine,
) -> None:
    src_nfc = os.path.join(sync.dropbox_path, "caf\u00e9.txt")
    dst_nfd = os.path.join(sync.dropbox_path, "cafe\u0301.txt")
    Path(dst_nfd).write_text("hi", encoding="utf-8")

    with sync._database_access():
        sync._index_table.update(_make_index_entry("/caf\u00e9.txt", rev="r1"))

    sync.client.remove = Mock()  # type: ignore[method-assign]
    sync.client.move = Mock()  # type: ignore[method-assign]

    ev_unicode = SyncEvent.from_file_system_event(
        FileMovedEvent(src_nfc, dst_nfd), sync
    )
    assert sync._on_local_moved(ev_unicode) is SyncStatus.Skipped
    sync.client.remove.assert_not_called()
    sync.client.move.assert_not_called()

    # Case-only rename: Doc -> doc must move without first deleting source.
    src_case = os.path.join(sync.dropbox_path, "Doc.txt")
    dst_case = os.path.join(sync.dropbox_path, "doc.txt")
    Path(dst_case).write_text("case", encoding="utf-8")
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/Doc.txt", rev="r2"))

    moved_md = core.FileMetadata(
        name="doc.txt",
        path_lower="/doc.txt",
        path_display="/doc.txt",
        id="id:doc",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="r2",
        size=4,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="h",
    )
    sync.client.move = Mock(return_value=moved_md)  # type: ignore[method-assign]
    ev_case = SyncEvent.from_file_system_event(
        FileMovedEvent(src_case, dst_case), sync
    )
    assert sync._on_local_moved(ev_case) is SyncStatus.Done
    sync.client.remove.assert_not_called()
    sync.client.move.assert_called_once_with("/Doc.txt", "/doc.txt", autorename=True)


def test_strict_move_propagates_file_not_found(tmp_path: Path) -> None:
    missing = str(tmp_path / "missing.txt")
    dest = str(tmp_path / "no_parent" / "dest.txt")

    with pytest.raises(FileNotFoundError):
        move(missing, dest, raise_error=True)


def test_apply_case_change_does_not_update_index_when_source_missing(
    sync: SyncEngine,
) -> None:
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/OldName.txt", rev="r1"))

    ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/oldname.txt",
        dbx_path_lower="/oldname.txt",
        local_path=os.path.join(sync.dropbox_path, "oldname.txt"),
        size=0,
        completed=0,
    )
    sync._apply_case_change(ev)
    entry = sync.get_index_entry("/oldname.txt")
    assert entry is not None
    assert entry.dbx_path_cased == "/OldName.txt"


def test_remote_folder_conflict_renames_local_file_and_creates_folder(
    sync: SyncEngine,
) -> None:
    local_item = Path(sync.dropbox_path) / "docs"
    local_item.write_text("unsynced local file", encoding="utf-8")

    ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Added,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/docs",
        dbx_path_lower="/docs",
        local_path=str(local_item),
        dbx_id="id:folder_docs",
        rev="folder",
        size=0,
        completed=0,
    )
    status = sync._on_remote_folder(ev)
    assert status is SyncStatus.Conflict
    assert local_item.is_dir()
    copies = list(Path(sync.dropbox_path).glob("docs (*conflicted copy*)"))
    assert len(copies) == 1
    assert copies[0].read_text(encoding="utf-8") == "unsynced local file"


def test_unicode_only_rename_does_not_delete_remote_after_restart(sync: SyncEngine) -> None:
    nfc = Path(sync.dropbox_path) / "caf\u00e9.txt"
    nfd = Path(sync.dropbox_path) / "cafe\u0301.txt"
    nfc.write_text("coffee", encoding="utf-8")

    with sync._database_access():
        sync._index_table.update(_make_index_entry("/caf\u00e9.txt", rev="rev1"))

    if not sync.is_fs_case_sensitive:
        pytest.skip("Linux NFC/NFD coexistence test targets case-sensitive filesystems")

    os.rename(nfc, nfd)
    events, _ = sync._get_local_changes_while_inactive()
    sync_events = sync._sync_events_from_fs_events(sync._clean_local_events(events))
    assert not any(ev.is_deleted for ev in sync_events)


def test_apply_case_change_propagates_rename_failure(sync: SyncEngine) -> None:
    old_file = Path(sync.dropbox_path) / "OldCase.txt"
    old_file.write_text("data", encoding="utf-8")
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/OldCase.txt", rev="r1"))

    ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/oldcase.txt",
        dbx_path_lower="/oldcase.txt",
        local_path=os.path.join(sync.dropbox_path, "oldcase.txt"),
        size=4,
        completed=0,
    )
    with (
        patch("maestral.sync.move", return_value=PermissionError(errno.EACCES, "denied")),
        pytest.raises(SyncError),
    ):
        sync._apply_case_change(ev)

    entry = sync.get_index_entry("/oldcase.txt")
    assert entry is not None
    assert entry.dbx_path_cased == "/OldCase.txt"


def test_folder_move_list_failure_preserves_old_index_subtree(sync: SyncEngine) -> None:
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/old", item_type=ItemType.Folder))
        sync._index_table.update(_make_index_entry("/old/child.txt", rev="r1"))

    moved_md = core.FolderMetadata(
        name="new", path_lower="/new", path_display="/new", id="id:dir", shared=False
    )
    sync.client.move = Mock(return_value=moved_md)  # type: ignore[method-assign]
    sync.client.list_folder = Mock(side_effect=SyncError("list failed", "retry"))  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.Folder,
        change_type=ChangeType.Moved,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/new",
        dbx_path_lower="/new",
        dbx_path_from="/old",
        dbx_path_from_lower="/old",
        local_path=os.path.join(sync.dropbox_path, "new"),
        local_path_from=os.path.join(sync.dropbox_path, "old"),
        size=0,
        completed=0,
    )
    with pytest.raises(SyncError, match="list failed"):
        sync._on_local_moved(ev)

    assert sync.get_index_entry("/old") is not None
    assert sync.get_index_entry("/old/child.txt") is not None


def test_unicode_rename_plus_modify_same_batch_emits_no_delete(
    sync: SyncEngine,
) -> None:
    nfc = os.path.join(sync.dropbox_path, "caf\u00e9.txt")
    nfd = os.path.join(sync.dropbox_path, "cafe\u0301.txt")
    cleaned = sync._clean_local_events(
        [FileMovedEvent(nfc, nfd), FileModifiedEvent(nfd)]
    )
    assert len(cleaned) == 1
    assert isinstance(cleaned[0], FileModifiedEvent)
    assert cleaned[0].src_path == nfd


def test_apply_case_change_preserves_occupied_destination_on_linux(
    sync: SyncEngine,
) -> None:
    if not sync.is_fs_case_sensitive:
        pytest.skip("Distinct case-only file test targets case-sensitive filesystems")

    old_file = Path(sync.dropbox_path) / "Note.txt"
    existing_dest = Path(sync.dropbox_path) / "note.txt"
    old_file.write_text("remote-tracked", encoding="utf-8")
    existing_dest.write_text("distinct-unsynced", encoding="utf-8")

    with sync._database_access():
        sync._index_table.update(_make_index_entry("/Note.txt", rev="r1"))

    ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/note.txt",
        dbx_path_lower="/note.txt",
        local_path=str(existing_dest),
        size=14,
        completed=0,
    )
    sync._apply_case_change(ev)

    assert existing_dest.read_text(encoding="utf-8") == "remote-tracked"
    copies = list(Path(sync.dropbox_path).glob("note (*conflicted copy*).txt"))
    assert len(copies) == 1
    assert copies[0].read_text(encoding="utf-8") == "distinct-unsynced"


def test_folder_move_autorename_list_failure_preserves_destination_subtree(
    sync: SyncEngine,
) -> None:
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/src", item_type=ItemType.Folder))
        sync._index_table.update(_make_index_entry("/dst", item_type=ItemType.Folder))
        sync._index_table.update(_make_index_entry("/dst/keep.txt", rev="r1"))

    moved_md = core.FolderMetadata(
        name="dst (1)",
        path_lower="/dst (1)",
        path_display="/dst (1)",
        id="id:moved",
        shared=False,
    )
    sync.client.move = Mock(return_value=moved_md)  # type: ignore[method-assign]
    sync.client.list_folder = Mock(side_effect=SyncError("list failed", "retry"))  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.Folder,
        change_type=ChangeType.Moved,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/dst",
        dbx_path_lower="/dst",
        dbx_path_from="/src",
        dbx_path_from_lower="/src",
        local_path=os.path.join(sync.dropbox_path, "dst"),
        local_path_from=os.path.join(sync.dropbox_path, "src"),
        size=0,
        completed=0,
    )
    with pytest.raises(SyncError, match="list failed"):
        sync._on_local_moved(ev)

    assert sync.get_index_entry("/dst") is not None
    assert sync.get_index_entry("/dst/keep.txt") is not None


def test_unicode_roundtrip_move_chain_emits_no_events_or_rescan(
    sync: SyncEngine,
) -> None:
    nfc = os.path.join(sync.dropbox_path, "caf\u00e9.txt")
    nfd = os.path.join(sync.dropbox_path, "cafe\u0301.txt")
    rescan_mock = Mock()
    sync.rescan = rescan_mock  # type: ignore[method-assign]

    cleaned = sync._clean_local_events(
        [FileMovedEvent(nfc, nfd), FileMovedEvent(nfd, nfc)]
    )
    assert cleaned == []
    rescan_mock.assert_not_called()


def test_remote_folder_delete_preserves_case_distinct_unindexed_sibling(
    sync: SyncEngine,
) -> None:
    if not sync.is_fs_case_sensitive:
        pytest.skip("Case-distinct sibling test targets case-sensitive filesystems")

    folder = Path(sync.dropbox_path) / "mix"
    folder.mkdir()
    indexed_f = folder / "a.txt"
    unindexed_f = folder / "A.txt"
    indexed_f.write_text("synced", encoding="utf-8")
    unindexed_f.write_text("unsynced upper", encoding="utf-8")
    os.utime(indexed_f, (10.0, 10.0))
    os.utime(unindexed_f, (10.0, 10.0))
    future = time.time() + 3600.0
    sync.local_cursor = future

    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/mix", item_type=ItemType.Folder, last_sync=future)
        )
        sync._index_table.update(
            _make_index_entry("/mix/a.txt", rev="r1", last_sync=future)
        )

    del_ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/mix",
        dbx_path_lower="/mix",
        local_path=str(folder),
        size=0,
        completed=0,
    )
    res = sync._create_local_entry(del_ev)
    assert res.status in (SyncStatus.Skipped, SyncStatus.Conflict)
    assert unindexed_f.exists()


def test_apply_case_change_uses_lstat_for_symlink_targeting_destination(
    sync: SyncEngine,
) -> None:
    if not sync.is_fs_case_sensitive:
        pytest.skip("Case-sensitive symlink test targets case-sensitive filesystems")

    dest = Path(sync.dropbox_path) / "target.txt"
    dest.write_text("real local file", encoding="utf-8")
    old_link = Path(sync.dropbox_path) / "Target.txt"
    old_link.symlink_to(dest)

    with sync._database_access():
        sync._index_table.update(_make_index_entry("/Target.txt", rev="r1"))

    ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/target.txt",
        dbx_path_lower="/target.txt",
        local_path=str(dest),
        size=0,
        completed=0,
    )
    sync._apply_case_change(ev)

    assert dest.is_symlink()
    copies = list(Path(sync.dropbox_path).glob("target (*conflicted copy*).txt"))
    assert len(copies) == 1
    assert copies[0].read_text(encoding="utf-8") == "real local file"


def test_move_with_autorename_conflict_remaps_pending_upload_to_resolved_path(
    sync: SyncEngine,
) -> None:
    """Autorename move conflicts remap unresolved upload retries to the actual renamed path."""
    from maestral.core import FileMetadata
    from maestral.exceptions import DataChangedError

    moved_file = Path(sync.dropbox_path) / "dest.txt"
    moved_file.write_bytes(b"unsynced bytes")

    sync._handle_sync_error(
        DataChangedError("File changed", "Changed", dbx_path="/src.txt"),
        direction=SyncDirection.Up,
    )
    sync._pending_uploads.add("/src.txt")

    md_conflict = FileMetadata(
        name="dest (conflicted copy).txt",
        path_lower="/dest (conflicted copy).txt",
        path_display="/dest (conflicted copy).txt",
        id="id:conflict-1",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev-c1",
        size=14,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="0" * 64,
    )
    sync.client.move = Mock(return_value=md_conflict)  # type: ignore[method-assign]
    rescanned: list[str] = []
    sync.rescan = Mock(side_effect=rescanned.append)  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Moved,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/dest.txt",
        dbx_path_lower="/dest.txt",
        dbx_path_from="/src.txt",
        dbx_path_from_lower="/src.txt",
        local_path=str(moved_file),
        local_path_from=str(Path(sync.dropbox_path) / "src.txt"),
        size=14,
        completed=0,
    )
    res = sync._create_remote_entry(ev)
    assert res.status is SyncStatus.Conflict

    assert "/src.txt" not in sync._pending_uploads
    assert "/dest.txt" not in sync._pending_uploads
    assert "/dest (conflicted copy).txt" in sync._pending_uploads
    assert [e.dbx_path_lower for e in sync.upload_errors] == [
        "/dest (conflicted copy).txt"
    ]
    assert rescanned == [str(Path(sync.dropbox_path) / "dest (conflicted copy).txt")]


def test_move_pending_upload_remap_failure_preserves_recoverable_index(
    sync: SyncEngine,
) -> None:
    """State-save failure during move pending-retry remap leaves index unmoved so restart uploads dest."""
    from maestral.core import FileMetadata

    dst_file = Path(sync.dropbox_path) / "dst.txt"
    dst_file.write_bytes(b"unsynced bytes")

    sync._index_table.save(
        IndexEntry(
            dbx_id="id:src",
            dbx_path_cased="/src.txt",
            dbx_path_lower="/src.txt",
            item_type=ItemType.File,
            last_sync=time.time(),
            rev="rev-1",
            content_hash="old-hash",
            symlink_target=None,
        )
    )
    sync._pending_uploads.add("/src.txt")

    md_dst = FileMetadata(
        name="dst.txt",
        path_lower="/dst.txt",
        path_display="/dst.txt",
        id="id:src",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev-1",
        size=14,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="old-hash",
    )
    sync.client.move = Mock(return_value=md_dst)  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Moved,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/dst.txt",
        dbx_path_lower="/dst.txt",
        dbx_path_from="/src.txt",
        dbx_path_from_lower="/src.txt",
        local_path=str(dst_file),
        local_path_from=str(Path(sync.dropbox_path) / "src.txt"),
        size=14,
        completed=0,
    )

    with (
        patch.object(
            sync._state, "set", side_effect=OSError(errno.ENOSPC, "disk full")
        ),
        pytest.raises(OSError),
    ):
        sync._on_local_moved(ev)

    assert "/src.txt" in sync._pending_uploads
    assert "/dst.txt" not in sync._pending_uploads
    assert sync.get_index_entry("/src.txt") is not None
    assert sync.get_index_entry("/dst.txt") is None

    # Restart scan sees /dst.txt as unindexed and emits FileCreatedEvent to upload it.
    events, _ = sync._get_local_changes_while_inactive(
        retry_paths_lower=set(sync._pending_uploads)
    )
    assert any(
        isinstance(e, FileCreatedEvent) and e.src_path == str(dst_file)
        for e in events
    )


def test_remote_folder_tombstone_preserves_nfc_and_nfd_sibling_files(
    sync: SyncEngine,
) -> None:
    """Distinct NFC and NFD physical sibling files inside a folder block remote tombstone deletion."""
    if not sync.is_fs_case_sensitive:
        pytest.skip("Requires non-normalizing case-sensitive filesystem")

    folder = Path(sync.dropbox_path) / "uni_dir"
    folder.mkdir()
    nfc_file = folder / "caf\u00e9.txt"
    nfd_file = folder / "cafe\u0301.txt"
    nfc_file.write_bytes(b"nfc")
    nfd_file.write_bytes(b"nfd")
    if os.lstat(nfc_file).st_ino == os.lstat(nfd_file).st_ino:
        pytest.skip("Filesystem normalizes NFC and NFD to the same entry")

    future_sync = time.time() + 3600
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:dir",
            dbx_path_cased="/uni_dir",
            dbx_path_lower="/uni_dir",
            item_type=ItemType.Folder,
            last_sync=future_sync,
            rev="folder",
            content_hash=None,
            symlink_target=None,
        )
    )
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:nfc",
            dbx_path_cased="/uni_dir/caf\u00e9.txt",
            dbx_path_lower="/uni_dir/caf\u00e9.txt",
            item_type=ItemType.File,
            last_sync=future_sync,
            rev="r1",
            content_hash="h1",
            symlink_target=None,
        )
    )

    assert sync._ctime_newer_than_last_sync(str(folder)) is True

    del_ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/uni_dir",
        dbx_path_lower="/uni_dir",
        local_path=str(folder),
        size=0,
        completed=0,
    )
    status = sync._on_remote_deleted(del_ev)
    assert status is SyncStatus.Skipped
    assert nfc_file.exists()
    assert nfd_file.exists()


def test_remote_tombstone_preserves_nfc_and_nfd_sibling_directories_and_fails_closed_on_eperm(
    sync: SyncEngine,
) -> None:
    """Ambiguous NFC/NFD sibling directories and unreadable parents prevent tombstone deletion."""
    if not sync.is_fs_case_sensitive:
        pytest.skip("Requires non-normalizing case-sensitive filesystem")

    nfc_dir = Path(sync.dropbox_path) / "caf\u00e9"
    nfd_dir = Path(sync.dropbox_path) / "cafe\u0301"
    nfc_dir.mkdir()
    nfd_dir.mkdir(exist_ok=True)
    if os.lstat(nfc_dir).st_ino == os.lstat(nfd_dir).st_ino:
        pytest.skip("Filesystem normalizes NFC and NFD directories")

    (nfc_dir / "file.txt").write_bytes(b"nfc-unique")
    (nfd_dir / "file.txt").write_bytes(b"nfd-unique")

    future_sync = time.time() + 3600
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:cafe_dir",
            dbx_path_cased="/caf\u00e9",
            dbx_path_lower="/caf\u00e9",
            item_type=ItemType.Folder,
            last_sync=future_sync,
            rev="folder",
            content_hash=None,
            symlink_target=None,
        )
    )
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:cafe_file",
            dbx_path_cased="/caf\u00e9/file.txt",
            dbx_path_lower="/caf\u00e9/file.txt",
            item_type=ItemType.File,
            last_sync=future_sync,
            rev="r1",
            content_hash="h1",
            symlink_target=None,
        )
    )

    # Tombstone for /café must preserve both physical directories.
    del_dir = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/caf\u00e9",
        dbx_path_lower="/caf\u00e9",
        local_path=str(nfc_dir),
        size=0,
        completed=0,
    )
    assert sync._on_remote_deleted(del_dir) is SyncStatus.Skipped
    assert (nfc_dir / "file.txt").exists()
    assert (nfd_dir / "file.txt").exists()

    # Tombstone for nested file under ambiguous ancestor must also be preserved.
    del_file = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/caf\u00e9/file.txt",
        dbx_path_lower="/caf\u00e9/file.txt",
        local_path=str(nfc_dir / "file.txt"),
        size=0,
        completed=0,
    )
    assert sync._on_remote_deleted(del_file) is SyncStatus.Skipped
    assert (nfc_dir / "file.txt").exists()

    # Sibling enumeration PermissionError must fail closed (return True, preserve item).
    plain_file = Path(sync.dropbox_path) / "plain.txt"
    plain_file.write_bytes(b"keep")
    with patch("maestral.sync.os.scandir", side_effect=PermissionError(errno.EACCES, "denied")):
        assert sync._has_ambiguous_path_segment(str(plain_file)) is True


def test_move_over_indexed_dest_detected_after_pre_move_journal_enospc_and_offline(
    sync: SyncEngine,
) -> None:
    """Replacing indexed /new with old-mtime unsynced /old is detected even after pre-move ENOSPC or offline move."""
    old_ts = time.time() - 3600
    t_sync = time.time() - 10
    old_file = Path(sync.dropbox_path) / "old.txt"
    new_file = Path(sync.dropbox_path) / "new.txt"
    old_file.write_bytes(b"unsynced-old-bytes")
    new_file.write_bytes(b"original-new-bytes")
    os.utime(old_file, (old_ts, old_ts))
    os.utime(new_file, (old_ts, old_ts))

    old_hash = sync.get_local_hash(str(old_file))
    new_hash = sync.get_local_hash(str(new_file))
    assert old_hash != new_hash

    sync.local_cursor = t_sync
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:old",
            dbx_path_cased="/old.txt",
            dbx_path_lower="/old.txt",
            item_type=ItemType.File,
            last_sync=t_sync,
            rev="rev-old",
            content_hash="stale-remote-old-hash",
            symlink_target=None,
        )
    )
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:new",
            dbx_path_cased="/new.txt",
            dbx_path_lower="/new.txt",
            item_type=ItemType.File,
            last_sync=t_sync,
            rev="rev-new",
            content_hash=new_hash,
            symlink_target=None,
        )
    )
    sync._pending_uploads.add("/old.txt")

    # Replace /new.txt with /old.txt (keeping old mtime!).
    os.replace(old_file, new_file)

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Moved,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/new.txt",
        dbx_path_lower="/new.txt",
        dbx_path_from="/old.txt",
        dbx_path_from_lower="/old.txt",
        local_path=str(new_file),
        local_path_from=str(old_file),
        size=18,
        completed=0,
    )

    # Inject ENOSPC on the pre-move journal write.
    with (
        patch.object(sync._state, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        sync._on_local_moved(ev)

    # Re-scan after restart must detect /new.txt changed despite old mtime.
    events, _ = sync._get_local_changes_while_inactive(
        retry_paths_lower=set(sync._pending_uploads)
    )
    assert any(
        isinstance(e, FileModifiedEvent) and e.src_path == str(new_file)
        for e in events
    )


def test_double_dot_prefix_nfc_nfd_sibling_dirs_preserved_on_remote_tombstone(
    sync: SyncEngine,
) -> None:
    """Valid root-level names beginning with '..' (e.g. '..café') get full ambiguity protection."""
    if not sync.is_fs_case_sensitive:
        pytest.skip("Requires non-normalizing case-sensitive filesystem")

    nfc_dir = Path(sync.dropbox_path) / "..caf\u00e9"
    nfd_dir = Path(sync.dropbox_path) / "..cafe\u0301"
    nfc_dir.mkdir()
    nfd_dir.mkdir(exist_ok=True)
    if os.lstat(nfc_dir).st_ino == os.lstat(nfd_dir).st_ino:
        pytest.skip("Filesystem normalizes NFC and NFD directories")

    (nfc_dir / "f.txt").write_bytes(b"nfc")
    (nfd_dir / "f.txt").write_bytes(b"nfd")

    future_sync = time.time() + 3600
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:dd_dir",
            dbx_path_cased="/..caf\u00e9",
            dbx_path_lower="/..caf\u00e9",
            item_type=ItemType.Folder,
            last_sync=future_sync,
            rev="folder",
            content_hash=None,
            symlink_target=None,
        )
    )
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:dd_file",
            dbx_path_cased="/..caf\u00e9/f.txt",
            dbx_path_lower="/..caf\u00e9/f.txt",
            item_type=ItemType.File,
            last_sync=future_sync,
            rev="r1",
            content_hash="h1",
            symlink_target=None,
        )
    )

    assert sync._has_ambiguous_path_segment(str(nfc_dir)) is True
    del_ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/..caf\u00e9",
        dbx_path_lower="/..caf\u00e9",
        local_path=str(nfc_dir),
        size=0,
        completed=0,
    )
    assert sync._on_remote_deleted(del_ev) is SyncStatus.Skipped
    assert (nfc_dir / "f.txt").exists()
    assert (nfd_dir / "f.txt").exists()


def test_r13_replayed_tombstone_preserves_newer_index_and_case_change(
    m: Any, tmp_path: Path
) -> None:
    """R13: Retained tombstone replay never erases a newer file's index entry or falsely resurrects on case change."""
    dbx = tmp_path / "dbx_r13_tomb"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R13_2", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    # Case 1: Retained tombstone + newer file downloaded at same path -> newer index entry stays intact!
    doc = dbx / "doc.txt"
    doc.write_bytes(b"v1-old")
    h1 = content_hash(str(doc))[0]
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry("/doc.txt", rev="v1", content_hash_val=h1)
        )
    ev1 = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/doc.txt",
        dbx_path_lower="/doc.txt",
        local_path=str(doc),
        rev=None,
        status=SyncStatus.Syncing,
        size=0,
        completed=0,
        sync_time=0.0,
    )
    with patch("maestral.sync._F_SETLEASE", None):
        assert m.sync._on_remote_deleted(ev1) is SyncStatus.Done
        assert not doc.exists()

        # Newer revision v2 arrives at /doc.txt.
        doc.write_bytes(b"v2-new")
        h2 = content_hash(str(doc))[0]
        with m.sync._database_access():
            m.sync._index_table.update(
                _make_index_entry("/doc.txt", rev="v2", content_hash_val=h2)
            )
        # Replaying old retained tombstone MUST NOT wipe v2 from index!
        m.sync.resume_pending_excluded_deletions()
        live_entry = m.sync.get_index_entry("/doc.txt")
        assert live_entry is not None and live_entry.rev == "v2"

    # Case 2: Retained tombstone under /work/first followed by case change /work -> /WORK.
    work = dbx / "work"
    work.mkdir()
    first = work / "first.txt"
    first.write_bytes(b"old-data")
    hf = content_hash(str(first))[0]
    with m.sync._database_access():
        m.sync._index_table.update(_make_index_entry("/work", item_type=ItemType.Folder))
        m.sync._index_table.update(
            _make_index_entry("/work/first.txt", rev="rf1", content_hash_val=hf)
        )
    ev_f = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/work/first.txt",
        dbx_path_lower="/work/first.txt",
        local_path=str(first),
        rev=None,
        status=SyncStatus.Syncing,
        size=0,
        completed=0,
        sync_time=0.0,
    )
    case_ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Modified,
        dbx_path="/WORK",
        dbx_path_lower="/work",
        local_path=str(dbx / "WORK"),
        status=SyncStatus.Syncing,
        size=0,
        completed=0,
        sync_time=0.0,
    )
    with patch("maestral.sync._F_SETLEASE", None):
        assert m.sync._on_remote_deleted(ev_f) is SyncStatus.Done
        m.sync._apply_case_change(case_ev)
        m.sync.resume_pending_excluded_deletions()
        # Unchanged deleted file must NOT be falsely resurrected at WORK/first.txt!
        assert not (dbx / "WORK" / "first.txt").exists()


def test_r16_unindexed_save_symlink_race_and_conflict_copy_collisions(
    m: Any, tmp_path: Path
) -> None:
    """Round 16 B1/B5/B6: unindexed save, symlink race, conflict-copy collision, and EXDEV failure."""
    from maestral import sync as sync_mod
    from maestral.sync import Conflict
    from maestral.utils.path import content_hash

    dbx = tmp_path / "dbx_r16_dl"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R16_1", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.client._cached_account_info = Mock(
        account_id="dbid:R16_1", display_name="User", email="u@e.com"
    )

    # 1. Unindexed concurrent save arriving before _protect_existing_file_before_replace
    # must NEVER be unlinked (both with leases and without leases).
    target1 = dbx / "fresh.txt"
    remote_bytes = b"remote-fresh-v1"
    ev1 = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/fresh.txt",
        dbx_path_lower="/fresh.txt",
        local_path=str(target1),
        dbx_id="id:r16_1",
        rev="rev1",
        content_hash=_r10_hash_bytes(remote_bytes),
        size=len(remote_bytes),
        completed=0,
    )

    def _download_and_race_unindexed(rev: str, dst: str, **kw: Any) -> FileMetadata:
        Path(dst).write_bytes(remote_bytes)
        r_hash, _ = content_hash(dst)
        return FileMetadata(
            name="fresh.txt",
            path_display="/fresh.txt",
            path_lower="/fresh.txt",
            id="id:r16_1",
            rev="rev1",
            content_hash=r_hash or "",
            size=len(remote_bytes),
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            symlink_target=None,
            shared=False,
            modified_by="dbid:R16_1",
            is_downloadable=True,
        )

    orig_check = m.sync._check_download_conflict
    check_calls = 0

    def _check_none_then_race(ev: SyncEvent) -> Conflict:
        nonlocal check_calls
        check_calls += 1
        if check_calls == 2:
            # Simulate unindexed local save arriving strictly AFTER second conflict check, BEFORE protect.
            target1.write_bytes(b"unsynced-local-save")
        return Conflict.RemoteNewer if check_calls <= 2 else orig_check(ev)

    with (
        patch.object(m.sync.client, "download", side_effect=_download_and_race_unindexed),
        patch.object(m.sync, "_check_download_conflict", side_effect=_check_none_then_race),
    ):
        status1 = m.sync._on_remote_file(ev1)
    assert status1 is SyncStatus.Conflict
    assert target1.read_bytes() == remote_bytes
    cc1 = list(dbx.glob("fresh (*conflicted copy*).txt"))
    assert cc1 and cc1[0].read_bytes() == b"unsynced-local-save"

    # 2. Symlink verified as unmodified, then replaced with a regular file BEFORE unlink ->
    # regular file MUST be preserved, never deleted!
    sym_path = dbx / "sym.txt"
    os.symlink("/old/target", sym_path)
    sym_idx = IndexEntry(
        dbx_id="id:r16_sym",
        dbx_path_cased="/sym.txt",
        dbx_path_lower="/sym.txt",
        item_type=ItemType.File,
        last_sync=time.time() + 60,
        rev="r_sym",
        content_hash=_r10_hash_bytes(b""),
        symlink_target="/old/target",
    )
    m.sync._index_table.save(sym_idx)
    orig_readlink = os.readlink
    swapped = False

    def _readlink_then_replace(p: Any) -> str:
        nonlocal swapped
        res = orig_readlink(p)
        if not swapped and Path(p) == sym_path:
            swapped = True
            os.unlink(sym_path)
            sym_path.write_bytes(b"brand-new-regular-file")
        return res

    with patch.object(os, "readlink", side_effect=_readlink_then_replace):
        removed_sym = m.sync._verify_and_unlink_indexed_file(str(sym_path), sym_idx)
    assert removed_sym is False
    assert sym_path.is_file() and not sym_path.is_symlink()
    assert sym_path.read_bytes() == b"brand-new-regular-file"

    # 3. Concurrently created file at the chosen conflict-copy path is NEVER overwritten
    # during _on_remote_folder collision handling.
    dir_target = dbx / "collide_dir"
    ev_dir = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Added,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/collide_dir",
        dbx_path_lower="/collide_dir",
        local_path=str(dir_target),
        dbx_id="id:r16_dir",
        rev="folder",
        content_hash="folder",
        size=0,
        completed=0,
    )
    orig_mkdir = os.mkdir
    mkdir_raced = False

    def _mkdir_race(p: Any, *a: Any, **kw: Any) -> None:
        nonlocal mkdir_raced
        if not mkdir_raced and Path(p) == dir_target:
            mkdir_raced = True
            dir_target.write_bytes(b"concurrent-local-file")
        orig_mkdir(p, *a, **kw)

    orig_cc_fn = m.sync._local_cc_filename
    cc_raced = False

    def _cc_then_precreate(lp: str, dbid: str | None) -> str:
        nonlocal cc_raced
        chosen = orig_cc_fn(lp, dbid)
        if not cc_raced and Path(lp) == dir_target:
            cc_raced = True
            Path(chosen).write_bytes(b"preexisting-at-cc-path")
        return chosen

    with (
        patch.object(os, "mkdir", side_effect=_mkdir_race),
        patch.object(m.sync, "_local_cc_filename", side_effect=_cc_then_precreate),
    ):
        st_dir = m.sync._on_remote_folder(ev_dir)
    assert st_dir is SyncStatus.Conflict
    assert dir_target.is_dir()
    cc_files = list(dbx.glob("collide_dir (*conflicted copy*)"))
    contents = {p.read_bytes() for p in cc_files}
    assert b"preexisting-at-cc-path" in contents
    assert b"concurrent-local-file" in contents

    # 4. EXDEV installation hitting 5 collisions MUST fail without recording remote rev.
    ex_target = dbx / "exdev.txt"
    ex_remote = b"remote-exdev-bytes"

    def _dl_exdev(rev: str, dst: str, **kw: Any) -> FileMetadata:
        Path(dst).write_bytes(ex_remote)
        r_hash, _ = content_hash(dst)
        return FileMetadata(
            name="exdev.txt",
            path_display="/exdev.txt",
            path_lower="/exdev.txt",
            id="id:r16_ex",
            rev="rev_ex",
            content_hash=r_hash or "",
            size=len(ex_remote),
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            symlink_target=None,
            shared=False,
            modified_by="dbid:R16_1",
            is_downloadable=True,
        )

    ev_ex = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/exdev.txt",
        dbx_path_lower="/exdev.txt",
        local_path=str(ex_target),
        dbx_id="id:r16_ex",
        rev="rev_ex",
        content_hash=_r10_hash_bytes(ex_remote),
        size=len(ex_remote),
        completed=0,
    )
    orig_sync_move = sync_mod.move
    orig_rn = sync_mod.rename_noreplace

    def _exdev_move(src: str, dst: str, **kw: Any) -> Any:
        if Path(dst) == ex_target:
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        return orig_sync_move(src, dst, **kw)

    collision_count = 0

    def _always_collide_rn(src: str, dst: str) -> None:
        nonlocal collision_count
        if Path(dst) == ex_target:
            collision_count += 1
            ex_target.write_bytes(f"local-collision-{collision_count}".encode())
            raise FileExistsError(errno.EEXIST, "File exists", dst)
        orig_rn(src, dst)

    with (
        patch.object(m.sync.client, "download", side_effect=_dl_exdev),
        patch.object(sync_mod, "move", side_effect=_exdev_move),
        patch.object(sync_mod, "rename_noreplace", side_effect=_always_collide_rn),
        pytest.raises(SyncError),
    ):
        m.sync._on_remote_file(ev_ex)

    assert collision_count == 5
    # Must NOT have recorded remote rev_ex in the index!
    assert m.sync.get_index_entry("/exdev.txt") is None
    ex_ccs = list(dbx.glob("exdev (*conflicted copy*).txt"))
    assert len(ex_ccs) == 5


@pytest.mark.parametrize("lease_mode", ["macos_none", "linux_foreign_eacces"])
def test_unavailable_leases_and_foreign_eacces_clean_delete_zero_cache_leak(
    m: Any, tmp_path: Path, lease_mode: str
) -> None:
    """macOS (_F_SETLEASE=None) and HE2 foreign-owned files (EACCES) complete cleanly with zero cache leak."""
    import contextlib
    import fcntl

    from maestral import sync as sync_mod

    dbx = tmp_path / f"dbx_{lease_mode}"
    dbx.mkdir()
    m.cred_storage.save_creds(f"dbid:NL_{lease_mode}", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"
    fake_acct = Mock(
        account_id=f"dbid:NL_{lease_mode}", display_name="User", email="u@e.com"
    )

    orig_fcntl = fcntl.fcntl

    def _eacces_lease(fd: int, cmd: int, *args: Any) -> Any:
        if cmd == sync_mod._F_SETLEASE:
            raise OSError(errno.EACCES, "Operation not permitted (foreign owner)")
        return orig_fcntl(fd, cmd, *args)

    @contextlib.contextmanager
    def _lease_env() -> Any:
        if lease_mode == "macos_none":
            with patch.object(sync_mod, "_F_SETLEASE", None):
                yield
        else:
            with patch.object(sync_mod.fcntl, "fcntl", side_effect=_eacces_lease):
                yield

    # 1. Remote delete of verified indexed file unlinks cleanly with zero cache leak.
    f_del = dbx / "del.txt"
    f_del.write_bytes(b"remote-del-v1")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/del.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"remote-del-v1"),
            )
        )
    ev_del = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/del.txt",
        dbx_path_lower="/del.txt",
        local_path=str(f_del),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    with _lease_env():
        assert m.sync._on_remote_deleted(ev_del) is SyncStatus.Done
    assert not f_del.exists()

    # 2. Remote update of verified indexed file replaces cleanly.
    f_upd = dbx / "upd.txt"
    f_upd.write_bytes(b"upd-v1")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/upd.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"upd-v1"),
            )
        )

    def _dl_upd(_rev: str, dst: str, **_kw: Any) -> FileMetadata:
        Path(dst).write_bytes(b"upd-v2")
        return FileMetadata(
            name="upd.txt",
            path_lower="/upd.txt",
            path_display="/upd.txt",
            id="id:upd",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r2",
            size=6,
            content_hash=_r10_hash_bytes(b"upd-v2"),
            symlink_target=None,
            shared=False,
            modified_by=f"dbid:NL_{lease_mode}",
            is_downloadable=True,
        )

    ev_upd = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        dbx_path="/upd.txt",
        dbx_path_lower="/upd.txt",
        local_path=str(f_upd),
        status=SyncStatus.Queued,
        size=6,
        sync_time=0.0,
        completed=0,
        rev="r2",
        content_hash=_r10_hash_bytes(b"upd-v2"),
    )
    with (
        _lease_env(),
        patch.object(m.sync.client, "get_account_info", return_value=fake_acct),
        patch.object(m.sync.client, "download", side_effect=_dl_upd),
    ):
        assert m.sync._on_remote_file(ev_upd) is SyncStatus.Done
    assert f_upd.read_bytes() == b"upd-v2"

    # 3. Excluded-folder cleanup deletes tree cleanly with zero pending records.
    excl_dir = dbx / "big_excl"
    excl_dir.mkdir()
    (excl_dir / "item.txt").write_bytes(b"exclude-me")
    with _lease_env():
        m.exclude_items("/big_excl")
    assert not excl_dir.exists()
    assert not m.sync.has_pending_excluded_cleanup_for("/big_excl")

    # 4. Team departure deletes verified team dir cleanly without leases.
    team_dir = dbx / "TeamShared"
    team_dir.mkdir()
    (team_dir / "shared.txt").write_bytes(b"team-data")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/TeamShared", item_type=ItemType.Folder, last_sync=9999999999.0
            )
        )
        m.sync._index_table.update(
            _make_index_entry(
                "/TeamShared/shared.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"team-data"),
            )
        )
    with _lease_env():
        with os.scandir(dbx) as scan_it:
            entry = next(e for e in scan_it if e.name == "TeamShared")
            m.manager._remove_or_preserve_team_entry(entry)
    assert not team_dir.exists()

    # 5. Cross-FS move_dropbox_directory completes cleanly without leases.
    new_dbx = tmp_path / f"dbx_{lease_mode}_moved"
    orig_stat = os.stat

    def _fake_xdev(p: Any, *a: Any, **kw: Any) -> Any:
        r = orig_stat(p, *a, **kw)
        if Path(p) == new_dbx.parent:
            v = list(r)
            v[2] = r.st_dev + 4242
            return os.stat_result(v)
        return r

    with _lease_env(), patch("maestral.main.os.stat", side_effect=_fake_xdev):
        m.move_dropbox_directory(str(new_dbx))
    assert not dbx.exists()
    assert (new_dbx / "upd.txt").read_bytes() == b"upd-v2"

    # Zero retained files anywhere in .maestral.cache and zero leaked pending state!
    cache_root = new_dbx / ".maestral.cache"
    if cache_root.exists():
        retained = [p for p in cache_root.rglob("*") if p.is_file()]
        assert retained == [], f"Unexpected retained cache files: {retained}"
    assert list(m.sync._pending_excluded_deletions) == []


def test_indexed_symlink_not_deleted_when_replaced_by_empty_regular_file(
    m: Any, tmp_path: Path
) -> None:
    """Indexed symlink (with empty content_hash) is NEVER deleted when replaced by an empty regular file."""
    dbx = tmp_path / "dbx_sym_empty"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:SYME_1", "tok")
    m.sync.dropbox_path = str(dbx)

    target = dbx / "link_to_file"
    target.write_bytes(b"")  # Empty regular file replacing what index says is a symlink!
    sym_entry = IndexEntry(
        dbx_id="id:sym_empty",
        dbx_path_cased="/link_to_file",
        dbx_path_lower="/link_to_file",
        item_type=ItemType.File,
        last_sync=9999999999.0,
        rev="r1",
        content_hash=_r10_hash_bytes(b""),
        symlink_target="/some/target",
    )
    with m.sync._database_access():
        m.sync._index_table.save(sym_entry)

    assert m.sync._verify_local_file_matches_index(str(target), sym_entry) is False
    assert m.sync._verify_and_unlink_indexed_file(str(target), sym_entry) is False
    tomb = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/link_to_file",
        dbx_path_lower="/link_to_file",
        local_path=str(target),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    assert m.sync._on_remote_deleted(tomb) in (SyncStatus.Skipped, SyncStatus.Conflict)
    assert target.exists() and not target.is_symlink()


def test_rename_noreplace_fallback_collision_recovery_no_orphan(
    tmp_path: Path,
) -> None:
    """rename_noreplace fallback retries conflicted backup names and leaves zero .maestral.excl.* orphans."""
    from maestral.utils import path as path_utils
    from maestral.utils.path import rename_noreplace

    src = tmp_path / "item.txt"
    dst = tmp_path / "dest.txt"
    src.write_bytes(b"original-inode")
    # Pre-create the first conflicted copy name so fallback recovery must retry!
    pre_cc = tmp_path / "item (conflicted copy).txt"
    pre_cc.write_bytes(b"preexisting-cc")

    orig_rename = os.rename
    orig_link = os.link
    raced_src = False
    raced_restore = False

    def _race_src_and_restore_rename(s: Any, d: Any) -> None:
        nonlocal raced_src
        if not raced_src and Path(s) == src and ".maestral.excl." in os.path.basename(str(d)):
            raced_src = True
            rep = tmp_path / "rep_tmp"
            rep.write_bytes(b"replacement-1")
            os.replace(rep, src)
        orig_rename(s, d)

    def _race_restore_link(s: Any, d: Any, **kw: Any) -> None:
        nonlocal raced_restore
        if not raced_restore and ".maestral.excl." in os.path.basename(str(s)) and Path(d) == src:
            raced_restore = True
            # Third writer arrives at src before replacement-1 can be linked back!
            src.write_bytes(b"third-writer-at-src")
        orig_link(s, d, **kw)

    with (
        patch.object(path_utils, "_LIBC", None),
        patch.object(os, "rename", side_effect=_race_src_and_restore_rename),
        patch.object(os, "link", side_effect=_race_restore_link),
    ):
        rename_noreplace(str(src), str(dst))

    assert dst.read_bytes() == b"original-inode"
    assert src.read_bytes() == b"third-writer-at-src"
    assert pre_cc.read_bytes() == b"preexisting-cc"
    assert list(tmp_path.glob(".maestral.excl.*")) == []
    cc_contents = {p.read_bytes() for p in tmp_path.glob("item (*conflicted copy*).txt")}
    assert b"replacement-1" in cc_contents
    assert b"preexisting-cc" in cc_contents


def test_unicode_alias_is_not_a_sibling_during_type_change(sync: SyncEngine) -> None:
    """On APFS a decomposed local name and the NFC index may address the same item."""
    root = Path(sync.dropbox_path)
    stored = root / "café.txt"
    local = root / "cafe\u0301.txt"
    local.write_bytes(b"file")
    if not stored.exists():
        pytest.skip("Filesystem stores NFC and NFD names separately")
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/café.txt"))
    local.unlink()
    local.mkdir()
    assert local.samefile(stored)
    event = SyncEvent.from_file_system_event(FileDeletedEvent(str(local)), sync)
    with patch.object(sync.client, "get_metadata", return_value=None) as lookup:
        sync._on_local_deleted(event)
    lookup.assert_called_once_with(event.dbx_path, include_deleted=True)
