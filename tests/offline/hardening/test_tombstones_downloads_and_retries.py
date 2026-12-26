"""Hardening tests for remote tombstones, deletions, downloads, hash cache, and retries."""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest
from dropbox import exceptions as dbx_exceptions
from dropbox import files as dbx_files
from watchdog.events import (
    DirDeletedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
)

from maestral import core
from maestral.client import DropboxClient
from maestral.database.core import Database
from maestral.database.orm import Manager
from maestral.errorhandling import convert_api_errors
from maestral.exceptions import (
    CancelledError,
    DatabaseError,
    DataCorruptionError,
    SyncError,
)
from maestral.models import (
    ChangeType,
    IndexEntry,
    ItemType,
    SyncDirection,
    SyncErrorEntry,
    SyncEvent,
    SyncStatus,
)
from maestral.sync import SyncEngine
from maestral.utils.appdirs import get_data_path
from maestral.utils.hashing import DropboxContentHasher
from maestral.utils.path import move

from ._helpers import (
    _make_index_entry,
    _r10_hash_bytes,
)


def test_remote_delete_preserves_local_file_with_upload_error(sync: SyncEngine) -> None:
    local_file = Path(sync.dropbox_path) / "draft.txt"
    local_file.write_text("unsynced work", encoding="utf-8")

    with sync._database_access():
        sync._index_table.update(_make_index_entry("/draft.txt", rev="rev1"))
        sync._sync_errors_table.update(
            SyncErrorEntry(
                dbx_path="/draft.txt",
                dbx_path_lower="/draft.txt",
                local_path=str(local_file),
                direction=SyncDirection.Up,
                title="Upload failed",
                message="quota exceeded",
                type="InsufficientSpaceError",
            )
        )

    del_event = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/draft.txt",
        dbx_path_lower="/draft.txt",
        local_path=str(local_file),
        size=0,
        completed=0,
    )

    res = sync._create_local_entry(del_event)

    assert res.status is SyncStatus.Conflict
    assert local_file.exists()
    assert local_file.read_text(encoding="utf-8") == "unsynced work"
    assert sync.get_index_entry("/draft.txt") is None
    assert len(sync.sync_errors_for_path("/draft.txt", direction=SyncDirection.Up)) == 1


def test_remote_delete_preserves_nonempty_dir_with_child_upload_error(
    sync: SyncEngine,
) -> None:
    folder = Path(sync.dropbox_path) / "project"
    folder.mkdir()
    child = folder / "unsaved.bin"
    child.write_bytes(b"important")

    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/project", item_type=ItemType.Folder)
        )
        sync._sync_errors_table.update(
            SyncErrorEntry(
                dbx_path="/project/unsaved.bin",
                dbx_path_lower="/project/unsaved.bin",
                local_path=str(child),
                direction=SyncDirection.Up,
                title="Upload failed",
                message="server error",
                type="DropboxServerError",
            )
        )

    del_event = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/project",
        dbx_path_lower="/project",
        local_path=str(folder),
        size=0,
        completed=0,
    )

    res = sync._create_local_entry(del_event)

    assert res.status is SyncStatus.Conflict
    assert child.exists()
    assert (
        len(
            sync.sync_errors_for_path(
                "/project/unsaved.bin", direction=SyncDirection.Up
            )
        )
        == 1
    )


def test_unindexed_local_deletion_does_not_delete_remote(sync: SyncEngine) -> None:
    sync.client.get_metadata = Mock(  # type: ignore[method-assign]
        return_value=core.FileMetadata(
            name="doc",
            path_lower="/doc",
            path_display="/doc",
            id="id:1",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r1",
            size=10,
            symlink_target=None,
            shared=False,
            modified_by=None,
            is_downloadable=True,
            content_hash="h1",
        )
    )
    sync.client.remove = Mock()  # type: ignore[method-assign]

    ev = SyncEvent.from_file_system_event(
        FileDeletedEvent(os.path.join(sync.dropbox_path, "doc")), sync
    )
    assert sync._on_local_deleted(ev) is SyncStatus.Skipped
    sync.client.remove.assert_not_called()


def test_folder_local_deletion_skips_when_remote_descendant_is_newer(
    sync: SyncEngine,
) -> None:
    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/teamdir", item_type=ItemType.Folder)
        )
        sync._index_table.update(_make_index_entry("/teamdir/doc.txt", rev="old_rev"))

    folder_md = core.FolderMetadata(
        name="teamdir",
        path_lower="/teamdir",
        path_display="/teamdir",
        id="id:dir",
        shared=False,
    )
    newer_child = core.FileMetadata(
        name="doc.txt",
        path_lower="/teamdir/doc.txt",
        path_display="/teamdir/doc.txt",
        id="id:file",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="new_rev",
        size=42,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="h2",
    )
    sync.client.get_metadata = Mock(return_value=folder_md)  # type: ignore[method-assign]
    sync.client.list_folder_iterator = Mock(  # type: ignore[method-assign]
        return_value=iter([core.ListFolderResult([folder_md, newer_child], False, "c")])
    )
    sync.client.remove = Mock()  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/teamdir",
        dbx_path_lower="/teamdir",
        local_path=os.path.join(sync.dropbox_path, "teamdir"),
        size=0,
        completed=0,
    )
    assert sync._on_local_deleted(ev) is SyncStatus.Skipped
    sync.client.remove.assert_not_called()


def test_failed_upload_retried_after_restart_even_when_older_than_cursor(
    sync: SyncEngine,
) -> None:
    f = Path(sync.dropbox_path) / "retry.txt"
    f.write_text("changed", encoding="utf-8")
    old_ts = time.time() - 3600
    os.utime(f, (old_ts, old_ts))

    sync.local_cursor = time.time() - 10
    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/retry.txt", rev="r1", last_sync=old_ts)
        )
        sync._sync_errors_table.update(
            SyncErrorEntry(
                dbx_path="/retry.txt",
                dbx_path_lower="/retry.txt",
                local_path=str(f),
                direction=SyncDirection.Up,
                title="Upload failed",
                message="transient",
                type="DropboxServerError",
            )
        )

    applied: list[SyncEvent] = []

    def fake_apply(events):
        applied.extend(events)
        return list(events)

    with patch.object(sync, "apply_local_changes", side_effect=fake_apply):
        sync.upload_local_changes_while_inactive()

    assert any(ev.dbx_path_lower == "/retry.txt" for ev in applied)


def test_convert_api_errors_dispatches_upload_session_append_error() -> None:
    append_err = dbx_files.UploadSessionAppendError.incorrect_offset(
        dbx_files.UploadSessionOffsetError(correct_offset=64)
    )
    api_err = dbx_exceptions.ApiError(
        request_id="req",
        error=append_err,
        user_message_text="",
        user_message_locale="",
    )
    with pytest.raises(DataCorruptionError):
        with convert_api_errors(dbx_path="/large.bin"):
            raise api_err


def test_upload_body_is_replayable_across_retries(client: DropboxClient) -> None:
    data = b"0123456789abcdef"

    # Unthrottled returns raw bytes (inherently replayable).
    client.bandwidth_limit_up = 0
    assert client._make_upload_body(data) == data

    # Throttled returns replayable iterable with length.
    client.bandwidth_limit_up = 10**9
    client._num_uploads = 1
    body = client._make_upload_body(data)
    assert len(body) == len(data)
    assert b"".join(body) == data  # type: ignore[arg-type]
    assert b"".join(body) == data  # type: ignore[arg-type]


def test_list_local_changes_respects_batch_cap_and_cancel(sync: SyncEngine) -> None:
    for i in range(10):
        sync.fs_events.local_file_event_queue.put(
            FileCreatedEvent(os.path.join(sync.dropbox_path, f"f{i}.txt"))
        )

    events, _ = sync.list_local_changes(delay=0.05, max_batch_size=3)
    assert len(events) <= 3
    assert sync.fs_events.local_file_event_queue.qsize() == 7

    sync._cancel_requested.set()
    try:
        with pytest.raises(CancelledError):
            sync.list_local_changes(delay=0.05)
    finally:
        sync._cancel_requested.clear()


def test_hash_cache_checks_full_stat_identity_and_migrates_legacy(
    client: DropboxClient, tmp_path: Path
) -> None:
    # Seed a legacy 4-column hash_cache DB and verify SyncEngine migrates it cleanly.
    db_path = Path(get_data_path("maestral", f"{client.config_name}.db"))
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE hash_cache (inode INTEGER PRIMARY KEY, local_path BLOB NOT NULL, hash_str TEXT, mtime REAL)"
    )
    conn.execute("INSERT INTO hash_cache VALUES (1, X'2f61', 'stale', 1.0)")
    conn.commit()
    conn.close()

    engine = SyncEngine(client)
    try:
        cols = {
            r["name"]
            for r in engine._db.execute("PRAGMA table_info(hash_cache)").fetchall()
        }
        assert {"device", "size", "mtime_ns"}.issubset(cols)

        f = tmp_path / "sample.txt"
        f.write_text("hello", encoding="utf-8")
        h1 = engine.get_local_hash(str(f))
        assert h1 is not None

        # Mutate cached size while keeping inode & mtime identical -> must recompute.
        st = os.lstat(f)
        engine._save_local_hash(
            st.st_ino,
            str(f),
            "wrong-cached-hash",
            st.st_mtime,
            device=st.st_dev,
            size=st.st_size + 999,
            mtime_ns=st.st_mtime_ns,
        )
        assert engine.get_local_hash(str(f)) == h1
    finally:
        engine.close()


def test_download_skip_and_repeated_tombstone_preserve_upload_errors(
    sync: SyncEngine,
) -> None:
    # Case 1: Unchanged remote rev -> Skipped must NOT clear SyncDirection.Up error.
    doc = Path(sync.dropbox_path) / "notes.txt"
    doc.write_text("edited locally", encoding="utf-8")
    os.utime(doc, (1000.0, 1000.0))
    sync.local_cursor = 5000.0

    with sync._database_access():
        sync._index_table.update(_make_index_entry("/notes.txt", rev="rev1"))
        sync._sync_errors_table.update(
            SyncErrorEntry(
                dbx_path="/notes.txt",
                dbx_path_lower="/notes.txt",
                local_path=str(doc),
                direction=SyncDirection.Up,
                title="Upload failed",
                message="quota",
                type="InsufficientSpaceError",
            )
        )

    same_rev_ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/notes.txt",
        dbx_path_lower="/notes.txt",
        local_path=str(doc),
        rev="rev1",
        size=14,
        completed=0,
    )
    res = sync._create_local_entry(same_rev_ev)
    assert res.status is SyncStatus.Skipped
    assert len(sync.sync_errors_for_path("/notes.txt", direction=SyncDirection.Up)) == 1

    # Case 2: Parent folder deletion (Conflict) followed by child tombstone keeps child's Up error.
    folder = Path(sync.dropbox_path) / "proj"
    folder.mkdir()
    child = folder / "draft.bin"
    child.write_bytes(b"unsynced")
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/proj", item_type=ItemType.Folder))
        sync._index_table.update(_make_index_entry("/proj/draft.bin", rev="r1"))
        sync._sync_errors_table.update(
            SyncErrorEntry(
                dbx_path="/proj/draft.bin",
                dbx_path_lower="/proj/draft.bin",
                local_path=str(child),
                direction=SyncDirection.Up,
                title="Upload failed",
                message="server",
                type="DropboxServerError",
            )
        )

    parent_del = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/proj",
        dbx_path_lower="/proj",
        local_path=str(folder),
        size=0,
        completed=0,
    )
    child_del = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/proj/draft.bin",
        dbx_path_lower="/proj/draft.bin",
        local_path=str(child),
        size=0,
        completed=0,
    )
    assert sync._create_local_entry(parent_del).status is SyncStatus.Conflict
    assert sync._create_local_entry(child_del).status is SyncStatus.Conflict
    assert child.exists()
    assert len(sync.sync_errors_for_path("/proj/draft.bin", direction=SyncDirection.Up)) == 1


@pytest.mark.parametrize("kind", [ItemType.File, ItemType.Folder])
@pytest.mark.parametrize(
    "scenario",
    [
        "watcher", "live_scan", "startup_missing", "during_lookup",
        "startup_cleanup", "rule_removed", "gone",
    ],
)
def test_deleting_tracked_item_after_mignore_change(
    sync: SyncEngine, kind: ItemType, scenario: str
) -> None:
    """Only deliberate startup cleanup may remove a still-present ignored item."""
    target = Path(sync.dropbox_path) / "tracked"
    folder = kind is ItemType.Folder
    create = target.mkdir if folder else target.touch
    entry = _make_index_entry("/tracked", item_type=kind)
    sync._index_table.save(entry)
    Path(sync.mignore_path).write_text("tracked\n")
    sync.load_mignore_file()

    if scenario in ("startup_cleanup", "rule_removed"):
        create()
    if scenario in ("live_scan", "startup_missing", "startup_cleanup", "rule_removed"):
        with patch.object(sync, "apply_local_changes") as apply:
            sync.upload_local_changes_while_inactive(remove_ignored=scenario != "live_scan")
        events = [e for e in apply.call_args.args[0] if e.dbx_path == "/tracked"]
    else:
        deleted = DirDeletedEvent if folder else FileDeletedEvent
        events = sync._sync_events_from_fs_events([deleted(str(target))])
    assert len(events) == 1 and events[0].is_deleted

    if scenario in ("watcher", "live_scan", "startup_missing"):
        create()

    def lookup(*args: Any, **kwargs: Any) -> Mock:
        if scenario == "during_lookup":
            create()
        elif scenario == "rule_removed":
            Path(sync.mignore_path).write_text("")
            sync.load_mignore_file()
        return Mock(spec=core.FolderMetadata if folder else core.FileMetadata, id=entry.dbx_id)

    with (
        patch.object(sync.client, "get_metadata", side_effect=lookup),
        patch.object(sync.client, "list_folder_iterator", return_value=iter(())),
        patch.object(sync.client, "remove") as remove,
    ):
        sync.apply_local_changes(events)

    if scenario in ("startup_cleanup", "gone"):
        remove.assert_called_once_with("/tracked", parent_rev=None if folder else entry.rev)
        assert sync.get_index_entry("/tracked") is None
    else:
        remove.assert_not_called()
        assert sync.get_index_entry("/tracked") is not None
    assert target.exists() == (scenario != "gone")


def test_folder_deletion_skips_replacement_id_and_non_downloadable_child(
    sync: SyncEngine,
) -> None:
    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/cloud", item_type=ItemType.Folder, dbx_id="id:orig_dir")
        )

    # Replacement folder with different Dropbox ID.
    replacement_md = core.FolderMetadata(
        name="cloud",
        path_lower="/cloud",
        path_display="/cloud",
        id="id:new_replacement_dir",
        shared=False,
    )
    sync.client.get_metadata = Mock(return_value=replacement_md)  # type: ignore[method-assign]
    sync.client.remove = Mock()  # type: ignore[method-assign]
    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/cloud",
        dbx_path_lower="/cloud",
        local_path=os.path.join(sync.dropbox_path, "cloud"),
        size=0,
        completed=0,
    )
    assert sync._on_local_deleted(ev) is SyncStatus.Skipped
    sync.client.remove.assert_not_called()

    # Same folder ID, but contains a remote-only non-downloadable cloud document.
    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/cloud", item_type=ItemType.Folder, dbx_id="id:orig_dir")
        )
    same_md = core.FolderMetadata(
        name="cloud",
        path_lower="/cloud",
        path_display="/cloud",
        id="id:orig_dir",
        shared=False,
    )
    gdoc = core.FileMetadata(
        name="Spec.gdoc",
        path_lower="/cloud/spec.gdoc",
        path_display="/cloud/Spec.gdoc",
        id="id:gdoc",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev_gdoc",
        size=0,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=False,
        content_hash="",
    )
    sync.client.get_metadata = Mock(return_value=same_md)  # type: ignore[method-assign]
    list_mock = Mock(return_value=iter([core.ListFolderResult([same_md, gdoc], False, "c")]))
    sync.client.list_folder_iterator = list_mock  # type: ignore[method-assign]
    assert sync._on_local_deleted(ev) is SyncStatus.Skipped
    sync.client.remove.assert_not_called()
    assert list_mock.call_args.kwargs.get("include_non_downloadable_files") is True


def test_bounded_batch_does_not_advance_cursor_past_remaining_events(
    sync: SyncEngine,
) -> None:
    pending_file = Path(sync.dropbox_path) / "pending_1001.txt"
    pending_file.write_text("v2", encoding="utf-8")
    mtime = pending_file.stat().st_mtime
    sync.local_cursor = mtime - 10.0

    with sync._database_access():
        sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/pending_1001.txt",
                dbx_path_lower="/pending_1001.txt",
                dbx_id="id:p1001",
                item_type=ItemType.File,
                last_sync=mtime - 10.0,
                rev="r1",
            )
        )

    for i in range(10):
        sync.fs_events.local_file_event_queue.put(
            FileModifiedEvent(os.path.join(sync.dropbox_path, f"f_{i}.txt"))
        )
    sync.fs_events.local_file_event_queue.put(FileModifiedEvent(str(pending_file)))

    _, returned_cursor = sync.list_local_changes(delay=0.05, max_batch_size=5)
    assert returned_cursor == mtime - 10.0

    # Simulate pause discarding the remaining queue, then startup inactive scan.
    while not sync.fs_events.local_file_event_queue.empty():
        sync.fs_events.local_file_event_queue.get_nowait()

    sync.local_cursor = returned_cursor
    inactive_events, _ = sync._get_local_changes_while_inactive()
    assert any(ev.src_path == str(pending_file) for ev in inactive_events)


def test_download_install_detects_concurrent_replacement_and_rescans(
    sync: SyncEngine,
) -> None:
    dest = Path(sync.dropbox_path) / "race.txt"
    now = datetime.now(timezone.utc)
    md = core.FileMetadata(
        name="race.txt",
        path_lower="/race.txt",
        path_display="/race.txt",
        id="id:race",
        client_modified=now,
        server_modified=now,
        rev="rev_remote",
        size=6,
        symlink_target=None,
        shared=False,
        modified_by="dbid:user1",
        is_downloadable=True,
        content_hash="remote_hash_value",
    )

    def _fake_download(rev: str, tmp_fname: str, sync_event: SyncEvent) -> core.FileMetadata:
        Path(tmp_fname).write_bytes(b"remote")
        return md

    orig_move = __import__("maestral.sync", fromlist=["move"]).move

    def _move_then_replace(src: str, dst: str, **kwargs: Any) -> Any:
        res = orig_move(src, dst, **kwargs)
        # Simulate local editor atomically replacing dst right after installation.
        editor_tmp = Path(dst).with_suffix(".editor")
        editor_tmp.write_bytes(b"local editor replacement bytes")
        os.replace(editor_tmp, dst)
        return res

    sync.client._cached_account_info = core.FullAccount(
        account_id="dbid:" + "U" * 35,
        display_name="User",
        email="user@example.com",
        email_verified=True,
        profile_photo_url=None,
        disabled=False,
        country="US",
        locale="en",
        team=None,
        team_member_id=None,
        account_type=core.AccountType.Basic,
        root_info=core.UserRootInfo("1", "1"),
    )
    sync.client.download = _fake_download  # type: ignore[method-assign]
    rescan_mock = Mock()
    sync.rescan = rescan_mock  # type: ignore[method-assign]
    ev = SyncEvent.from_metadata(md, sync)

    with patch("maestral.sync.move", side_effect=_move_then_replace):
        sync._on_remote_file(ev)

    rescan_mock.assert_called_once_with(str(dest))
    # Hash returned for the replacement file must NOT be the stale remote hash.
    assert sync.get_local_hash(str(dest)) != "remote_hash_value"


def test_download_error_does_not_overwrite_upload_error_and_legacy_migrates(
    sync: SyncEngine, client: DropboxClient
) -> None:
    doc = Path(sync.dropbox_path) / "both.txt"
    doc.write_text("unsynced", encoding="utf-8")
    sync._handle_sync_error(
        SyncError("Upload failed", "quota", dbx_path="/both.txt", local_path=str(doc)),
        direction=SyncDirection.Up,
    )
    sync._handle_sync_error(
        SyncError("Download failed", "err", dbx_path="/both.txt", local_path=str(doc)),
        direction=SyncDirection.Down,
    )
    assert len(sync.upload_errors) == 1
    assert len(sync.download_errors) == 1
    assert len(sync.sync_errors_for_path("/both.txt", direction=SyncDirection.Up)) == 1
    assert len(sync.sync_errors_for_path("/both.txt", direction=SyncDirection.Down)) == 1

    # Skipped Unicode-only move must NOT clear upload errors.
    nfc = Path(sync.dropbox_path) / "caf\u00e9.txt"
    nfd = Path(sync.dropbox_path) / "cafe\u0301.txt"
    nfd.write_text("unsynced", encoding="utf-8")
    sync._handle_sync_error(
        SyncError("Upload failed", "quota", dbx_path="/caf\u00e9.txt", local_path=str(nfd)),
        direction=SyncDirection.Up,
    )
    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Moved,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/cafe\u0301.txt",
        dbx_path_lower="/caf\u00e9.txt",
        dbx_path_from="/caf\u00e9.txt",
        dbx_path_from_lower="/caf\u00e9.txt",
        local_path=str(nfd),
        local_path_from=str(nfc),
        size=8,
        completed=0,
    )
    res = sync._create_remote_entry(ev)
    assert res.status is SyncStatus.Skipped
    assert len(sync.sync_errors_for_path("/caf\u00e9.txt", direction=SyncDirection.Up)) == 1

    # Verify legacy 10-column sync_errors table migrates preserving existing rows.
    db_path = Path(sync.database_path)
    sync.close()
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("DROP TABLE sync_errors")
        conn.execute(
            "CREATE TABLE sync_errors ("
            "dbx_path BLOB NOT NULL, dbx_path_lower BLOB PRIMARY KEY NOT NULL, "
            "dbx_path_from BLOB, dbx_path_from_lower BLOB, local_path BLOB NOT NULL, "
            "local_path_from BLOB, direction TEXT NOT NULL, title TEXT, message TEXT, type TEXT)"
        )
        conn.execute(
            "INSERT INTO sync_errors VALUES (?, ?, NULL, NULL, ?, NULL, 'Up', 'T', 'M', 'SyncError')",
            (b"/legacy.txt", b"/legacy.txt", b"/tmp/legacy.txt"),
        )
        conn.commit()
    finally:
        conn.close()

    reopened = SyncEngine(client)
    try:
        assert len(reopened.upload_errors) == 1
        assert reopened.upload_errors[0].dbx_path_lower == "/legacy.txt"
    finally:
        reopened.close()


def test_remote_folder_delete_preserves_folder_with_unindexed_old_child(
    sync: SyncEngine,
) -> None:
    folder = Path(sync.dropbox_path) / "docs"
    folder.mkdir()
    unindexed = folder / "local_only.txt"
    unindexed.write_text("keep me", encoding="utf-8")
    os.utime(unindexed, (10.0, 10.0))
    sync.local_cursor = time.time() + 3600.0

    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/docs", item_type=ItemType.Folder, last_sync=time.time() + 3600.0)
        )

    del_ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/docs",
        dbx_path_lower="/docs",
        local_path=str(folder),
        size=0,
        completed=0,
    )
    res = sync._create_local_entry(del_ev)
    assert res.status in (SyncStatus.Skipped, SyncStatus.Conflict)
    assert unindexed.exists()


def test_list_local_changes_keeps_cursor_pinned_when_consolidation_enqueues_rescan(
    client: DropboxClient, tmp_path: Path
) -> None:
    dbx_dir = tmp_path / "dbx"
    dbx_dir.mkdir()
    engine = SyncEngine(client)
    try:
        engine.dropbox_path = str(dbx_dir)
        engine.fs_events.enable()
        target = dbx_dir / "atomic.txt"
        target.write_text("content", encoding="utf-8")

        orig_cursor = 1234.5
        engine.local_cursor = orig_cursor

        # Out-of-order Created then Deleted triggers self.rescan(path) during _clean_local_events.
        engine.fs_events.local_file_event_queue.put(FileCreatedEvent(str(target)))
        engine.fs_events.local_file_event_queue.put(FileDeletedEvent(str(target)))

        _, returned_cursor = engine.list_local_changes(delay=0.05)
        assert returned_cursor == orig_cursor
        assert not engine.fs_events.local_file_event_queue.empty()
    finally:
        engine.close()


def test_download_replacement_persists_pending_upload_across_restart_and_tombstone(
    sync: SyncEngine,
) -> None:
    dest = Path(sync.dropbox_path) / "edited.txt"
    now = datetime.now(timezone.utc)
    md = core.FileMetadata(
        name="edited.txt",
        path_lower="/edited.txt",
        path_display="/edited.txt",
        id="id:ed",
        client_modified=now,
        server_modified=now,
        rev="rev_r",
        size=6,
        symlink_target=None,
        shared=False,
        modified_by="dbid:u",
        is_downloadable=True,
        content_hash="remote_h",
    )
    sync.client._cached_account_info = core.FullAccount(
        account_id="dbid:" + "U" * 35,
        display_name="U",
        email="u@example.com",
        email_verified=True,
        profile_photo_url=None,
        disabled=False,
        country="US",
        locale="en",
        team=None,
        team_member_id=None,
        account_type=core.AccountType.Basic,
        root_info=core.UserRootInfo("1", "1"),
    )

    def _fake_download(rev: str, tmp_fname: str, sync_event: SyncEvent) -> core.FileMetadata:
        Path(tmp_fname).write_bytes(b"remote")
        return md

    orig_move = move

    def _move_then_replace_old_mtime(src: str, dst: str, **kwargs: Any) -> Any:
        res = orig_move(src, dst, **kwargs)
        editor_tmp = Path(dst).with_suffix(".editor")
        editor_tmp.write_bytes(b"older replacement")
        os.utime(editor_tmp, (100.0, 100.0))
        os.replace(editor_tmp, dst)
        return res

    sync.client.download = _fake_download  # type: ignore[method-assign]
    ev = SyncEvent.from_metadata(md, sync)
    with patch("maestral.sync.move", side_effect=_move_then_replace_old_mtime):
        sync._on_remote_file(ev)

    assert "/edited.txt" in sync._pending_uploads

    # Even with an old mtime and advanced cursor, startup inactive scan retries it.
    sync.local_cursor = time.time() + 3600.0
    events, _ = sync._get_local_changes_while_inactive(
        retry_paths_lower=set(sync._pending_uploads)
    )
    assert any(e.src_path == str(dest) for e in events)

    # And a subsequent remote tombstone preserves the local file instead of deleting it.
    tomb = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/edited.txt",
        dbx_path_lower="/edited.txt",
        local_path=str(dest),
        size=0,
        completed=0,
    )
    res = sync._create_local_entry(tomb)
    assert res.status is SyncStatus.Conflict
    assert dest.read_bytes() == b"older replacement"


def test_legacy_sync_errors_migration_is_atomic_and_surrogate_safe(
    client: DropboxClient,
) -> None:
    engine = SyncEngine(client)
    db_path = Path(engine.database_path)
    engine.close()

    raw_non_utf8 = b"/bad_\xff_name.txt"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("DROP TABLE sync_errors")
        conn.execute(
            "CREATE TABLE sync_errors ("
            "dbx_path BLOB NOT NULL, dbx_path_lower BLOB PRIMARY KEY NOT NULL, "
            "dbx_path_from BLOB, dbx_path_from_lower BLOB, local_path BLOB NOT NULL, "
            "local_path_from BLOB, direction TEXT NOT NULL, title TEXT, message TEXT, type TEXT)"
        )
        conn.execute(
            "INSERT INTO sync_errors VALUES (?, ?, NULL, NULL, ?, NULL, 'Up', 'T1', 'M1', 'SyncError')",
            (raw_non_utf8, raw_non_utf8, b"/tmp/bad_\xff_name.txt"),
        )
        conn.execute(
            "INSERT INTO sync_errors VALUES (?, ?, NULL, NULL, ?, NULL, 'Down', 'T2', 'M2', 'SyncError')",
            (b"/ok.txt", b"/ok.txt", b"/tmp/ok.txt"),
        )
        conn.commit()
    finally:
        conn.close()

    # 1. Injected failure during migration rolls back DDL and preserves all original rows.
    orig_execute = Database.execute

    def _fail_on_second_insert(self: Database, sql: str, *args: Any) -> Any:
        if sql.startswith("INSERT INTO sync_errors") and args and args[1] == b"/ok.txt":
            raise sqlite3.OperationalError("injected migration failure")
        return orig_execute(self, sql, *args)

    with (
        patch.object(Database, "execute", _fail_on_second_insert),
        pytest.raises(DatabaseError),
    ):
        SyncEngine(client)

    conn = sqlite3.connect(db_path)
    try:
        rows = conn.execute("SELECT dbx_path_lower FROM sync_errors").fetchall()
        assert {r[0] for r in rows} == {raw_non_utf8, b"/ok.txt"}
    finally:
        conn.close()

    # 2. Normal migration succeeds with non-UTF-8 surrogate bytes intact.
    reopened = SyncEngine(client)
    try:
        assert len(reopened.sync_errors) == 2
        assert {e.dbx_path_lower for e in reopened.sync_errors} == {
            os.fsdecode(raw_non_utf8),
            "/ok.txt",
        }
    finally:
        reopened.close()


def test_data_changed_and_move_preserve_or_remap_upload_retries(
    sync: SyncEngine,
) -> None:
    from maestral.exceptions import DataChangedError

    # 1. DataChangedError preserves existing Up error and adds durable pending retry.
    f = Path(sync.dropbox_path) / "live.txt"
    f.write_text("v1", encoding="utf-8")
    sync._handle_sync_error(
        SyncError("Prev error", "quota", dbx_path="/live.txt", local_path=str(f)),
        direction=SyncDirection.Up,
    )
    sync.client.get_metadata = Mock(return_value=None)  # type: ignore[method-assign]
    sync.client.upload = Mock(side_effect=DataChangedError("changed"))  # type: ignore[method-assign]
    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/live.txt",
        dbx_path_lower="/live.txt",
        local_path=str(f),
        size=2,
        completed=0,
    )
    res = sync._create_remote_entry(ev)
    assert res.status is SyncStatus.Skipped
    assert "/live.txt" in sync._pending_uploads
    assert len(sync.sync_errors_for_path("/live.txt", direction=SyncDirection.Up)) == 1

    # 2. Moving the file remaps its upload error and pending retry to the new path.
    moved_f = Path(sync.dropbox_path) / "renamed.txt"
    os.rename(f, moved_f)
    now = datetime.now(timezone.utc)
    moved_md = core.FileMetadata(
        name="renamed.txt",
        path_lower="/renamed.txt",
        path_display="/renamed.txt",
        id="id:live",
        client_modified=now,
        server_modified=now,
        rev="rev1",
        size=2,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="h1",
    )
    sync.client.move = Mock(return_value=moved_md)  # type: ignore[method-assign]
    move_ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Moved,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/renamed.txt",
        dbx_path_lower="/renamed.txt",
        dbx_path_from="/live.txt",
        dbx_path_from_lower="/live.txt",
        local_path=str(moved_f),
        local_path_from=str(f),
        size=2,
        completed=0,
    )
    move_res = sync._create_remote_entry(move_ev)
    assert move_res.status is SyncStatus.Done
    assert "/live.txt" not in sync._pending_uploads
    assert "/renamed.txt" in sync._pending_uploads
    assert len(sync.sync_errors_for_path("/live.txt", direction=SyncDirection.Up)) == 0
    assert len(sync.sync_errors_for_path("/renamed.txt", direction=SyncDirection.Up)) == 1


def test_local_folder_deletion_rechecks_cancel_during_listing_before_remove(
    sync: SyncEngine,
) -> None:
    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/dir", item_type=ItemType.Folder, dbx_id="id:dir")
        )
    folder_md = core.FolderMetadata(
        name="dir", path_lower="/dir", path_display="/dir", id="id:dir", shared=False
    )
    gen_cancel = threading.Event()

    def _listing_that_cancels(*args: Any, **kwargs: Any):
        gen_cancel.set()
        yield core.ListFolderResult([folder_md], False, "c")

    sync.client.get_metadata = Mock(return_value=folder_md)  # type: ignore[method-assign]
    sync.client.list_folder_iterator = _listing_that_cancels  # type: ignore[method-assign]
    sync.client.remove = Mock()  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/dir",
        dbx_path_lower="/dir",
        local_path=os.path.join(sync.dropbox_path, "dir"),
        size=0,
        completed=0,
    )
    with sync.bind_cancel_event(gen_cancel):
        with pytest.raises(CancelledError):
            sync._on_local_deleted(ev)
    sync.client.remove.assert_not_called()


def test_mixed_case_pending_upload_preserved_across_datachanged_startup(
    sync: SyncEngine,
) -> None:
    """Mixed-case pending upload retries are not falsely pruned on case-sensitive FS."""
    from maestral.exceptions import DataChangedError

    report = Path(sync.dropbox_path) / "Report.txt"
    report.write_bytes(b"newer local content")
    old_ts = time.time() - 3600
    os.utime(report, (old_ts, old_ts))

    sync.local_cursor = time.time() - 10
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:report",
            dbx_path_cased="/Report.txt",
            dbx_path_lower="/report.txt",
            item_type=ItemType.File,
            last_sync=sync.local_cursor,
            rev="rev-1",
            content_hash="different_hash",
            symlink_target=None,
        )
    )
    sync._pending_uploads.add("/report.txt")

    sync.client.get_metadata = Mock(return_value=None)  # type: ignore[method-assign]
    sync.client.upload = Mock(  # type: ignore[method-assign]
        side_effect=DataChangedError("Changed", "Changed while uploading", dbx_path="/Report.txt")
    )

    sync.upload_local_changes_while_inactive()

    assert "/report.txt" in sync._pending_uploads

    # Also verify an unindexed mixed-case pending retry (not yet in index) is preserved.
    unindexed = Path(sync.dropbox_path) / "UnindexedMixed.txt"
    unindexed.write_bytes(b"brand new mixed-case")
    sync._pending_uploads.add("/unindexedmixed.txt")
    sync.upload_local_changes_while_inactive()
    assert "/unindexedmixed.txt" in sync._pending_uploads


def test_replacement_detection_uses_inode_cache_and_catches_restored_mtime_edit(
    sync: SyncEngine,
) -> None:
    """Inode-keyed hash_cache lookup and ctime-forced rehash catch replacements & restored-mtime edits."""
    from maestral.core import FileMetadata

    # Case A: Index row with last_sync=None and ctime < local_cursor, but cached inode hash differs.
    dest = Path(sync.dropbox_path) / "target.txt"
    dest.write_bytes(b"replaced-file-bytes")
    old_ts = time.time() - 3600
    os.utime(dest, (old_ts, old_ts))
    actual_hash = sync.get_local_hash(str(dest))
    assert actual_hash is not None

    md = FileMetadata(
        name="target.txt",
        path_lower="/target.txt",
        path_display="/target.txt",
        id="id:target",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev-1",
        size=19,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="0" * 64,
    )
    sync.update_index_from_dbx_metadata(md)
    entry = sync.get_index_entry("/target.txt")
    assert entry is not None and entry.last_sync is None
    # Advance local_cursor past current ctime.
    sync.local_cursor = time.time() + 60

    events, _ = sync._get_local_changes_while_inactive()
    assert any(
        isinstance(e, FileModifiedEvent) and e.src_path == str(dest) for e in events
    )

    # Case B: Same-size in-place edit with restored mtime (same inode/size/mtime_ns, advanced ctime).
    same_file = Path(sync.dropbox_path) / "same_size.txt"
    same_file.write_bytes(b"AAAA")
    os.utime(same_file, (old_ts, old_ts))
    h_before = sync.get_local_hash(str(same_file))
    assert h_before is not None
    sync.local_cursor = time.time() - 5
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:same",
            dbx_path_cased="/same_size.txt",
            dbx_path_lower="/same_size.txt",
            item_type=ItemType.File,
            last_sync=time.time() - 5,
            rev="rev-s1",
            content_hash=h_before,
            symlink_target=None,
        )
    )
    # Overwrite with same length and restore exact original mtime_ns.
    orig_st = os.lstat(same_file)
    same_file.write_bytes(b"BBBB")
    os.utime(same_file, ns=(orig_st.st_atime_ns, orig_st.st_mtime_ns))

    events2, _ = sync._get_local_changes_while_inactive()
    assert any(
        isinstance(e, FileModifiedEvent) and e.src_path == str(same_file)
        for e in events2
    )


def test_r8_b1_stale_hash_and_local_path_index(
    m: Any, tmp_path: Path
) -> None:
    """B1 + Other #4: ctime/fresh-hash defeats same-inode restored-mtime edits; local_path is indexed."""
    dbx = tmp_path / "dbx_r8_b1"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R8_B1", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    # Other #4: hash_cache.local_path must use an index, not a full table scan.
    with m.sync._database_access():
        cols = {
            r["name"]
            for r in m.sync._db.execute("PRAGMA table_info(hash_cache)").fetchall()
        }
        assert {"device", "size", "mtime_ns", "ctime_ns"}.issubset(cols)
        plan_rows = m.sync._db.execute(
            "EXPLAIN QUERY PLAN SELECT * FROM hash_cache WHERE local_path = ?",
            b"/sample",
        ).fetchall()
        plan_text = " ".join(str(r["detail"]) for r in plan_rows)
        assert "idx_hash_cache_local_path" in plan_text
        assert "SCAN hash_cache" not in plan_text

    def _run_case(name: str, mode: str) -> None:
        fpath = dbx / name
        fpath.write_bytes(b"AAAA")
        hash_a = m.sync.get_local_hash(str(fpath))
        assert hash_a is not None
        orig_stat = os.lstat(fpath)
        dbx_path = f"/{name}"

        with m.sync._database_access():
            m.sync._index_table.update(
                IndexEntry(
                    dbx_path_lower=dbx_path,
                    dbx_path_cased=dbx_path,
                    dbx_id=f"id:{name}",
                    item_type=ItemType.File,
                    last_sync=100.0,
                    rev="rev-a",
                    content_hash=hash_a,
                    symlink_target=None,
                )
            )

        # Overwrite same inode in place and restore exact original mtime.
        with open(fpath, "r+b") as fh:
            fh.write(b"BBBB")
        os.utime(fpath, ns=(orig_stat.st_atime_ns, orig_stat.st_mtime_ns))

        uploaded: list[bytes] = []

        def _fake_upload(local_path: str, remote_path: str, **kwargs: Any) -> core.FileMetadata:
            data = Path(local_path).read_bytes()
            uploaded.append(data)
            h = DropboxContentHasher()
            h.update(data)
            return core.FileMetadata(
                name=Path(remote_path).name,
                path_lower=remote_path.lower(),
                path_display=remote_path,
                id=f"id:{name}",
                client_modified=datetime.now(timezone.utc),
                server_modified=datetime.now(timezone.utc),
                rev="rev-b",
                size=len(data),
                content_hash=h.hexdigest(),
                is_downloadable=True,
                symlink_target=None,
                shared=False,
                modified_by=None,
            )

        remote_md_a = core.FileMetadata(
            name=name,
            path_lower=dbx_path,
            path_display=dbx_path,
            id=f"id:{name}",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="rev-a",
            size=4,
            content_hash=hash_a,
            is_downloadable=True,
            symlink_target=None,
            shared=False,
            modified_by=None,
        )

        with (
            patch.object(
                m.sync.client,
                "get_account_info",
                return_value=Mock(account_id="dbid:R8_B1"),
            ),
            patch.object(m.sync.client, "get_metadata", return_value=remote_md_a),
            patch.object(m.sync.client, "upload", side_effect=_fake_upload),
        ):
            if mode == "live":
                ev = SyncEvent.from_file_system_event(
                    FileModifiedEvent(str(fpath)), m.sync
                )
                res = m.sync._create_remote_entry(ev)
                assert res.status == SyncStatus.Done
            elif mode == "error":
                with m.sync._database_access():
                    m.sync._sync_errors_table.update(
                        SyncErrorEntry(
                            error_key=f"up:{dbx_path}",
                            dbx_path=dbx_path,
                            dbx_path_lower=dbx_path,
                            local_path=str(fpath),
                            direction=SyncDirection.Up,
                            title="Upload failed",
                            message="retry",
                            type="SyncError",
                        )
                    )
                fs_events, _ = m.sync._get_local_changes_while_inactive(
                    retry_paths_lower={dbx_path}
                )
                assert any(e.src_path == str(fpath) for e in fs_events)
                for fe in fs_events:
                    if fe.src_path == str(fpath):
                        res = m.sync._create_remote_entry(
                            SyncEvent.from_file_system_event(fe, m.sync)
                        )
                        assert res.status == SyncStatus.Done
            else:
                m.sync._pending_uploads.add(dbx_path)
                fs_events, _ = m.sync._get_local_changes_while_inactive(
                    retry_paths_lower={dbx_path}
                )
                assert any(e.src_path == str(fpath) for e in fs_events)
                for fe in fs_events:
                    if fe.src_path == str(fpath):
                        res = m.sync._create_remote_entry(
                            SyncEvent.from_file_system_event(fe, m.sync)
                        )
                        assert res.status == SyncStatus.Done

        assert uploaded == [b"BBBB"], f"Mode {mode} failed to upload BBBB"

    _run_case("live.txt", "live")
    _run_case("err.txt", "error")
    _run_case("pend.txt", "pending")


def test_r8_other3_native_savepoint_rollback_invalidates_orm_cache(tmp_path: Path) -> None:
    """Other #3: Native SQLite SAVEPOINT + ROLLBACK TO never leaves stale objects in Manager._cache."""
    from maestral.database.orm import Column, Model
    from maestral.database.types import SqlInt, SqlString

    class SampleRow(Model):
        __tablename__ = "sample_rows"
        id = Column(SqlInt(), primary_key=True)
        val = Column(SqlString())

    db_file = tmp_path / "sp_cache.db"
    conn = sqlite3.connect(db_file)
    try:
        db = Database(conn)
        mgr = Manager(db, SampleRow)

        existing = mgr.save(SampleRow(id=1, val="v1"))
        assert mgr.get(1) is existing

        # Insert inside native SAVEPOINT, read back, then ROLLBACK TO + RELEASE.
        conn.execute("SAVEPOINT user")
        inserted = mgr.save(SampleRow(id=2, val="transient"))
        assert mgr.get(2) is not None
        mgr.update(SampleRow(id=1, val="v1-dirty"))
        conn.execute("ROLLBACK TO user")
        conn.execute("RELEASE user")

        assert inserted.id == 2  # keep strong ref alive in caller
        assert mgr.get(2) is None
        row1 = mgr.get(1)
        assert row1 is not None and row1.val == "v1"

        # Same check inside db.transaction() wrapping a native SAVEPOINT.
        with db.transaction():
            conn.execute("SAVEPOINT inner_sp")
            inserted3 = mgr.save(SampleRow(id=3, val="transient-inner"))
            assert mgr.get(3) is not None
            conn.execute("ROLLBACK TO inner_sp")
            conn.execute("RELEASE inner_sp")

        assert inserted3.id == 3
        assert mgr.get(3) is None
    finally:
        conn.close()


def test_r9_b1_unreported_edit_and_migrated_hash_cache_survive_tombstones(
    m: Any, tmp_path: Path
) -> None:
    """B1: Unreported mtime-restored edits and post-migration edits survive remote tombstones."""
    dbx = tmp_path / "dbx_r9_b1"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R9_B1", "tok")
    m.sync.dropbox_path = str(dbx)

    folder = dbx / "dir"
    folder.mkdir()
    target = folder / "doc.txt"
    target.write_bytes(b"AAAA")
    hash_a = m.sync.get_local_hash(str(target))
    assert hash_a is not None
    st_a = os.lstat(target)

    with m.sync._database_access():
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_lower="/dir",
                dbx_path_cased="/dir",
                dbx_id="id:dir",
                item_type=ItemType.Folder,
                last_sync=st_a.st_ctime + 5.0,
                rev="folder",
                content_hash="folder",
                symlink_target=None,
            )
        )
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_lower="/dir/doc.txt",
                dbx_path_cased="/dir/doc.txt",
                dbx_id="id:doc",
                item_type=ItemType.File,
                last_sync=st_a.st_ctime + 5.0,
                rev="rev-a",
                content_hash=hash_a,
                symlink_target=None,
            )
        )

    # Overwrite AAAA -> BBBB in place, restore mtime, and advance global local_cursor
    # well past ctime (simulating missed FS event + unrelated file upload).
    with open(target, "r+b") as fh:
        fh.write(b"BBBB")
    os.utime(target, ns=(st_a.st_atime_ns, st_a.st_mtime_ns))
    m.sync.local_cursor = os.lstat(target).st_ctime + 100.0
    m.sync.remote_cursor = "cursor-1"

    file_tombstone = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/dir/doc.txt",
        dbx_path_lower="/dir/doc.txt",
        local_path=str(target),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    dir_tombstone = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        dbx_path="/dir",
        dbx_path_lower="/dir",
        local_path=str(folder),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    assert m.sync._ctime_newer_than_last_sync(str(target)) is True
    assert m.sync._ctime_newer_than_last_sync(str(folder)) is True
    assert m.sync._check_download_conflict(file_tombstone).name == "LocalNewerOrIdentical"
    assert m.sync._check_download_conflict(dir_tombstone).name == "LocalNewerOrIdentical"

    # Simulate upgrading from a legacy DB without ctime_ns (dropping hash_cache):
    # inactive scan must still detect BBBB when last_sync reflects pre-edit sync time
    # even though mtime was restored and global local_cursor moved far ahead.
    with m.sync._database_access():
        doc_row = m.sync.get_index_entry("/dir/doc.txt")
        assert doc_row is not None
        doc_row.last_sync = st_a.st_ctime - 1.0
        m.sync._index_table.update(doc_row)
        m.sync._db.execute("DROP TABLE hash_cache")
        m.sync._db.execute(
            "CREATE TABLE hash_cache (inode INTEGER PRIMARY KEY, local_path BLOB NOT NULL, "
            "hash_str TEXT, mtime REAL, device INTEGER, size INTEGER, mtime_ns INTEGER)"
        )
    m.sync._create_or_load_db()
    fs_events, _ = m.sync._get_local_changes_while_inactive()
    assert any(e.src_path == str(target) for e in fs_events)


def test_r9_b2_and_other2_download_install_edit_and_ctime_cache(
    m: Any, tmp_path: Path
) -> None:
    """B2 + Other #2: In-place edit during download install is detected; clean download populates ctime_ns."""
    dbx = tmp_path / "dbx_r9_b2"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R9_B2", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    def _hash_bytes(data: bytes) -> str:
        h = DropboxContentHasher()
        h.update(data)
        return str(h.hexdigest())

    # Part A (Other #2): Clean download caches ctime_ns so next scan does NOT rehash.
    clean_data = b"CLEAN"
    clean_hash = _hash_bytes(clean_data)
    clean_md = core.FileMetadata(
        name="clean.txt",
        path_lower="/clean.txt",
        path_display="/clean.txt",
        id="id:clean",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev-c1",
        size=len(clean_data),
        content_hash=clean_hash,
        is_downloadable=True,
        symlink_target=None,
        shared=False,
        modified_by=None,
    )

    def _dl_clean(rev: str, dst: str, **kwargs: Any) -> core.FileMetadata:
        Path(dst).write_bytes(clean_data)
        return clean_md

    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(account_id="dbid:R9_B2"),
        ),
        patch.object(m.sync.client, "download", side_effect=_dl_clean),
    ):
        ev = SyncEvent.from_metadata(clean_md, m.sync)
        assert m.sync._on_remote_file(ev) == SyncStatus.Done

    clean_path = dbx / "clean.txt"
    clean_st = os.lstat(clean_path)
    with m.sync._database_access():
        cached = m.sync._hash_table.get(clean_st.st_ino)
        assert cached is not None
        assert cached.ctime_ns == clean_st.st_ctime_ns

    m.sync.local_cursor = clean_st.st_ctime + 10.0
    with patch("maestral.sync.content_hash_with_stat") as mock_hash:
        events, _ = m.sync._get_local_changes_while_inactive()
        assert events == []
        mock_hash.assert_not_called()

    # Part B (B2): In-place AAAA -> BBBB + restored mtime immediately after move().
    dl_data = b"AAAA"
    dl_hash = _hash_bytes(dl_data)
    dl_md = core.FileMetadata(
        name="race.txt",
        path_lower="/race.txt",
        path_display="/race.txt",
        id="id:race",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev-r1",
        size=len(dl_data),
        content_hash=dl_hash,
        is_downloadable=True,
        symlink_target=None,
        shared=False,
        modified_by=None,
    )

    def _dl_race(rev: str, dst: str, **kwargs: Any) -> core.FileMetadata:
        Path(dst).write_bytes(dl_data)
        return dl_md

    orig_move = move
    race_path = dbx / "race.txt"

    def _mutate_after_move(src: str, dst: str, **kwargs: Any) -> Any:
        res = orig_move(src, dst, **kwargs)
        if Path(dst) == race_path:
            st = os.lstat(race_path)
            with open(race_path, "r+b") as fh:
                fh.write(b"BBBB")
            os.utime(race_path, ns=(st.st_atime_ns, st.st_mtime_ns))
        return res

    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(account_id="dbid:R9_B2"),
        ),
        patch.object(m.sync.client, "download", side_effect=_dl_race),
        patch("maestral.sync.move", side_effect=_mutate_after_move),
    ):
        ev2 = SyncEvent.from_metadata(dl_md, m.sync)
        m.sync._on_remote_file(ev2)

    assert "/race.txt" in m.sync._pending_uploads
    tomb = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/race.txt",
        dbx_path_lower="/race.txt",
        local_path=str(race_path),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    assert m.sync._check_download_conflict(tomb).name == "Conflict"
    assert race_path.read_bytes() == b"BBBB"


def test_r10_b1_uploaded_file_allows_remote_delete_and_update(
    m: Any, tmp_path: Path
) -> None:
    """B1: Unchanged uploaded files (verified or legacy last_sync=None) accept remote delete/update."""
    dbx = tmp_path / "dbx_r10_b1"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R10_B1", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    # 1) Upload a new file via _on_local_file_modified -> update_index_from_dbx_metadata.
    f_up = dbx / "uploaded.txt"
    payload = b"unchanged-upload-v1"
    f_up.write_bytes(payload)
    h_up = _r10_hash_bytes(payload)
    md_up = core.FileMetadata(
        name="uploaded.txt",
        path_lower="/uploaded.txt",
        path_display="/uploaded.txt",
        id="id:up1",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev-u1",
        size=len(payload),
        content_hash=h_up,
        is_downloadable=True,
        symlink_target=None,
        shared=False,
        modified_by=None,
    )
    ev_up = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        dbx_path="/uploaded.txt",
        dbx_path_lower="/uploaded.txt",
        local_path=str(f_up),
        status=SyncStatus.Queued,
        size=len(payload),
        sync_time=0.0,
        completed=0,
    )
    with (
        patch.object(m.sync.client, "get_metadata", return_value=None),
        patch.object(m.sync.client, "upload", return_value=md_up),
    ):
        assert m.sync._on_local_file_modified(ev_up) is SyncStatus.Done

    entry_up = m.sync.get_index_entry("/uploaded.txt")
    assert entry_up is not None
    assert entry_up.last_sync is not None

    # 2) Also test a legacy uploaded row with last_sync=None and valid content_hash.
    f_leg = dbx / "legacy_null.txt"
    leg_data = b"legacy-v1"
    f_leg.write_bytes(leg_data)
    with m.sync._database_access():
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/legacy_null.txt",
                dbx_path_lower="/legacy_null.txt",
                dbx_id="id:leg1",
                item_type=ItemType.File,
                last_sync=None,
                rev="rev-l1",
                content_hash=_r10_hash_bytes(leg_data),
                symlink_target=None,
            )
        )

    # 3) Parent folder containing an uploaded file with last_sync=None.
    pdir = dbx / "pdir"
    pdir.mkdir()
    pf = pdir / "child.txt"
    pf_data = b"child-v1"
    pf.write_bytes(pf_data)
    with m.sync._database_access():
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/pdir",
                dbx_path_lower="/pdir",
                dbx_id="id:pdir",
                item_type=ItemType.Folder,
                last_sync=None,
                rev="folder",
                content_hash="folder",
                symlink_target=None,
            )
        )
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/pdir/child.txt",
                dbx_path_lower="/pdir/child.txt",
                dbx_id="id:pchild",
                item_type=ItemType.File,
                last_sync=None,
                rev="rev-pc1",
                content_hash=_r10_hash_bytes(pf_data),
                symlink_target=None,
            )
        )

    # 4) Negative control: locally modified uploaded file must NOT be deleted/overwritten.
    f_mod = dbx / "modified.txt"
    f_mod.write_bytes(b"orig-m")
    with m.sync._database_access():
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/modified.txt",
                dbx_path_lower="/modified.txt",
                dbx_id="id:mod1",
                item_type=ItemType.File,
                last_sync=None,
                rev="rev-m1",
                content_hash=_r10_hash_bytes(b"orig-m"),
                symlink_target=None,
            )
        )
    f_mod.write_bytes(b"edit-m")

    # Restart before applying remote changes.
    m.sync.reload_cached_config()

    # Remote deletion of unchanged uploaded file -> Done, deleted, index removed.
    tomb_up = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/uploaded.txt",
        dbx_path_lower="/uploaded.txt",
        local_path=str(f_up),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    res_up = m.sync._create_local_entry(tomb_up)
    assert res_up.status is SyncStatus.Done
    assert not f_up.exists()
    assert m.sync.get_index_entry("/uploaded.txt") is None

    # Remote parent directory tombstone -> Done, parent and unchanged child deleted.
    tomb_dir = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        dbx_path="/pdir",
        dbx_path_lower="/pdir",
        local_path=str(pdir),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    res_dir = m.sync._create_local_entry(tomb_dir)
    assert res_dir.status is SyncStatus.Done
    assert not pdir.exists()
    assert m.sync.get_index_entry("/pdir") is None

    # Remote content update on unchanged legacy_null.txt -> Done, zero conflicted copies.
    v2_data = b"legacy-v2-remote"
    md_v2 = core.FileMetadata(
        name="legacy_null.txt",
        path_lower="/legacy_null.txt",
        path_display="/legacy_null.txt",
        id="id:leg1",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev-l2",
        size=len(v2_data),
        content_hash=_r10_hash_bytes(v2_data),
        is_downloadable=True,
        symlink_target=None,
        shared=False,
        modified_by=None,
    )

    def _dl_v2(rev: str, dst: str, **kwargs: Any) -> core.FileMetadata:
        Path(dst).write_bytes(v2_data)
        return md_v2

    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(account_id="dbid:R10_B1"),
        ),
        patch.object(m.sync.client, "download", side_effect=_dl_v2),
    ):
        res_upd = m.sync._create_local_entry(SyncEvent.from_metadata(md_v2, m.sync))
    assert res_upd.status is SyncStatus.Done
    assert f_leg.read_bytes() == v2_data
    assert not list(dbx.glob("*conflicted copy*"))

    # Locally modified file MUST reject remote tombstone and survive on disk.
    tomb_mod = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/modified.txt",
        dbx_path_lower="/modified.txt",
        local_path=str(f_mod),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    res_mod = m.sync._create_local_entry(tomb_mod)
    assert res_mod.status is SyncStatus.Skipped
    assert f_mod.read_bytes() == b"edit-m"


def test_r11_b2_recursive_tombstone_rescues_concurrent_edits_replacements_and_new_files(
    m: Any, tmp_path: Path
) -> None:
    """B2: Remote folder tombstone detaches and re-verifies, rescuing concurrent edits/replacements/new files."""
    dbx = tmp_path / "dbx_r11_b2"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R11_B2", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    orig_chs = __import__(
        "maestral.sync", fromlist=["content_hash_with_stat"]
    ).content_hash_with_stat

    for case in ("in_place_edit", "atomic_replace", "new_child_and_dir"):
        d = dbx / f"dir_{case}"
        d.mkdir()
        fa = d / "a.txt"
        fb = d / "b.txt"
        fa.write_bytes(b"alpha-v1")
        fb.write_bytes(b"beta-v1")
        with m.sync._database_access():
            m.sync._index_table.update(
                _make_index_entry(f"/dir_{case}", item_type=ItemType.Folder, last_sync=9999999999.0)
            )
            m.sync._index_table.update(
                IndexEntry(
                    dbx_path_cased=f"/dir_{case}/a.txt",
                    dbx_path_lower=f"/dir_{case}/a.txt",
                    dbx_id=f"id:a:{case}",
                    item_type=ItemType.File,
                    last_sync=9999999999.0,
                    rev="r1",
                    content_hash=_r10_hash_bytes(b"alpha-v1"),
                    symlink_target=None,
                )
            )
            m.sync._index_table.update(
                IndexEntry(
                    dbx_path_cased=f"/dir_{case}/b.txt",
                    dbx_path_lower=f"/dir_{case}/b.txt",
                    dbx_id=f"id:b:{case}",
                    item_type=ItemType.File,
                    last_sync=9999999999.0,
                    rev="r1",
                    content_hash=_r10_hash_bytes(b"beta-v1"),
                    symlink_target=None,
                )
            )

        mutated = {"done": False}
        seen_live: set[str] = set()

        def _race_during_verify(
            p: str,
            _case: str = case,
            _d: Path = d,
            _fa: Path = fa,
            _fb: Path = fb,
            _mutated: dict[str, bool] = mutated,
            _seen: set[str] = seen_live,
        ) -> Any:
            res = orig_chs(p)
            # Trigger race after the second live file is hashed inside _ctime_newer_than_last_sync.
            if "tombstone_cleanup" not in str(p) and Path(p) in (_fa, _fb):
                _seen.add(Path(p).name)
                if len(_seen) == 2 and not _mutated["done"]:
                    _mutated["done"] = True
                    if _case == "in_place_edit":
                        _fa.write_bytes(b"alpha-CONCURRENT-EDIT")
                    elif _case == "atomic_replace":
                        tmp_rep = _d / ".tmp_rep"
                        tmp_rep.write_bytes(b"alpha-ATOMIC-REPLACE")
                        os.replace(tmp_rep, _fa)
                    elif _case == "new_child_and_dir":
                        (_d / "c_new.txt").write_bytes(b"brand-new")
                        (_d / "empty_new_dir").mkdir()
            return res

        tomb = SyncEvent(
            direction=SyncDirection.Down,
            item_type=ItemType.Folder,
            change_type=ChangeType.Removed,
            dbx_path=f"/dir_{case}",
            dbx_path_lower=f"/dir_{case}",
            local_path=str(d),
            status=SyncStatus.Queued,
            size=0,
            sync_time=0.0,
            completed=0,
        )
        with patch("maestral.sync.content_hash_with_stat", side_effect=_race_during_verify):
            res = m.sync._create_local_entry(tomb)

        assert mutated["done"] is True
        assert res.status is SyncStatus.Conflict
        assert not fb.exists()
        if case == "in_place_edit":
            assert fa.read_bytes() == b"alpha-CONCURRENT-EDIT"
        elif case == "atomic_replace":
            assert fa.read_bytes() == b"alpha-ATOMIC-REPLACE"
        else:
            assert (d / "c_new.txt").read_bytes() == b"brand-new"
            assert (d / "empty_new_dir").is_dir()


def test_cold_hash_cache_upgrade_avoids_full_disk_rehash(
    m: Any, tmp_path: Path
) -> None:
    """Upgrading legacy hash_cache (cold cache) does NOT re-hash untouched files during startup scan."""
    dbx = tmp_path / "dbx_cold_cache"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:COLD_1", "tok")
    m.sync.dropbox_path = str(dbx)

    untouched = dbx / "untouched.txt"
    untouched.write_bytes(b"stable-bytes")
    st_u = os.lstat(untouched)

    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/untouched.txt",
                rev="r1",
                last_sync=st_u.st_ctime + 5.0,
                content_hash_val=_r10_hash_bytes(b"stable-bytes"),
            )
        )
        # Simulate v2.2.1 -> v2.3.0 schema migration dropping hash_cache.
        m.sync._db.execute("DROP TABLE hash_cache")
        m.sync._db.execute(
            "CREATE TABLE hash_cache (inode INTEGER PRIMARY KEY, local_path BLOB NOT NULL, "
            "hash_str TEXT, mtime REAL, device INTEGER, size INTEGER, mtime_ns INTEGER)"
        )
    m.sync._create_or_load_db()
    m.sync.local_cursor = st_u.st_ctime + 5.0

    with patch("maestral.sync.content_hash_with_stat") as mock_hash:
        events, _ = m.sync._get_local_changes_while_inactive()
    assert events == []
    mock_hash.assert_not_called()


@pytest.mark.parametrize("old_type", [ItemType.File, ItemType.Folder])
def test_inactive_type_replacement_with_preserved_mtime(
    sync: SyncEngine, old_type: ItemType
) -> None:
    path = Path(sync.dropbox_path) / "Replaced"
    if old_type is ItemType.File:
        path.mkdir()
        new_type = ItemType.Folder
    else:
        path.write_text("replacement")
        new_type = ItemType.File
    os.utime(path, (100, 100))
    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/Replaced", item_type=old_type, last_sync=200)
        )
    events, _ = sync._get_local_changes_while_inactive()
    changes = sync._sync_events_from_fs_events(sync._clean_local_events(events))
    # Conversion hashes in parallel. Only the application order is guaranteed.
    with patch.object(sync, "_create_remote_entry", side_effect=lambda e: e):
        applied = sync.apply_local_changes(changes)
    assert [(e.change_type, e.item_type) for e in applied] == [
        (ChangeType.Removed, old_type),
        (ChangeType.Added, new_type),
    ]


def test_download_cancelled_while_waiting_for_sync_lock(sync: SyncEngine) -> None:
    cancel = threading.Event()
    with (
        sync.bind_cancel_event(cancel),
        patch.object(sync, "sync_lock") as lock,
        patch.object(sync._state, "set_many") as write,
        patch.object(sync, "list_remote_changes_iterator") as fetch,
    ):
        lock.__enter__.side_effect = cancel.set
        with pytest.raises(CancelledError):
            sync.download_sync_cycle()
    write.assert_not_called()
    fetch.assert_not_called()


def test_inactive_deletions_across_index_pages(sync: SyncEngine) -> None:
    root = Path(sync.dropbox_path)
    with sync._database_access(), sync._db.transaction():
        for i in range(501):
            sync._index_table.update(_make_index_entry(f"/Lost{i:03d}"))
        for folder in ("Kept", "Missing"):
            sync._index_table.update(
                _make_index_entry(f"/{folder}", item_type=ItemType.Folder)
            )
    (root / "Kept").mkdir()
    events, _ = sync._get_local_changes_while_inactive()
    assert events == [
        *(FileDeletedEvent(str(root / f"Lost{i:03d}")) for i in range(501)),
        DirDeletedEvent(str(root / "Missing")),
    ]


def test_inactive_type_replacement_matches_old_folder_ignore_only(sync: SyncEngine) -> None:
    root = Path(sync.dropbox_path)
    (root / ".mignore").write_text("Replaced/\n")
    sync.load_mignore_file()
    path = root / "Replaced"
    path.write_text("replacement")
    with sync._database_access():
        sync._index_table.update(
            _make_index_entry("/Replaced", item_type=ItemType.Folder)
        )
    events, _ = sync._get_local_changes_while_inactive()
    assert [e for e in events if e.src_path == str(path)] == [
        DirDeletedEvent(str(path)),
        FileCreatedEvent(str(path)),
    ]


def test_scan_root_spelling_and_boundaries(sync: SyncEngine) -> None:
    root = sync.dropbox_path
    assert sync.to_dbx_path(root) == "/"
    assert sync.to_dbx_path(os.fsencode(root + "/Mixed/Child")) == "/Mixed/Child"
    assert sync.to_dbx_path(root + "//Mixed/") == "/Mixed/"
    with pytest.raises(ValueError):
        sync.to_dbx_path(root + "-sibling/Child")
    with patch.object(sync, "_is_fs_case_sensitive", False):
        assert sync.to_dbx_path(root.swapcase() + "/Mixed") == "/Mixed"
