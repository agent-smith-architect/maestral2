"""Regression tests for Maestral2 v2.3.0 data-safety, security, and reliability fixes."""

from __future__ import annotations

import errno
import logging
import os
import sqlite3
import stat
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest
from dropbox import exceptions as dbx_exceptions
from dropbox import files as dbx_files
from keyrings.alt.file import PlaintextKeyring
from watchdog.events import (
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
)

from maestral import core
from maestral.autostart import AutoStartSystemd, _format_systemd_command
from maestral.client import DropboxClient
from maestral.config import (
    MaestralConfig,
    MaestralState,
    remove_configuration,
    validate_config_name,
)
from maestral.core import FileMetadata
from maestral.daemon import (
    _create_rpc_facade,
    deserialize_api_types,
    serialize_api_types,
)
from maestral.database.core import Database
from maestral.database.orm import Manager
from maestral.database.query import PathTreeQuery
from maestral.errorhandling import convert_api_errors
from maestral.exceptions import (
    CancelledError,
    DatabaseError,
    DataCorruptionError,
    DropboxAuthError,
    KeyringAccessError,
    MaestralApiError,
    NoDropboxDirError,
    SyncError,
)
from maestral.keyring import CredentialStorage
from maestral.main import Maestral
from maestral.models import (
    ChangeType,
    IndexEntry,
    ItemType,
    SyncDirection,
    SyncErrorEntry,
    SyncEvent,
    SyncStatus,
)
from maestral.sync import SyncEngine, do_parallel
from maestral.utils.appdirs import get_conf_path, get_data_path, get_runtime_path
from maestral.utils.hashing import DropboxContentHasher
from maestral.utils.path import content_hash, move, rename_noreplace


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


# ---- P0.1: move_dropbox_directory missing source ------------------------------------


def test_move_dropbox_directory_refuses_missing_source(
    m: Maestral, tmp_path: Path
) -> None:
    missing_dir = tmp_path / "vanished_dropbox"
    target_dir = tmp_path / "moved_dropbox"
    m.sync.dropbox_path = str(missing_dir)

    with (
        patch.object(m, "_check_linked"),
        patch.object(m, "_check_dropbox_dir"),
        pytest.raises(NoDropboxDirError, match="missing"),
    ):
        m.move_dropbox_directory(str(target_dir))

    assert not target_dir.exists()


def test_move_dropbox_directory_rejects_moving_into_itself(
    m: Maestral, tmp_path: Path
) -> None:
    dbx_dir = tmp_path / "Dropbox"
    dbx_dir.mkdir()
    m.sync.dropbox_path = str(dbx_dir)

    with (
        patch.object(m, "_check_linked"),
        patch.object(m, "_check_dropbox_dir"),
        pytest.raises(ValueError, match="inside itself"),
    ):
        m.move_dropbox_directory(str(dbx_dir / "nested"))


# ---- P0.2: remote deletion preserves local items with unresolved upload errors ------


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


# ---- P0.3: selective sync rejects root, empty, and traversal paths ------------------


@pytest.mark.parametrize(
    "bad_path",
    ["/", "//", "///", "", "/.", "/..", "/foo/..", "/foo/./bar", "relative", "/a\x00b"],
)
def test_exclude_items_rejects_root_and_traversal(
    m: Maestral, tmp_path: Path, bad_path: str
) -> None:
    dbx_dir = tmp_path / "Dropbox"
    dbx_dir.mkdir()
    marker = dbx_dir / "keep.txt"
    marker.write_text("safe", encoding="utf-8")
    m.sync.dropbox_path = str(dbx_dir)

    with (
        patch.object(m, "_check_linked"),
        patch.object(m, "_check_dropbox_dir"),
        pytest.raises(ValueError),
    ):
        m.exclude_items(bad_path)

    with pytest.raises(ValueError):
        m._remove_after_excluded(bad_path)

    assert dbx_dir.is_dir()
    assert marker.exists()


# ---- P0.4: linked test destructive account-ID safeguard -----------------------------


def test_linked_test_account_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib.util

    conftest_path = Path(__file__).resolve().parents[1] / "linked" / "conftest.py"
    spec = importlib.util.spec_from_file_location("_linked_conftest_test", conftest_path)
    assert spec and spec.loader
    # Load only the guard function cleanly without executing relative lock import.
    source = conftest_path.read_text(encoding="utf-8")
    assert "MAESTRAL_LINKED_TEST_ALLOW_DESTRUCTIVE" in source
    assert "MAESTRAL_LINKED_TEST_ACCOUNT_ID" in source

    fake_client = Mock()
    fake_client.get_account_info.return_value = Mock(account_id="dbid:REAL_PROD")

    ns: dict[str, object] = {"os": os, "DropboxClient": DropboxClient}
    guard_src = source[
        source.index("DESTRUCTIVE_OPT_IN_ENV"):source.index("@pytest.fixture")
    ]
    exec(compile(guard_src, str(conftest_path), "exec"), ns)
    guard = ns["require_verified_test_account"]

    monkeypatch.delenv("MAESTRAL_LINKED_TEST_ALLOW_DESTRUCTIVE", raising=False)
    monkeypatch.delenv("MAESTRAL_LINKED_TEST_ACCOUNT_ID", raising=False)
    with pytest.raises(RuntimeError, match="ALLOW_DESTRUCTIVE"):
        guard(fake_client)  # type: ignore[operator]

    monkeypatch.setenv("MAESTRAL_LINKED_TEST_ALLOW_DESTRUCTIVE", "1")
    with pytest.raises(RuntimeError, match="ACCOUNT_ID"):
        guard(fake_client)  # type: ignore[operator]

    monkeypatch.setenv("MAESTRAL_LINKED_TEST_ACCOUNT_ID", "dbid:DEDICATED_TEST")
    with pytest.raises(RuntimeError, match="does not match"):
        guard(fake_client)  # type: ignore[operator]

    fake_client.get_account_info.return_value = Mock(account_id="dbid:DEDICATED_TEST")
    assert guard(fake_client) == "dbid:DEDICATED_TEST"  # type: ignore[operator]


# ---- P1.1: unindexed local deletions & folder deletions with newer remote children --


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


# ---- P1.2: case-only and Unicode-only renames ---------------------------------------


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


# ---- P1.3: failed uploads persist and retry across restart --------------------------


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


# ---- P1.4: strict move propagates FileNotFoundError & case change checks move -------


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


# ---- P1.5: team folder metadata failure preserves local folder ----------------------


def test_share_dir_none_preserves_local_folder(sync: SyncEngine) -> None:
    folder = Path(sync.dropbox_path) / "SharedProj"
    folder.mkdir()
    unsynced = folder / "local_notes.txt"
    unsynced.write_text("keep me", encoding="utf-8")

    sync.client._is_team_space = True
    sync.client.share_dir = Mock(return_value=None)  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.Folder,
        change_type=ChangeType.Added,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/SharedProj",
        dbx_path_lower="/sharedproj",
        local_path=str(folder),
        size=0,
        completed=0,
    )

    with pytest.raises(SyncError, match="confirm shared folder"):
        sync._on_local_folder_created(ev)

    assert unsynced.exists()
    assert unsynced.read_text(encoding="utf-8") == "keep me"


# ---- P1.6: SQLite transient lock does not delete DB; corrupt DB quarantines ---------


def test_sqlite_transient_lock_does_not_delete_database(client: DropboxClient) -> None:
    engine = SyncEngine(client)
    db_path = Path(engine.database_path)
    with engine._database_access():
        engine._index_table.update(_make_index_entry("/keep.txt", rev="r1"))
    engine.remote_cursor = "cursor-keep"
    engine.close()
    assert db_path.exists()

    with (
        patch.object(
            SyncEngine,
            "_create_or_load_db",
            side_effect=DatabaseError(
                "Database transaction error",
                "locked",
                sqlite_errorcode=sqlite3.SQLITE_BUSY,
            ),
        ),
        pytest.raises(DatabaseError),
    ):
        SyncEngine(client)

    reopened = SyncEngine(client)
    try:
        assert reopened.remote_cursor == "cursor-keep"
        assert reopened.get_index_entry("/keep.txt") is not None
    finally:
        reopened.close()


def test_sqlite_malformed_json_error_not_treated_as_db_corruption() -> None:
    from maestral.sync import _is_corrupt_db_error

    conn = sqlite3.connect(":memory:")
    try:
        with pytest.raises(sqlite3.OperationalError) as exc_info:
            conn.execute("SELECT json('not valid json')")
        assert "malformed" in str(exc_info.value).lower()
        assert _is_corrupt_db_error(exc_info.value) is False
    finally:
        conn.close()


def test_corrupt_db_quarantine_failure_preserves_db_and_cursors(
    client: DropboxClient,
) -> None:
    engine = SyncEngine(client)
    db_path = Path(engine.database_path)
    engine.remote_cursor = "cursor-before-corrupt"
    engine.local_cursor = 12345.0
    engine.close()

    corrupt_bytes = b"not a sqlite database at all"
    db_path.write_bytes(corrupt_bytes)

    with (
        patch("maestral.sync.os.replace", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(DatabaseError, match="quarantine"),
    ):
        SyncEngine(client)

    # Original file and saved cursors must remain untouched when quarantine fails.
    assert db_path.read_bytes() == corrupt_bytes
    assert client._state.get("sync", "cursor") == "cursor-before-corrupt"
    assert client._state.get("sync", "lastsync") == 12345.0


# ---- P1.7: typed IPC serialization, RPC facade restriction, runtime dir perms -------


def test_typed_ipc_serialization_and_rejection() -> None:
    now = datetime(2026, 12, 12, 10, 0, tzinfo=timezone.utc)
    fm = core.FileMetadata(
        name="report.pdf",
        path_lower="/report.pdf",
        path_display="/report.pdf",
        id="id:1",
        client_modified=now,
        server_modified=now,
        rev="abc",
        size=100,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="h",
    )
    payload = serialize_api_types(fm)
    assert "object" not in payload
    restored = deserialize_api_types("FileMetadata", payload)
    assert restored == fm

    db_err = DatabaseError("title", "msg", sqlite_errorcode=sqlite3.SQLITE_CORRUPT)
    err_restored = deserialize_api_types("DatabaseError", serialize_api_types(db_err))
    assert isinstance(err_restored, DatabaseError)
    assert err_restored.sqlite_errorcode == sqlite3.SQLITE_CORRUPT

    # Reject unknown classes and legacy pickle payloads.
    with pytest.raises(ValueError):
        deserialize_api_types("Popen", {"object": b"bad"})
    with pytest.raises(ValueError):
        deserialize_api_types("FileMetadata", {"object": b"legacy-pickle"})


def test_rpc_facade_hides_internal_attributes(m: Maestral) -> None:
    facade = _create_rpc_facade(m)
    assert facade.config_name == m.config_name
    assert not hasattr(facade, "close")
    assert not hasattr(facade, "cred_storage")
    assert not hasattr(facade, "client")
    assert not hasattr(facade, "sync")


def test_runtime_dir_enforces_private_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform != "linux":
        pytest.skip("XDG_RUNTIME_DIR mode check targets Linux")
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    runtime_dir = Path(get_runtime_path("maestral"))
    assert stat.S_IMODE(runtime_dir.stat().st_mode) == 0o700


# ---- P1.8: relink rejects different account & unlink clears linked state ------------


def test_relink_rejects_different_account_id_without_mutating_state() -> None:
    from dropbox import (
        common as dbx_common,
        users as dbx_users,
        users_common as dbx_users_common,
    )

    acc_a = "dbid:" + "A" * 35
    acc_b = "dbid:" + "B" * 35

    cred_storage = CredentialStorage("test-config")
    cred_storage.save_creds(acc_a, "old-refresh")
    c = DropboxClient("test-config", cred_storage)
    try:
        c._state.set("account", "email", "orig@example.com")
        c._state.set("account", "display_name", "Orig User")
        c._namespace_id = "ns_orig"
        prev_dbx = Mock()
        c._dbx = prev_dbx
        c._dbx_base = prev_dbx

        wrong_raw = dbx_users.FullAccount(
            account_id=acc_b,
            name=dbx_users.Name(
                given_name="Other",
                surname="User",
                familiar_name="Other",
                display_name="Other User",
                abbreviated_name="OU",
            ),
            email="other@example.com",
            email_verified=True,
            disabled=False,
            locale="en",
            referral_link="https://db.tt/x",
            is_paired=False,
            account_type=dbx_users_common.AccountType.basic,
            root_info=dbx_common.UserRootInfo(
                root_namespace_id="ns_other", home_namespace_id="ns_other"
            ),
        )
        cand_sdk = Mock()
        cand_sdk.users_get_current_account.return_value = wrong_raw

        with (
            patch.object(c, "_build_sdk", return_value=(cand_sdk, cand_sdk)),
            pytest.raises(DropboxAuthError, match="different Dropbox account"),
        ):
            c.link(refresh_token="new-refresh")

        assert cred_storage.account_id == acc_a
        assert c._state.get("account", "email") == "orig@example.com"
        assert c._state.get("account", "display_name") == "Orig User"
        assert c._namespace_id == "ns_orig"
        assert c._dbx is prev_dbx
        assert cand_sdk.close.call_count >= 1

        # Also verify credential save failure leaves live SDK/state untouched.
        same_raw = dbx_users.FullAccount(
            account_id=acc_a,
            name=wrong_raw.name,
            email="new@example.com",
            email_verified=True,
            disabled=False,
            locale="en",
            referral_link="https://db.tt/x",
            is_paired=False,
            account_type=dbx_users_common.AccountType.basic,
            root_info=dbx_common.UserRootInfo(
                root_namespace_id="ns_new", home_namespace_id="ns_new"
            ),
        )
        cand_sdk2 = Mock()
        cand_sdk2.users_get_current_account.return_value = same_raw
        cand_sdk2.with_path_root.return_value = cand_sdk2
        with (
            patch.object(c, "_build_sdk", return_value=(cand_sdk2, cand_sdk2)),
            patch.object(
                cred_storage, "save_creds", side_effect=KeyringAccessError("locked", "err")
            ),
            pytest.raises(KeyringAccessError),
        ):
            c.link(refresh_token="new-refresh")

        assert c._state.get("account", "email") == "orig@example.com"
        assert c._namespace_id == "ns_orig"
        assert c._dbx is prev_dbx
        assert cand_sdk2.close.call_count >= 1
    finally:
        c.close()
        cred_storage.delete_creds()
        remove_configuration("test-config")


def test_unlink_leaves_client_unlinked() -> None:
    cred_storage = CredentialStorage("test-config")
    cred_storage.save_creds("dbid:A", "tok")
    c = DropboxClient("test-config", cred_storage)
    try:
        fake_dbx = Mock()
        c._dbx = fake_dbx
        c._dbx_base = fake_dbx
        c.unlink()
        assert not c.linked
        assert c._dbx is None
        assert c._dbx_base is None
    finally:
        remove_configuration("test-config")


# ---- P1.9: exact profile cleanup & config name validation ---------------------------


def test_remove_configuration_does_not_delete_prefix_sibling() -> None:
    MaestralConfig("work").save()
    MaestralState("work").save()
    MaestralConfig("work2").save()
    MaestralState("work2").save()

    data_dir = Path(get_data_path("maestral"))
    conf_backups = Path(get_conf_path("maestral")) / "backups"
    conf_backups.mkdir(exist_ok=True)

    (data_dir / "work.db").write_bytes(b"1")
    (data_dir / "work.migration.json").write_text("{}", encoding="utf-8")
    (data_dir / "work2.db").write_bytes(b"2")
    (data_dir / "work2.db-wal").write_bytes(b"2")
    (data_dir / "work2.migration.json").write_text("{}", encoding="utf-8")
    (conf_backups / "work2..ini.bak").write_text("keep", encoding="utf-8")

    try:
        remove_configuration("work")

        assert not (data_dir / "work.db").exists()
        assert (data_dir / "work.migration.json").exists()
        assert (data_dir / "work2.db").exists()
        assert (data_dir / "work2.db-wal").exists()
        assert (data_dir / "work2.migration.json").exists()
        assert (conf_backups / "work2..ini.bak").exists()
    finally:
        remove_configuration("work", remove_migration_journal=True)
        remove_configuration("work2", remove_migration_journal=True)


@pytest.mark.parametrize("bad_name", ["", " ", "a b", ".", "..", "a/b", "a\\b", "a\x00b"])
def test_validate_config_name_rejects_invalid(bad_name: str) -> None:
    with pytest.raises(ValueError):
        validate_config_name(bad_name)


# ---- P1.10: UploadSessionAppendError dispatch & replayable upload body --------------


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


# ---- P1.11: obsolete worker generation & cancellable/bounded waits ------------------


def test_obsolete_worker_error_does_not_stop_replacement_session(m: Maestral) -> None:
    m.manager._generation = 2
    m.manager.running.set()
    old_running = threading.Event()
    old_autostart = threading.Event()

    with patch.object(m.manager, "stop") as mock_stop:
        with m.manager._handle_sync_thread_errors(
            old_running, old_autostart, generation=1
        ):
            raise RuntimeError("stale worker failure")
        mock_stop.assert_not_called()

    assert m.manager.running.is_set()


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


# ---- P2.2, P2.3, P2.4, P2.6, P2.7, P2.8, P2.11, P2.12, P3.1, P3.3 ------------------


def test_database_transaction_rollback_and_orm_cache_refresh() -> None:
    conn = sqlite3.connect(":memory:")
    db = Database(conn)
    mgr = Manager(db, IndexEntry)
    entry1 = _make_index_entry("/a.txt", rev="1")
    mgr.save(entry1)
    assert mgr.get("/a.txt") is entry1

    # P2.3: updating with a fresh instance refreshes weakref cache.
    entry2 = _make_index_entry("/a.txt", rev="2")
    mgr.update(entry2)
    fetched = mgr.get("/a.txt")
    assert fetched is not None
    assert fetched.rev == "2"

    # P2.2: transaction rollback undoes earlier statements atomically.
    with pytest.raises(RuntimeError):
        with db.transaction():
            mgr.save(_make_index_entry("/b.txt", rev="1"))
            raise RuntimeError("boom")
    mgr.clear_cache()
    assert mgr.get("/b.txt") is None
    db.close()


def test_path_tree_query_uses_index_and_respects_boundaries() -> None:
    conn = sqlite3.connect(":memory:")
    db = Database(conn)
    mgr = Manager(db, IndexEntry)
    for p in ("/foo", "/foo/a.txt", "/foo/caf\u00e9.txt", "/foo-bar", "/foo.txt", "/foo0", "/foobar"):
        mgr.save(_make_index_entry(p))

    q = PathTreeQuery(IndexEntry.dbx_path_lower, "/foo")
    clause, args = q.clause()
    plan = " ".join(
        row[3]
        for row in conn.execute(
            f"EXPLAIN QUERY PLAN SELECT * FROM 'index' WHERE {clause}", args
        ).fetchall()
    )
    assert "SEARCH" in plan
    assert "SCAN" not in plan

    matched = {e.dbx_path_lower for e in mgr.select(q)}
    assert matched == {"/foo", "/foo/a.txt", "/foo/caf\u00e9.txt"}
    db.close()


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


def test_clean_cache_dir_does_not_deadlock_from_worker_thread(
    sync: SyncEngine,
) -> None:
    # Place a regular file at file_cache_path to force clean_cache_dir() from worker.
    Path(sync.file_cache_path).write_text("collision", encoding="utf-8")
    done = threading.Event()
    err: list[BaseException] = []

    def worker() -> None:
        try:
            sync.ensure_cache_dir_present()
        except BaseException as exc:
            err.append(exc)
        finally:
            done.set()

    with sync.sync_lock:
        t = threading.Thread(target=worker)
        t.start()
        assert done.wait(timeout=3.0), "ensure_cache_dir_present deadlocked on sync_lock"
        t.join(timeout=1.0)

    assert not err
    assert Path(sync.file_cache_path).is_dir()


def test_do_parallel_bounds_in_flight_futures() -> None:
    results = sorted(do_parallel(lambda x: x * 2, list(range(100))))
    assert results == [x * 2 for x in range(100)]


def test_systemd_command_quoting_and_reload_failure(tmp_path: Path) -> None:
    formatted = _format_systemd_command(
        ["/opt/my dir/maestral%2", "start", "--config-name", "%i"],
        specifier_indices={3},
    )
    assert formatted == '"/opt/my dir/maestral%%2" start --config-name %i'

    with patch("maestral.autostart.get_data_path", return_value=str(tmp_path / "u.service")):
        backend = AutoStartSystemd("maestral-daemon@test.service", "/usr/bin/maestral")
        fail_res = Mock(returncode=1, stderr="bus error", stdout="")
        with (
            patch("maestral.autostart.subprocess.run", return_value=fail_res),
            pytest.raises(MaestralApiError, match="reload systemd"),
        ):
            backend.enable()


def test_dropbox_content_hasher_copy_is_independent() -> None:
    h = DropboxContentHasher()
    h.update(b"hello ")
    h_copy = h.copy()
    h.update(b"world")
    h_copy.update(b"maestral2")

    assert h.hexdigest() != h_copy.hexdigest()
    assert h_copy.digest_size == h.digest_size


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX FIFO only")
def test_load_mignore_skips_fifo_and_scandir_propagates_permission_error(
    sync: SyncEngine,
) -> None:
    fifo = Path(sync.mignore_path)
    if fifo.exists():
        fifo.unlink()
    os.mkfifo(fifo)
    try:
        # Must return immediately without hanging on FIFO open.
        sync.load_mignore_file()
        assert len(sync.mignore_rules.patterns) == 0
    finally:
        fifo.unlink()

    class _BadEntry:
        name = "secret"
        path = os.path.join(sync.dropbox_path, "secret")

        def stat(self, *, follow_symlinks: bool = False):
            raise PermissionError(errno.EACCES, "denied", self.path)

    class _FakeScandir:
        def __enter__(self):
            return iter([_BadEntry()])

        def __exit__(self, *args):
            return False

    with (
        patch("maestral.sync.os.scandir", return_value=_FakeScandir()),
        pytest.raises(PermissionError),
    ):
        list(sync._scandir_with_ignore(sync.dropbox_path))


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


def test_iter_index_paginates_across_batches(sync: SyncEngine) -> None:
    expected = [f"/item_{i:02d}.txt" for i in range(7)]
    with sync._database_access():
        for path in expected:
            sync._index_table.update(_make_index_entry(path))

    seen = [entry.dbx_path_lower for entry in sync.iter_index(batch_size=2)]
    assert seen == expected


def test_transaction_rollback_clears_manager_cache(sync: SyncEngine) -> None:
    original = _make_index_entry("/rollback.txt", rev="rev1")
    with sync._database_access():
        sync._index_table.update(original)

    updated = _make_index_entry("/rollback.txt", rev="rev2")
    with pytest.raises(RuntimeError, match="boom"):
        with sync._database_access():
            with sync._db.transaction():
                sync._index_table.update(updated)
                raise RuntimeError("boom")

    entry = sync.get_index_entry("/rollback.txt")
    assert entry is not None
    assert entry.rev == "rev1"


def test_user_config_cleanup_preserves_hyphenated_sibling_backups(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_path = tmp_path / "work.ini"
    conf = UserConfig(
        str(cfg_path),
        defaults={"s": {"k": "v"}},
        version=Version("1.0.0"),
        backup=True,
    )
    backups = tmp_path / "backups"
    backups.mkdir(exist_ok=True)
    own_ver = backups / "work-1.0.0.ini.bak"
    own_exact = backups / "work.ini.bak"
    sibling = backups / "work-2.ini.bak"
    sibling_ver = backups / "work-2-1.0.0.ini.bak"
    for f in (own_ver, own_exact, sibling, sibling_ver):
        f.write_text("bak", encoding="utf-8")

    conf.cleanup()

    assert not own_ver.exists()
    assert not own_exact.exists()
    assert sibling.exists()
    assert sibling_ver.exists()


def test_team_migration_preserves_folder_with_modified_child_file(
    sync: SyncEngine, tmp_path: Path
) -> None:
    from maestral.manager import SyncManager

    orig_dropbox_path = sync.dropbox_path
    dropbox_dir = tmp_path / "Dropbox"
    dropbox_dir.mkdir()
    sync.dropbox_path = str(dropbox_dir)

    team_dir = dropbox_dir / "TeamA"
    team_dir.mkdir()
    doc = team_dir / "report.txt"
    doc.write_text("edited locally", encoding="utf-8")

    with sync._database_access():
        sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/TeamA",
                dbx_path_lower="/teama",
                dbx_id="id:teama",
                item_type=ItemType.Folder,
                last_sync=time.time() + 60.0,
                rev="folder",
            )
        )
        sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/TeamA/report.txt",
                dbx_path_lower="/teama/report.txt",
                dbx_id="id:report",
                item_type=ItemType.File,
                last_sync=1.0,  # older than doc's current ctime
                rev="rev1",
            )
        )

    mgr = SyncManager(sync.client)
    try:
        mgr.sync = sync
        with os.scandir(sync.dropbox_path) as it:
            entry = next(e for e in it if e.name == "TeamA")
        mgr._remove_or_preserve_team_entry(entry)
        assert not team_dir.exists()
        backups = list(tmp_path.glob("TeamA (*unsynced team backup*)"))
        assert len(backups) == 1
        assert (backups[0] / "report.txt").read_text(encoding="utf-8") == "edited locally"
    finally:
        sync.dropbox_path = orig_dropbox_path
        mgr.close()


def test_do_parallel_cancels_remaining_work_on_error() -> None:
    from maestral.sync import do_parallel

    started: list[int] = []

    def worker(x: int) -> int:
        started.append(x)
        if x == 0:
            raise ValueError("stop now")
        time.sleep(0.05)
        return x

    with pytest.raises(ValueError, match="stop now"):
        list(do_parallel(worker, list(range(200))))

    assert len(started) < 200


# ---- Astra v2.3.0 review regression suite (B1-B11, M1-M8) ---------------------------


def test_offline_storage_dirs_are_fully_isolated() -> None:
    from maestral.utils.appdirs import (
        get_cache_path,
        get_conf_path,
        get_data_path,
        get_home_dir,
        get_runtime_path,
    )

    isolated_root = Path(os.environ["HOME"]).parent.resolve()
    assert "maestral-env" in isolated_root.name
    for fn in (get_home_dir, get_conf_path, get_data_path, get_cache_path, get_runtime_path):
        resolved = Path(fn()).resolve()
        assert str(resolved).startswith(str(isolated_root))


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


def test_ensure_cache_dir_never_recreates_missing_dropbox_root(
    sync: SyncEngine, tmp_path: Path
) -> None:
    orig = sync.dropbox_path
    missing_root = tmp_path / "vanished_dropbox"
    sync.dropbox_path = str(missing_root)
    try:
        with pytest.raises(NoDropboxDirError):
            sync.ensure_cache_dir_present()
        assert not missing_root.exists()
    finally:
        sync.dropbox_path = orig


def test_move_dropbox_directory_aborts_if_dest_appears_during_stop(
    m: Maestral, tmp_path: Path
) -> None:
    old_dir = tmp_path / "DropboxOld"
    old_dir.mkdir()
    (old_dir / "file.txt").write_text("hello", encoding="utf-8")
    new_dir = tmp_path / "DropboxNew"
    m.sync.dropbox_path = str(old_dir)

    def _create_dest_during_stop() -> None:
        new_dir.mkdir()

    with (
        patch.object(m, "_check_linked"),
        patch.object(m, "stop_sync", side_effect=_create_dest_during_stop),
        pytest.raises(FileExistsError),
    ):
        m.move_dropbox_directory(str(new_dir))

    assert old_dir.exists()
    assert not (new_dir / "DropboxOld").exists()
    assert m.sync.dropbox_path == str(old_dir)


def test_team_migration_preserves_folder_containing_mignored_file(
    sync: SyncEngine, tmp_path: Path
) -> None:
    from maestral.manager import SyncManager

    orig_dropbox_path = sync.dropbox_path
    dropbox_dir = tmp_path / "Dropbox"
    dropbox_dir.mkdir()
    sync.dropbox_path = str(dropbox_dir)
    (dropbox_dir / ".mignore").write_text("*.secret\n", encoding="utf-8")
    sync.load_mignore_file()

    team_dir = dropbox_dir / "TeamIgnored"
    team_dir.mkdir()
    ignored_file = team_dir / "local.secret"
    ignored_file.write_text("do not delete", encoding="utf-8")
    os.utime(ignored_file, (10.0, 10.0))

    with sync._database_access():
        sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/TeamIgnored",
                dbx_path_lower="/teamignored",
                dbx_id="id:ti",
                item_type=ItemType.Folder,
                last_sync=time.time() + 3600.0,
                rev="folder",
            )
        )

    mgr = SyncManager(sync.client)
    try:
        mgr.sync = sync
        assert mgr._has_unsynced_local_content(str(team_dir)) is True
    finally:
        sync.dropbox_path = orig_dropbox_path
        mgr.close()


def test_worker_generation_isolation_and_migration_error_reporting(
    sync: SyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    from maestral.manager import SyncManager

    mgr = SyncManager(sync.client)
    try:
        mgr.sync = sync
        # 1. Obsolete startup worker resuming after get_space_usage must NOT touch new gen.
        mgr._generation = 2
        old_running = threading.Event()
        old_running.set()
        old_startup = threading.Event()
        old_autostart = threading.Event()
        old_cancel = threading.Event()
        mgr.running = threading.Event()
        mgr.running.set()
        check_mock = Mock(return_value=True)
        mgr.check_and_update_path_root = check_mock  # type: ignore[method-assign]
        sync.client.get_space_usage = Mock()  # type: ignore[method-assign]

        mgr.startup_worker(
            old_running, old_startup, old_autostart, generation=1, cancel_event=old_cancel
        )
        check_mock.assert_not_called()
        assert mgr.running.is_set()

        # 2. Migration failure triggered by active generation IS logged at ERROR level.
        mgr.check_and_update_path_root = SyncManager.check_and_update_path_root.__get__(  # type: ignore[method-assign]
            mgr, SyncManager
        )
        mgr._needs_path_root_update = Mock(return_value=True)  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=RuntimeError("migration disk error"))  # type: ignore[method-assign]
        with caplog.at_level(logging.ERROR):
            with pytest.raises(RuntimeError, match="migration disk error"):
                mgr.check_and_update_path_root(expected_generation=mgr._generation)
        assert any(rec.levelno >= logging.ERROR for rec in caplog.records)
    finally:
        mgr.close()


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


def test_pyro5_shared_link_rpc_arguments_round_trip() -> None:
    from Pyro5.api import Daemon, Proxy

    captured: dict[str, Any] = {}
    exp = datetime(2027, 1, 2, 3, 4, tzinfo=timezone.utc)

    class _FakeMaestral:
        def create_shared_link(
            self,
            dbx_path: str,
            visibility: core.LinkAudience = core.LinkAudience.Public,
            access_level: core.LinkAccessLevel = core.LinkAccessLevel.Viewer,
            allow_download: bool | None = None,
            password: str | None = None,
            expires: datetime | None = None,
        ) -> core.SharedLinkMetadata:
            captured.update(
                dbx_path=dbx_path,
                visibility=visibility,
                access_level=access_level,
                expires=expires,
            )
            return core.SharedLinkMetadata(
                url="https://dropbox.com/s/test",
                name="a.txt",
                path_lower=dbx_path,
                expires=expires,
                link_permissions=core.LinkPermissions(
                    can_revoke=True,
                    allow_download=True,
                    effective_audience=visibility,
                    link_access_level=access_level,
                    require_password=False,
                ),
            )

    facade = _create_rpc_facade(_FakeMaestral())  # type: ignore[arg-type]
    # The offline fixture gives each test a private working directory.
    # A relative address fits even under a long runner temporary path.
    with Daemon(unixsocket="rpc.sock") as d:
        uri = d.register(facade, "maestral.test")
        t = threading.Thread(target=d.requestLoop, daemon=True)
        t.start()
        try:
            with Proxy(uri) as p:
                res = p.create_shared_link(
                    "/a.txt",
                    visibility=core.LinkAudience.Team,
                    access_level=core.LinkAccessLevel.Editor,
                    expires=exp,
                )
            assert isinstance(captured["visibility"], core.LinkAudience)
            assert captured["visibility"] is core.LinkAudience.Team
            assert isinstance(captured["access_level"], core.LinkAccessLevel)
            assert captured["access_level"] is core.LinkAccessLevel.Editor
            assert isinstance(captured["expires"], datetime)
            assert captured["expires"] == exp
            assert isinstance(res, core.SharedLinkMetadata)
            assert res.expires == exp
        finally:
            d.shutdown()
            t.join(timeout=2)


def test_user_config_set_many_rolls_back_on_validation_or_save_error(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig

    conf = UserConfig(
        str(tmp_path / "atomic.ini"),
        defaults={"s": {"a": "orig_a", "b": 10}},
        version=Version("1.0.0"),
        backup=False,
    )
    with pytest.raises(ValueError):
        conf.set_many([("s", "a", "new_a"), ("s", "b", "wrong_type")])
    assert conf.get("s", "a") == "orig_a"
    assert conf.get("s", "b") == 10

    with (
        patch.object(conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        conf.set_many([("s", "a", "new_a"), ("s", "b", 20)])
    assert conf.get("s", "a") == "orig_a"
    assert conf.get("s", "b") == 10


def test_remove_configuration_preserves_dotted_sibling_logs_and_sibling_version_backups(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig
    from maestral.utils.appdirs import get_log_path

    log_dir = Path(get_log_path("maestral"))
    (log_dir / "work.log").write_text("main", encoding="utf-8")
    (log_dir / "work.log.1").write_text("rot1", encoding="utf-8")
    sibling_log = log_dir / "work.log.dev.log"
    sibling_log.write_text("sibling", encoding="utf-8")

    remove_configuration("work")
    assert not (log_dir / "work.log").exists()
    assert not (log_dir / "work.log.1").exists()
    assert sibling_log.exists()

    # Sibling profile named `work-2.0` must not lose its backup when `work` cleans up.
    cfg_dir = tmp_path / "cfg_sib"
    cfg_dir.mkdir()
    conf_work = UserConfig(
        str(cfg_dir / "work.ini"),
        defaults={"s": {"k": "v"}},
        version=Version("20.0"),
        backup=True,
    )
    (cfg_dir / "work-2.0.ini").write_text("[s]\nk = v\n", encoding="utf-8")
    backups = cfg_dir / "backups"
    backups.mkdir(exist_ok=True)
    sib_bak = backups / "work-2.0..ini.bak"
    sib_bak.write_text("sibling backup", encoding="utf-8")
    own_bak = backups / "work-20.0..ini.bak"
    own_bak.write_text("own backup", encoding="utf-8")

    conf_work.cleanup()
    assert not own_bak.exists()
    assert sib_bak.exists()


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


def test_exclude_items_does_not_mutate_config_when_target_validation_fails(
    m: Maestral, tmp_path: Path
) -> None:
    dbx = tmp_path / "Dropbox"
    dbx.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    link_escape = dbx / "escape"
    link_escape.symlink_to(outside)
    valid_dir = dbx / "valid"
    valid_dir.mkdir()
    m.sync.dropbox_path = str(dbx)

    with (
        patch.object(m, "_check_linked"),
        patch.object(
            m,
            "_resolve_excluded_local_target",
            side_effect=[str(valid_dir), ValueError("outside")],
        ),
        pytest.raises(ValueError, match="outside"),
    ):
        m.exclude_items("/valid", "/escape")

    assert m.sync.excluded_items == set()
    assert valid_dir.exists()


def test_path_tree_query_trailing_slash_canonicalization(sync: SyncEngine) -> None:
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/foo", item_type=ItemType.Folder))
        sync._index_table.update(_make_index_entry("/foo/a.txt", rev="r1"))
        sync._index_table.update(_make_index_entry("/foobar/b.txt", rev="r2"))

        rows = sync._index_table.select(PathTreeQuery(IndexEntry.dbx_path_lower, "/foo/"))
        assert {r.dbx_path_lower for r in rows} == {"/foo", "/foo/a.txt"}

        root_rows = sync._index_table.select(PathTreeQuery(IndexEntry.dbx_path_lower, "/"))
        assert {r.dbx_path_lower for r in root_rows} == {
            "/foo",
            "/foo/a.txt",
            "/foobar/b.txt",
        }


def test_lazy_notifier_initializes_on_event_loop_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    import maestral.notify as notify_mod

    monkeypatch.setattr(notify_mod, "_desktop_notifier", None)
    created_thread_ids: list[int] = []

    class _FakeDN:
        def __init__(self, **kwargs: Any) -> None:
            created_thread_ids.append(threading.get_ident())

        async def send(self, **kwargs: Any) -> None:
            return None

    monkeypatch.setattr(notify_mod, "DesktopNotifier", _FakeDN)

    loop = asyncio.new_event_loop()
    loop_thread_id: list[int] = []
    ready = threading.Event()

    def _run_loop() -> None:
        loop_thread_id.append(threading.get_ident())
        asyncio.set_event_loop(loop)
        ready.set()
        loop.run_forever()

    t = threading.Thread(target=_run_loop, daemon=True)
    t.start()
    ready.wait(timeout=2)
    try:
        notifier = notify_mod.MaestralDesktopNotifier("test-config", loop)
        notifier.notify("Title", "Msg", level=notify_mod.ERROR)
        # Wait for scheduled coroutine on loop thread.
        fut = asyncio.run_coroutine_threadsafe(asyncio.sleep(0.05), loop)
        fut.result(timeout=2)
        assert created_thread_ids == loop_thread_id
        assert created_thread_ids[0] != threading.get_ident()
    finally:
        loop.call_soon_threadsafe(loop.stop)
        t.join(timeout=2)
        loop.close()
        monkeypatch.setattr(notify_mod, "_desktop_notifier", None)


def test_do_parallel_bounds_peak_inflight_futures() -> None:
    from maestral.sync import NUM_THREADS, do_parallel

    max_allowed = max(NUM_THREADS * 4, 16)
    lock = threading.Lock()
    active = 0
    peak = 0

    def worker(x: int) -> int:
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.005)
        with lock:
            active -= 1
        return x * 2

    results = list(do_parallel(worker, list(range(120))))
    assert sorted(results) == [i * 2 for i in range(120)]
    assert peak <= max_allowed


def test_foreground_start_fails_on_fatal_observer_error_without_ready(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from click.testing import CliRunner

    from maestral.cli import main as cli_main
    from maestral.exceptions import InotifyError

    ready_calls: list[str] = []

    class _FakeSD:
        def notify(self, msg: str) -> None:
            ready_calls.append(msg)

    class _FakeProxy:
        pending_link = False
        pending_dropbox_folder = False

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.fatal_errors = [
                InotifyError("Inotify limit reached", "Increase watches")
            ]

        def __enter__(self) -> _FakeProxy:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def start_sync(self) -> None:
            pass

        def shutdown_daemon(self) -> None:
            shutdown_called.set()

    shutdown_called = threading.Event()

    def _fake_start_daemon(*args: Any, **kwargs: Any) -> None:
        assert kwargs.get("defer_ready") is True
        assert shutdown_called.wait(timeout=3)

    import maestral.daemon as daemon_mod

    monkeypatch.setattr(daemon_mod, "is_running", lambda _c: False)
    monkeypatch.setattr(daemon_mod, "wait_for_startup", lambda _c: None)
    monkeypatch.setattr(daemon_mod, "MaestralProxy", _FakeProxy)
    monkeypatch.setattr(daemon_mod, "SystemdNotifier", _FakeSD)
    monkeypatch.setattr(daemon_mod, "start_maestral_daemon", _fake_start_daemon)

    res = CliRunner().invoke(cli_main, ["start", "-f"])
    assert res.exit_code != 0
    assert "Inotify limit reached" in res.output
    assert "READY=1" not in ready_calls


# ---- Astra round-2 follow-up regression tests ----------------------------------------


def test_unconfigured_engine_does_not_delete_cwd_cache_dir(
    client: DropboxClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cwd_cache = tmp_path / ".maestral.cache"
    cwd_cache.mkdir()
    sentinel = cwd_cache / "keep.txt"
    sentinel.write_text("precious", encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    engine = SyncEngine(client)
    try:
        assert engine.dropbox_path == ""
        assert sentinel.exists()
    finally:
        engine.close()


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


def test_move_dropbox_directory_rejects_replaced_source_inode(
    m: Maestral, tmp_path: Path
) -> None:
    old_dir = tmp_path / "Dropbox"
    old_dir.mkdir()
    (old_dir / "data.txt").write_text("real data", encoding="utf-8")
    moved_aside = tmp_path / "DropboxBackup"
    new_dir = tmp_path / "DropboxNew"
    m.sync.dropbox_path = str(old_dir)

    def _swap_source_during_stop() -> None:
        os.rename(old_dir, moved_aside)
        old_dir.mkdir()  # empty replacement dir with new inode

    with (
        patch.object(m, "_check_linked"),
        patch.object(m, "stop_sync", side_effect=_swap_source_during_stop),
        pytest.raises(NoDropboxDirError, match="replaced"),
    ):
        m.move_dropbox_directory(str(new_dir))

    assert not new_dir.exists()
    assert m.sync.dropbox_path == str(old_dir)


def test_pool_workers_inherit_generation_cancel_event(sync: SyncEngine) -> None:
    gen_cancel = threading.Event()
    gen_cancel.set()
    sync.client.remove = Mock()  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/victim.txt",
        dbx_path_lower="/victim.txt",
        local_path=os.path.join(sync.dropbox_path, "victim.txt"),
        size=0,
        completed=0,
    )
    with sync.bind_cancel_event(gen_cancel):
        with pytest.raises(CancelledError):
            sync.apply_local_changes([ev])
    sync.client.remove.assert_not_called()


def test_stop_during_migration_prevents_restart_after_migration(
    sync: SyncEngine,
) -> None:
    from maestral.manager import SyncManager

    mgr = SyncManager(sync.client)
    try:
        mgr.sync = sync
        mgr.running.set()
        mgr._needs_path_root_update = Mock(return_value=True)  # type: ignore[method-assign]
        start_mock = Mock()
        mgr.start = start_mock  # type: ignore[method-assign]

        def _migrate_while_user_stops() -> None:
            # Simulate user calling stop() while migration is running.
            mgr.stop()

        mgr._update_path_root = Mock(side_effect=_migrate_while_user_stops)  # type: ignore[method-assign]
        mgr.check_and_update_path_root()
        start_mock.assert_not_called()
    finally:
        mgr.close()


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


def test_relink_same_account_preserves_old_path_root_and_compensates_creds() -> None:
    from dropbox import (
        common as dbx_common,
        users as dbx_users,
        users_common as dbx_users_common,
    )

    acc_a = "dbid:" + "A" * 35
    cred_storage = CredentialStorage("test-config")
    cred_storage.save_creds(acc_a, "old-refresh")
    c = DropboxClient("test-config", cred_storage)
    try:
        c._namespace_id = "ns_old"
        c._state.set("account", "path_root_nsid", "ns_old")
        c._state.set("account", "path_root_type", "user")

        team_raw = dbx_users.FullAccount(
            account_id=acc_a,
            name=dbx_users.Name(
                given_name="A",
                surname="B",
                familiar_name="A",
                display_name="A B",
                abbreviated_name="AB",
            ),
            email="a@example.com",
            email_verified=True,
            disabled=False,
            locale="en",
            referral_link="https://db.tt/x",
            is_paired=False,
            account_type=dbx_users_common.AccountType.business,
            root_info=dbx_common.TeamRootInfo(
                root_namespace_id="ns_team",
                home_namespace_id="ns_old",
                home_path="/A",
            ),
        )
        cand_sdk = Mock()
        cand_sdk.users_get_current_account.return_value = team_raw
        cand_sdk.with_path_root.return_value = cand_sdk

        with patch.object(c, "_build_sdk", return_value=(cand_sdk, cand_sdk)):
            res = c.link(refresh_token="new-refresh")

        assert res == 0
        # Old path_root_nsid must remain persisted so SyncManager runs folder migration!
        assert c.namespace_id == "ns_old"
        assert c._state.get("account", "path_root_nsid") == "ns_old"

        # Initial link: if state save fails after save_creds, credentials are rolled back.
        cred_storage.delete_creds()
        c2 = DropboxClient("test-config-fresh", CredentialStorage("test-config-fresh"))
        try:
            cand_sdk2 = Mock()
            cand_sdk2.users_get_current_account.return_value = team_raw
            cand_sdk2.with_path_root.return_value = cand_sdk2
            with (
                patch.object(c2, "_build_sdk", return_value=(cand_sdk2, cand_sdk2)),
                patch.object(
                    c2._state, "set_many", side_effect=OSError(errno.ENOSPC, "disk full")
                ),
                pytest.raises(OSError),
            ):
                c2.link(refresh_token="fresh-refresh")
            assert not c2.linked
        finally:
            c2.close()
            remove_configuration("test-config-fresh")
    finally:
        c.close()
        cred_storage.delete_creds()
        remove_configuration("test-config")


def test_user_config_cleanup_bidirectional_backup_protection(tmp_path: Path) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_dir = tmp_path / "cfg_bidir"
    cfg_dir.mkdir()
    (cfg_dir / "work.ini").write_text("[s]\nk = v\n", encoding="utf-8")
    conf_ver_profile = UserConfig(
        str(cfg_dir / "work-2.0.ini"),
        defaults={"s": {"k": "v"}},
        version=Version("20.0"),
        backup=False,
    )
    backups = cfg_dir / "backups"
    backups.mkdir(exist_ok=True)
    ambiguous = backups / "work-2.0..ini.bak"
    ambiguous.write_text("belongs to work v2.0", encoding="utf-8")

    conf_ver_profile.cleanup()
    assert ambiguous.exists()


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


def test_exclude_items_deletion_failure_stays_retryable(
    m: Any, tmp_path: Path
) -> None:
    dbx = tmp_path / "Dropbox"
    dbx.mkdir()
    target = dbx / "locked"
    target.mkdir()
    child = target / "already_deleted.txt"
    child.write_text("remote-must-survive", encoding="utf-8")
    keep = target / "still_locked.txt"
    keep.write_text("locked", encoding="utf-8")
    m.cred_storage.save_creds("dbid:" + "L" * 35, "tok")
    m.sync.dropbox_path = str(dbx)
    with m.sync._database_access():
        m.sync._index_table.update(_make_index_entry("/locked", item_type=ItemType.Folder))
        m.sync._index_table.update(_make_index_entry("/locked/already_deleted.txt", rev="r1"))

    orig_unlink = os.unlink

    def _partial_unlink(path: Any, *args: Any, **kwargs: Any) -> None:
        if os.path.basename(os.fsdecode(path)) == "still_locked.txt":
            raise PermissionError(errno.EACCES, "denied", os.fsdecode(path))
        orig_unlink(path, *args, **kwargs)

    with (
        patch.object(m, "_check_linked"),
        patch("maestral.sync.os.unlink", side_effect=_partial_unlink),
        pytest.raises(MaestralApiError),
    ):
        m.exclude_items("/locked")

    # Exclusion and index removal are already persisted AND target was atomically
    # detached into .maestral.cache/excluded_cleanup/ so live tree is clean and
    # restart CANNOT delete the partially removed child on Dropbox.
    assert "/locked" in m.sync.excluded_items
    assert m.sync.has_pending_excluded_cleanup_for("/locked")
    assert m.sync.get_index_entry("/locked") is None
    assert m.sync.get_index_entry("/locked/already_deleted.txt") is None
    assert not target.exists()

    # Retrying once permissions are restored deletes the staged copy and clears marker.
    with patch.object(m, "_check_linked"):
        m.exclude_items("/locked")
    assert "/locked" in m.sync.excluded_items
    assert not m.sync.has_pending_excluded_cleanup_for("/locked")
    assert not target.exists()


# ---- Astra round-3 follow-up regression tests ----------------------------------------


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


def test_save_creds_compensates_keyring_write_on_config_save_failure() -> None:
    cred = CredentialStorage("test-comp")
    try:
        with (
            patch.object(
                cred._conf, "set_many", side_effect=OSError(errno.ENOSPC, "disk full")
            ),
            pytest.raises(OSError),
        ):
            cred.save_creds("dbid:COMP_ACCOUNT", "secret-token")

        assert cred.account_id is None
        assert cred.token is None
        assert (
            PlaintextKeyring().get_password(
                "Maestral", cred._get_accessor("dbid:COMP_ACCOUNT")
            )
            is None
        )

        # Also verify overwriting an existing credential restores the previous token.
        cred.save_creds("dbid:COMP_ACCOUNT", "old-token")
        with (
            patch.object(
                cred._conf, "set_many", side_effect=OSError(errno.ENOSPC, "disk full")
            ),
            pytest.raises(OSError),
        ):
            cred.save_creds("dbid:COMP_ACCOUNT", "new-token")

        assert cred.account_id == "dbid:COMP_ACCOUNT"
        assert cred.token == "old-token"
        assert (
            PlaintextKeyring().get_password(
                "Maestral", cred._get_accessor("dbid:COMP_ACCOUNT")
            )
            == "old-token"
        )
    finally:
        remove_configuration("test-comp")


def test_user_config_backup_creation_does_not_overwrite_sibling_version_backup(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_dir = tmp_path / "backups_disambig"
    cfg_dir.mkdir()
    conf_work = UserConfig(
        str(cfg_dir / "work.ini"),
        defaults={"s": {"k": "v_work"}},
        version=Version("2.0"),
        backup=True,
    )
    conf_work._make_backup(Version("2.0"))
    work_v2_bak = Path(conf_work.backup_path_for_version(Version("2.0")))
    assert work_v2_bak.exists()
    original_content = work_v2_bak.read_text(encoding="utf-8")

    conf_sib = UserConfig(
        str(cfg_dir / "work-2.0.ini"),
        defaults={"s": {"k": "v_sibling"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_sib.save()
    conf_sib._make_backup()

    assert work_v2_bak.read_text(encoding="utf-8") == original_content


def test_persistent_mutable_set_discard_absent_does_not_write_state(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import PersistentMutableSet, UserConfig

    conf = UserConfig(
        str(tmp_path / "pms.ini"),
        defaults={"sync": {"pending_uploads": []}},
        version=Version("1.0.0"),
        backup=False,
    )
    pms: PersistentMutableSet[str] = PersistentMutableSet(conf, "sync", "pending_uploads")
    with patch.object(conf, "save", wraps=conf.save) as save_spy:
        for i in range(10):
            pms.discard(f"/missing_{i}.txt")
        assert save_spy.call_count == 0


def test_foreground_start_survives_non_fatal_preflight_and_fails_on_fatal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from click.testing import CliRunner

    from maestral.cli import main as cli_main
    from maestral.exceptions import NoDropboxDirError

    # Case 1: Non-fatal preflight False (e.g. user pause or transient 5xx/offline
    # timeout with empty fatal_errors) sends READY=1 and keeps the daemon running.
    ready_calls: list[str] = []
    ready_seen = threading.Event()
    shutdown_called = threading.Event()

    class _FakeSD:
        def notify(self, msg: str) -> None:
            ready_calls.append(msg)
            if msg == "READY=1":
                ready_seen.set()

    class _FakeProxyTimeout:
        pending_link = False
        pending_dropbox_folder = False

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.fatal_errors: list[Any] = []

        def __enter__(self) -> _FakeProxyTimeout:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def start_sync(self) -> None:
            pass

        def wait_for_startup_preflight(self, timeout: float = 30.0) -> bool:
            return False

        def shutdown_daemon(self) -> None:
            shutdown_called.set()

    def _fake_start_daemon_ok(*args: Any, **kwargs: Any) -> None:
        assert kwargs.get("defer_ready") is True
        assert ready_seen.wait(timeout=3)

    import maestral.daemon as daemon_mod

    monkeypatch.setattr(daemon_mod, "is_running", lambda _c: False)
    monkeypatch.setattr(daemon_mod, "wait_for_startup", lambda _c: None)
    monkeypatch.setattr(daemon_mod, "MaestralProxy", _FakeProxyTimeout)
    monkeypatch.setattr(daemon_mod, "SystemdNotifier", _FakeSD)
    monkeypatch.setattr(daemon_mod, "start_maestral_daemon", _fake_start_daemon_ok)

    res = CliRunner().invoke(cli_main, ["start", "-f"])
    assert res.exit_code == 0, res.output
    assert "READY=1" in ready_calls
    assert not shutdown_called.is_set()

    # Case 2: Fatal error during preflight shuts down daemon without READY=1.
    ready_calls.clear()
    shutdown_called.clear()

    class _FakeProxyFatal(_FakeProxyTimeout):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.fatal_errors = [NoDropboxDirError("Missing folder", "Recreate folder")]

    def _fake_start_daemon_fail(*args: Any, **kwargs: Any) -> None:
        assert kwargs.get("defer_ready") is True
        assert shutdown_called.wait(timeout=3)

    monkeypatch.setattr(daemon_mod, "MaestralProxy", _FakeProxyFatal)
    monkeypatch.setattr(daemon_mod, "start_maestral_daemon", _fake_start_daemon_fail)

    res_fatal = CliRunner().invoke(cli_main, ["start", "-f"])
    assert res_fatal.exit_code != 0
    assert "Missing folder" in res_fatal.output
    assert "READY=1" not in ready_calls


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


def test_wait_for_startup_preflight_wakes_immediately_on_failed_migration(
    sync: SyncEngine,
) -> None:
    """Failed path-root migration wakes wait_for_startup_preflight() with False right away."""
    from maestral.manager import SyncManager

    mgr = SyncManager(sync)
    try:
        mgr.sync.client.get_space_usage = Mock()  # type: ignore[method-assign]
        mgr._needs_path_root_update = Mock(return_value=True)  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=OSError("disk error"))  # type: ignore[method-assign]
        with patch("maestral.manager.check_connection", return_value=True):
            mgr.start()
            t0 = time.monotonic()
            ok = mgr.wait_for_startup_preflight(timeout=10.0)
            elapsed = time.monotonic() - t0
        assert ok is False
        assert elapsed < 3.0
    finally:
        mgr.close()


def test_database_transaction_failed_commit_rolls_back_and_invalidates_cache() -> None:
    """Failed COMMIT rolls back open transaction and invalidates ORM caches."""
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("CREATE TABLE parents (id INTEGER PRIMARY KEY)")
        conn.execute(
            "CREATE TABLE children ("
            "id INTEGER PRIMARY KEY, "
            "parent_id INTEGER REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED)"
        )
        db = Database(conn)
        mgr = Manager(db, IndexEntry)
        cached_entry = IndexEntry(
            dbx_id="id:a",
            dbx_path_cased="/a.txt",
            dbx_path_lower="/a.txt",
            item_type=ItemType.File,
            last_sync=10.0,
            rev="r1",
            content_hash="h1",
            symlink_target=None,
        )
        mgr.save(cached_entry)

        # Inject a deferred foreign-key violation so INSERT succeeds and COMMIT fails.
        with pytest.raises(sqlite3.IntegrityError):
            with db.transaction():
                mgr.update(
                    IndexEntry(
                        dbx_id="id:a",
                        dbx_path_cased="/a.txt",
                        dbx_path_lower="/a.txt",
                        item_type=ItemType.File,
                        last_sync=99.0,
                        rev="r2",
                        content_hash="h2",
                        symlink_target=None,
                    )
                )
                db.execute("INSERT INTO children (id, parent_id) VALUES (1, 999)")

        assert not conn.in_transaction
        assert db.execute("SELECT COUNT(*) FROM children").fetchone()[0] == 0
        reloaded = mgr.get("/a.txt")
        assert reloaded is not None
        assert reloaded.rev == "r1"

        # Manual rollback inside a transaction must also invalidate ORM caches.
        with db.transaction():
            mgr.update(
                IndexEntry(
                    dbx_id="id:a",
                    dbx_path_cased="/a.txt",
                    dbx_path_lower="/a.txt",
                    item_type=ItemType.File,
                    last_sync=123.0,
                    rev="r3",
                    content_hash="h3",
                    symlink_target=None,
                )
            )
            db.execute("ROLLBACK")
        reloaded2 = mgr.get("/a.txt")
        assert reloaded2 is not None
        assert reloaded2.rev == "r1"
    finally:
        conn.close()


def test_unrelated_exclusion_change_preserves_recreated_excluded_dir(
    m: Any, tmp_path: Path
) -> None:
    """Adding an unrelated exclusion never deletes new local data recreated at an old excluded path."""
    dbx = tmp_path / "dbx_excl_recreate"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:EXCL_REC", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    old_dir = dbx / "old"
    old_dir.mkdir()
    (old_dir / "orig.txt").write_text("orig", encoding="utf-8")

    other_dir = dbx / "other"
    other_dir.mkdir()
    (other_dir / "x.txt").write_text("x", encoding="utf-8")

    # Exclude /old cleanly.
    m.exclude_items("/old")
    assert not old_dir.exists()
    if _kernel_leases_available():
        assert not m.sync.has_pending_excluded_cleanup_for("/old")

    # User later recreates /old locally with brand-new unsynced content.
    old_dir.mkdir()
    new_file = old_dir / "unsynced.txt"
    new_file.write_text("important new data", encoding="utf-8")

    # Exclude an unrelated folder via the property setter.
    m.excluded_items = ["/old", "/other"]
    assert not other_dir.exists()
    assert new_file.exists()
    assert new_file.read_text(encoding="utf-8") == "important new data"


def test_partial_exclusion_restart_resumes_cleanup_without_conflict_rename_or_upload(
    m: Any, tmp_path: Path
) -> None:
    """Interrupted exclusion cleanup resumes on restart without conflict rename or upload."""
    dbx = tmp_path / "dbx_partial_excl"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:PARTIAL_EXCL", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    target = dbx / "partial"
    target.mkdir()
    child1 = target / "child1.txt"
    child2 = target / "child2.txt"
    child1.write_text("one", encoding="utf-8")
    child2.write_text("two", encoding="utf-8")

    orig_unlink = os.unlink

    def _block_child2(path: Any, *args: Any, **kwargs: Any) -> None:
        if os.path.basename(os.fsdecode(path)) == "child2.txt":
            raise PermissionError(errno.EACCES, "denied", os.fsdecode(path))
        orig_unlink(path, *args, **kwargs)

    with (
        patch("maestral.sync.os.unlink", side_effect=_block_child2),
        pytest.raises(MaestralApiError),
    ):
        m.exclude_items("/partial")

    assert "/partial" in m.sync.excluded_items
    assert m.sync.has_pending_excluded_cleanup_for("/partial")
    assert not target.exists()

    m.sync.client.upload = Mock()  # type: ignore[method-assign]
    m.sync.client.make_dir = Mock()  # type: ignore[method-assign]

    # Restart #1: permissions still blocked — staged copy stays isolated, zero uploads.
    with patch("maestral.sync.os.unlink", side_effect=_block_child2):
        m.sync.upload_local_changes_while_inactive()

    assert m.sync.has_pending_excluded_cleanup_for("/partial")
    m.sync.client.upload.assert_not_called()
    m.sync.client.make_dir.assert_not_called()

    # Restart #2: permissions fixed — staged cleanup finishes cleanly with zero uploads.
    m.sync.upload_local_changes_while_inactive()
    assert not target.exists()
    assert not m.sync.has_pending_excluded_cleanup_for("/partial")
    m.sync.client.upload.assert_not_called()
    m.sync.client.make_dir.assert_not_called()


def test_sync_excluded_items_config_save_failure_does_not_mutate_cache(
    m: Any, tmp_path: Path
) -> None:
    """Config save() failure rolls back both parser state and sync._excluded_items."""
    dbx = tmp_path / "dbx_excl_save_fail"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:EXCL_FAIL", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    target = dbx / "keepme"
    target.mkdir()
    (target / "f.txt").write_text("data", encoding="utf-8")

    # Fail UserConfig.save() directly (not set()) so real parser rollback is tested.
    with (
        patch.object(
            m.sync._conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")
        ),
        pytest.raises(OSError),
    ):
        m.exclude_items("/keepme")

    assert "/keepme" not in m.sync.excluded_items
    assert m.sync._conf.get("sync", "excluded_items") == []
    assert target.exists()

    # An unrelated save must NOT persist the rolled-back exclusion.
    m.sync._conf.save()
    reloaded_conf = MaestralConfig(m.config_name)
    assert reloaded_conf.get("sync", "excluded_items") == []

    # Subsequent retry persists exclusions before deleting.
    set_many_spy = Mock(wraps=m.sync._conf.set_many)
    with patch.object(m.sync._conf, "set_many", set_many_spy):
        m.exclude_items("/keepme")

    assert any(
        ("sync", "excluded_items") == call.args[0][0][:2]
        for call in set_many_spy.call_args_list
    )
    assert "/keepme" in m.sync.excluded_items
    assert not target.exists()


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


def test_obsolete_generation_cannot_migrate_after_replacement_generation(
    sync: SyncEngine,
) -> None:
    """An obsolete worker stalled in _stop_internal cannot run _update_path_root after replacement."""
    from maestral.manager import SyncManager

    mgr = SyncManager(sync)
    try:
        entered_join = threading.Event()
        release_join = threading.Event()
        migrate_calls: list[int] = []

        orig_join = mgr._join_workers

        def _gated_join(workers: list[threading.Thread], timeout: float = 2.0) -> None:
            if not entered_join.is_set():
                entered_join.set()
                release_join.wait(timeout=5.0)
            orig_join(workers, timeout=timeout)

        mgr._join_workers = _gated_join  # type: ignore[method-assign]
        mgr._needs_path_root_update = Mock(return_value=True)  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=lambda: migrate_calls.append(mgr._generation))  # type: ignore[method-assign]

        mgr._generation = 1
        mgr.running.set()

        obsolete_result: list[bool] = []

        def _obsolete_migrator() -> None:
            obsolete_result.append(mgr.check_and_update_path_root(expected_generation=1))

        t1 = threading.Thread(target=_obsolete_migrator)
        t1.start()
        assert entered_join.wait(timeout=3.0)

        # Simulate a replacement generation starting while gen 1 is joining workers.
        with mgr._lock:
            mgr._generation += 1
            mgr.running.set()

        release_join.set()
        t1.join(timeout=5.0)

        assert obsolete_result == [False]
        assert migrate_calls == []
    finally:
        mgr.close()


def test_save_creds_aborts_when_existing_credential_unreadable() -> None:
    """Unreadable keyring snapshot aborts save_creds instead of treating credential as absent."""
    from keyring.backend import KeyringBackend

    from maestral.exceptions import KeyringAccessError

    class _UnreadableBackend(KeyringBackend):
        priority = 10

        def __init__(self) -> None:
            self.set_called = False
            self.delete_called = False

        def get_password(self, service: str, username: str) -> str | None:
            raise RuntimeError("backend transiently unreadable")

        def set_password(self, service: str, username: str, password: str) -> None:
            self.set_called = True

        def delete_password(self, service: str, username: str) -> None:
            self.delete_called = True

    cred = CredentialStorage("test-unreadable")
    backend = _UnreadableBackend()
    cred.set_keyring_backend(backend)
    try:
        with pytest.raises(KeyringAccessError):
            cred.save_creds("dbid:UNREAD", "new-token")
        assert not backend.set_called
        assert not backend.delete_called
    finally:
        remove_configuration("test-unreadable")


def test_wait_for_startup_preflight_returns_immediately_on_fatal_error_and_pause(
    sync: SyncEngine,
) -> None:
    """Fatal startup errors and explicit pause resolve wait_for_startup_preflight immediately."""
    from maestral.exceptions import NoDropboxDirError
    from maestral.manager import SyncManager

    # Case 1: Fatal startup error (missing Dropbox directory).
    mgr1 = SyncManager(sync)
    try:
        mgr1.sync.ensure_dropbox_folder_present = Mock(  # type: ignore[method-assign]
            side_effect=NoDropboxDirError("Missing", "Missing Dropbox folder")
        )
        with patch("maestral.manager.check_connection", return_value=True):
            mgr1.start()
            t0 = time.monotonic()
            ok = mgr1.wait_for_startup_preflight(timeout=10.0)
            elapsed = time.monotonic() - t0
        assert ok is False
        assert elapsed < 2.0
    finally:
        mgr1.close()

    # Case 2: Explicit pause while startup_worker is blocked in preflight.
    mgr2 = SyncManager(sync)
    entered = threading.Event()
    release = threading.Event()
    try:
        mgr2.sync.ensure_dropbox_folder_present = Mock()  # type: ignore[method-assign]

        def _slow_space() -> None:
            entered.set()
            release.wait(timeout=5.0)

        mgr2.sync.client.get_space_usage = Mock(side_effect=_slow_space)  # type: ignore[method-assign]
        with patch("maestral.manager.check_connection", return_value=True):
            mgr2.start()
            assert entered.wait(timeout=3.0)

            def _pause_soon() -> None:
                time.sleep(0.05)
                mgr2.stop()

            pauser = threading.Thread(target=_pause_soon)
            pauser.start()
            t0 = time.monotonic()
            ok = mgr2.wait_for_startup_preflight(timeout=10.0)
            elapsed = time.monotonic() - t0
            release.set()
            pauser.join(timeout=3.0)
        assert ok is False
        assert elapsed < 2.0
    finally:
        release.set()
        mgr2.close()


def test_user_config_cleanup_preserves_trailing_dot_sibling_backup(
    tmp_path: Path,
) -> None:
    """Cleaning up profile 'work' never deletes backup of sibling profile 'work.'."""
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_dir = tmp_path / "backups_trailing_dot"
    cfg_dir.mkdir()
    conf_work = UserConfig(
        str(cfg_dir / "work.ini"),
        defaults={"s": {"k": "v1"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_dot = UserConfig(
        str(cfg_dir / "work..ini"),
        defaults={"s": {"k": "v2"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_dot._make_backup()
    dot_backup = Path(conf_dot.backup_path_for_version(None))
    assert dot_backup.name == "work..ini.backup.bak"
    assert dot_backup.exists()

    # Also test reverse direction: legacy work..ini.bak owned by 'work' must not be
    # overwritten when opening 'work.' with backup=True nor deleted by conf_dot.cleanup().
    legacy_work_bak = Path(conf_work._dirname) / conf_work._backup_folder / "work..ini.bak"
    legacy_work_bak.write_text("legacy-work-content", encoding="utf-8")

    conf_dot_reopen = UserConfig(
        str(cfg_dir / "work..ini"),
        defaults={"s": {"k": "v2_new"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_dot_reopen._make_backup()
    assert legacy_work_bak.read_text(encoding="utf-8") == "legacy-work-content"

    conf_work.cleanup()
    assert dot_backup.exists()

    # Re-create work.ini so conf_dot.cleanup() sees sibling 'work' owns legacy backup.
    Path(cfg_dir / "work.ini").write_text("[s]\nk = v1\n", encoding="utf-8")
    conf_dot.cleanup()
    assert not dot_backup.exists()
    assert legacy_work_bak.exists()
    assert legacy_work_bak.read_text(encoding="utf-8") == "legacy-work-content"


# ---- Astra round-5 regression tests --------------------------------------------------


def test_pending_exclusion_clear_enospc_never_deletes_recreated_fresh_data(
    m: Any, tmp_path: Path
) -> None:
    """ENOSPC while clearing staged cleanup marker never deletes recreated /work/fresh.txt."""
    _require_kernel_leases()
    dbx = tmp_path / "dbx_b1_enospc"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:B1_ENOSPC", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    work = dbx / "work"
    work.mkdir()
    (work / "old.txt").write_text("old", encoding="utf-8")

    orig_discard = m.sync._pending_excluded_deletions.discard
    fail_once = {"done": False}

    def _fail_discard(entry: str) -> None:
        if not fail_once["done"]:
            fail_once["done"] = True
            raise OSError(errno.ENOSPC, "disk full clearing marker")
        orig_discard(entry)

    with (
        patch.object(m.sync._pending_excluded_deletions, "discard", side_effect=_fail_discard),
        pytest.raises(OSError),
    ):
        m.exclude_items("/work")

    assert not work.exists()
    assert m.sync.has_pending_excluded_cleanup_for("/work")

    # Recreate /work with fresh unsynced content.
    work.mkdir()
    fresh = work / "fresh.txt"
    fresh.write_text("brand new unsynced data", encoding="utf-8")

    m.sync.resume_pending_excluded_deletions()
    assert not m.sync.has_pending_excluded_cleanup_for("/work")
    assert fresh.exists()
    assert fresh.read_text(encoding="utf-8") == "brand new unsynced data"


def test_exclude_marker_write_failure_does_not_persist_exclusion(
    m: Any, tmp_path: Path
) -> None:
    """Failing cleanup marker persistence aborts before committing excluded_items."""
    dbx = tmp_path / "dbx_b2_marker"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:B2_MARKER", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    target = dbx / "secret"
    target.mkdir()
    (target / "a.txt").write_text("a", encoding="utf-8")
    with m.sync._database_access():
        m.sync._index_table.update(_make_index_entry("/secret", item_type=ItemType.Folder))
        m.sync._index_table.update(_make_index_entry("/secret/a.txt", rev="r1"))

    with (
        patch.object(
            m.sync._state, "save", side_effect=OSError(errno.ENOSPC, "state disk full")
        ),
        pytest.raises(OSError),
    ):
        m.exclude_items("/secret")

    assert "/secret" not in m.sync.excluded_items
    assert not m.sync.has_pending_excluded_cleanup_for("/secret")
    assert target.exists()

    # Retry succeeds and cleans both index and local tree.
    m.exclude_items("/secret")
    assert "/secret" in m.sync.excluded_items
    assert not target.exists()
    assert m.sync.get_index_entry("/secret/a.txt") is None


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


def test_move_over_indexed_dest_journals_retry_before_remote_move_and_on_sqlite_failure(
    sync: SyncEngine,
) -> None:
    """Moving an error-only or pending source onto an indexed dest preserves restart upload retry."""
    from maestral.core import FileMetadata
    from maestral.exceptions import DataChangedError

    old_ts = time.time() - 3600
    new_file = Path(sync.dropbox_path) / "new.txt"
    new_file.write_bytes(b"unsynced content from old")
    os.utime(new_file, (old_ts, old_ts))

    sync.local_cursor = time.time() - 10
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:old",
            dbx_path_cased="/old.txt",
            dbx_path_lower="/old.txt",
            item_type=ItemType.File,
            last_sync=sync.local_cursor,
            rev="rev-old",
            content_hash="h-old",
            symlink_target=None,
        )
    )
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:new",
            dbx_path_cased="/new.txt",
            dbx_path_lower="/new.txt",
            item_type=ItemType.File,
            last_sync=sync.local_cursor,
            rev="rev-new",
            content_hash="h-new",
            symlink_target=None,
        )
    )

    # Error-only source (not initially in _pending_uploads).
    sync._handle_sync_error(
        DataChangedError("Changed", "Changed", dbx_path="/old.txt"),
        direction=SyncDirection.Up,
    )
    assert "/old.txt" not in sync._pending_uploads

    md_new = FileMetadata(
        name="new.txt",
        path_lower="/new.txt",
        path_display="/new.txt",
        id="id:old",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev-old",
        size=25,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="h-old",
    )
    sync.client.remove = Mock()  # type: ignore[method-assign]
    sync.client.move = Mock(return_value=md_new)  # type: ignore[method-assign]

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
        local_path_from=str(Path(sync.dropbox_path) / "old.txt"),
        size=25,
        completed=0,
    )

    # Inject SQLite failure after remote move succeeded.
    with (
        patch.object(
            sync,
            "update_index_from_dbx_metadata",
            side_effect=sqlite3.OperationalError("database is locked"),
        ),
        pytest.raises(Exception),
    ):
        sync._on_local_moved(ev)

    # Destination retry was journaled BEFORE remote move, so restart STILL schedules upload!
    assert "/new.txt" in sync._pending_uploads
    events, _ = sync._get_local_changes_while_inactive(
        retry_paths_lower=set(sync._pending_uploads)
    )
    assert any(
        isinstance(e, FileModifiedEvent) and e.src_path == str(new_file)
        for e in events
    )


def test_persistent_mutable_set_replace_rolls_back_on_save_failure(
    tmp_path: Path,
) -> None:
    """Failed PersistentMutableSet.replace() leaves in-memory state unchanged for retries."""
    from packaging.version import Version

    from maestral.config.user import PersistentMutableSet, UserConfig

    conf = UserConfig(
        str(tmp_path / "pms_rb.ini"),
        defaults={"sync": {"pending_uploads": ["/a"]}},
        version=Version("1.0"),
    )
    pms: PersistentMutableSet[str] = PersistentMutableSet(
        conf, "sync", "pending_uploads"
    )
    with (
        patch.object(conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        pms.replace(["/a"], ["/b"])

    assert list(pms) == ["/a"]

    # Retry succeeds and persists /b.
    pms.replace(["/a"], ["/b"])
    assert list(pms) == ["/b"]
    reloaded = UserConfig(
        str(tmp_path / "pms_rb.ini"),
        defaults={"sync": {"pending_uploads": []}},
        version=Version("1.0"),
    )
    assert reloaded.get("sync", "pending_uploads") == ["/b"]


def test_client_link_aborts_when_existing_credential_read_fails_transiently() -> None:
    """DropboxClient.link() aborts relink on unreadable initial snapshot without deleting creds."""
    from maestral.exceptions import KeyringAccessError

    cred = CredentialStorage("test-link-b6")
    cred.save_creds("dbid:ORIG", "orig-token")
    client = DropboxClient("test-link-b6", cred)
    try:
        # Force a fresh read and fail the very first backend read transiently.
        cred._loaded = False
        cred._token = None
        read_calls = {"n": 0}
        orig_get = cred.keyring.get_password  # type: ignore[union-attr]

        def _flaky_get(service: str, username: str) -> str | None:
            read_calls["n"] += 1
            if read_calls["n"] == 1:
                raise RuntimeError("transient read error")
            return orig_get(service, username)

        delete_spy = Mock(wraps=cred.delete_creds)
        save_spy = Mock(wraps=cred.save_creds)
        with (
            patch.object(cred.keyring, "get_password", side_effect=_flaky_get),
            patch.object(cred, "delete_creds", delete_spy),
            patch.object(cred, "save_creds", save_spy),
            pytest.raises(KeyringAccessError),
        ):
            client.link(refresh_token="new-token")

        save_spy.assert_not_called()
        delete_spy.assert_not_called()
        assert PlaintextKeyring().get_password("Maestral", cred._get_accessor("dbid:ORIG")) == "orig-token"
    finally:
        client.close()
        remove_configuration("test-link-b6")


def test_wait_for_startup_preflight_survives_migration_worker_joining(
    sync: SyncEngine,
) -> None:
    """Preflight waiter does not falsely return False while migration joins old workers."""
    from maestral.manager import SyncManager

    mgr = SyncManager(sync)
    entered_join = threading.Event()
    release_join = threading.Event()
    migrated = {"done": False}
    try:
        orig_join = mgr._join_workers

        def _gated_join(workers: list[threading.Thread], timeout: float = 2.0) -> None:
            if not entered_join.is_set() and not migrated["done"]:
                entered_join.set()
                release_join.wait(timeout=5.0)
            orig_join(workers, timeout=timeout)

        def _do_migrate() -> None:
            migrated["done"] = True

        mgr._join_workers = _gated_join  # type: ignore[method-assign]
        mgr.sync.client.get_space_usage = Mock()  # type: ignore[method-assign]
        mgr._needs_path_root_update = Mock(side_effect=lambda: not migrated["done"])  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=_do_migrate)  # type: ignore[method-assign]
        mgr.sync.download_sync_cycle = Mock()  # type: ignore[method-assign]
        mgr.sync.upload_local_changes_while_inactive = Mock()  # type: ignore[method-assign]

        with patch("maestral.manager.check_connection", return_value=True):
            mgr.start()
            result_box: list[bool] = []

            def _waiter() -> None:
                result_box.append(mgr.wait_for_startup_preflight(timeout=10.0))

            wt = threading.Thread(target=_waiter)
            wt.start()
            assert entered_join.wait(timeout=3.0)
            # Wait briefly while gated in _join_workers; waiter must NOT have returned False.
            time.sleep(0.25)
            assert wt.is_alive()
            release_join.set()
            wt.join(timeout=5.0)

        assert result_box == [True]
    finally:
        release_join.set()
        mgr.close()


def test_unreadable_pending_excluded_dir_does_not_abort_startup(
    m: Any, tmp_path: Path
) -> None:
    """Unreadable (000) in-place pending excluded directory is pruned before walk() descends."""
    dbx = tmp_path / "dbx_unreadable_pending"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:UNREAD_EXCL", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    target = dbx / "locked_dir"
    target.mkdir()
    (target / "inner.txt").write_text("inner", encoding="utf-8")

    # Stage and direct unlink both fail, leaving an in-place pending marker.
    with (
        patch("maestral.sync.os.rename", side_effect=PermissionError(errno.EACCES, "denied")),
        patch("maestral.sync.os.unlink", side_effect=PermissionError(errno.EACCES, "denied")),
        pytest.raises(MaestralApiError),
    ):
        m.exclude_items("/locked_dir")

    os.chmod(target, 0o000)
    try:
        # Even with chmod 000 and staging still blocked, startup walk must NOT abort.
        with patch("maestral.sync.os.rename", side_effect=PermissionError(errno.EACCES, "denied")):
            m.sync.upload_local_changes_while_inactive()
    finally:
        os.chmod(target, 0o700)


def test_offline_startup_still_runs_local_preflight_checks(
    sync: SyncEngine, tmp_path: Path
) -> None:
    """Offline start() validates missing Dropbox folder and interrupted migration journal."""
    from maestral.manager import SyncManager

    # Case 1: Missing Dropbox folder while offline.
    missing = tmp_path / "does_not_exist"
    sync.dropbox_path = str(missing)
    mgr = SyncManager(sync)
    try:
        with patch("maestral.manager.check_connection", return_value=False):
            mgr.start()
            assert mgr.wait_for_startup_preflight(timeout=2.0) is False
    finally:
        mgr.close()

    # Case 2: Existing Dropbox folder with interrupted migration journal while offline.
    existing = tmp_path / "exists_with_journal"
    existing.mkdir()
    sync.dropbox_path = str(existing)
    mgr2 = SyncManager(sync)
    try:
        journal = Path(mgr2._migration_journal_path)
        journal.write_text('{"from_root_type": "user", "to_root_type": "team"}', encoding="utf-8")
        with patch("maestral.manager.check_connection", return_value=False):
            mgr2.start()
            assert mgr2.wait_for_startup_preflight(timeout=2.0) is False
    finally:
        mgr2.close()


def test_database_native_rollback_followed_by_insert_invalidates_stale_orm_cache() -> None:
    """Direct conn.rollback() followed by another insert in same tx clears stale cached row."""
    conn = sqlite3.connect(":memory:")
    try:
        db = Database(conn)
        mgr = Manager(db, IndexEntry)
        e1 = IndexEntry(
            dbx_id="id:e1",
            dbx_path_cased="/e1.txt",
            dbx_path_lower="/e1.txt",
            item_type=ItemType.File,
            last_sync=1.0,
            rev="r1",
            content_hash="h1",
            symlink_target=None,
        )
        e2 = IndexEntry(
            dbx_id="id:e2",
            dbx_path_cased="/e2.txt",
            dbx_path_lower="/e2.txt",
            item_type=ItemType.File,
            last_sync=2.0,
            rev="r2",
            content_hash="h2",
            symlink_target=None,
        )
        with db.transaction():
            mgr.save(e1)
            conn.rollback()
            mgr.save(e2)

        assert mgr.get("/e1.txt") is None
        loaded_e2 = mgr.get("/e2.txt")
        assert loaded_e2 is not None
        assert loaded_e2.rev == "r2"
    finally:
        conn.close()


# ---- Astra round-6 regression tests --------------------------------------------------


def test_exclude_items_rejects_ambiguous_case_and_unicode_siblings(
    m: Any, tmp_path: Path
) -> None:
    """Selective exclusion refuses ambiguous case-variant or NFC/NFD physical siblings."""
    from maestral.exceptions import PathError

    dbx = tmp_path / "dbx_r6_b3"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R6_B3", "tok")
    m.sync.dropbox_path = str(dbx)
    if not m.sync.is_fs_case_sensitive:
        pytest.skip("Requires case-sensitive filesystem")

    lower_a = dbx / "a"
    upper_a = dbx / "A"
    lower_a.write_text("indexed-a", encoding="utf-8")
    upper_a.write_text("unsynced-A", encoding="utf-8")

    with pytest.raises(PathError):
        m.exclude_items("/a")

    assert "/a" not in m.sync.excluded_items
    assert lower_a.exists()
    assert upper_a.exists()
    assert upper_a.read_text(encoding="utf-8") == "unsynced-A"

    nfc = dbx / "caf\u00e9"
    nfd = dbx / "cafe\u0301"
    nfc.write_text("nfc", encoding="utf-8")
    nfd.write_text("nfd", encoding="utf-8")
    if os.lstat(nfc).st_ino != os.lstat(nfd).st_ino:
        with pytest.raises(PathError):
            m.exclude_items("/caf\u00e9")
        assert "/caf\u00e9" not in m.sync.excluded_items
        assert nfc.exists() and nfd.exists()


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


def test_pause_and_restart_during_active_migration_never_starts_observer_mid_migration(
    sync: SyncEngine,
) -> None:
    """Pause + restart while _update_path_root() runs never spawns an observer mid-migration."""
    from maestral.manager import SyncManager

    mgr = SyncManager(sync)
    entered_migrate = threading.Event()
    release_migrate = threading.Event()
    migrated = {"done": False}
    try:
        def _blocked_migrate() -> None:
            entered_migrate.set()
            release_migrate.wait(timeout=5.0)
            migrated["done"] = True

        mgr.sync.client.get_space_usage = Mock()  # type: ignore[method-assign]
        mgr._needs_path_root_update = Mock(side_effect=lambda: not migrated["done"])  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=_blocked_migrate)  # type: ignore[method-assign]
        mgr.sync.download_sync_cycle = Mock()  # type: ignore[method-assign]
        mgr.sync.upload_local_changes_while_inactive = Mock()  # type: ignore[method-assign]

        with patch("maestral.manager.check_connection", return_value=True):
            mgr.start()
            assert entered_migrate.wait(timeout=3.0)

            # Pause and restart WHILE _update_path_root() owns filesystem mutation.
            mgr.stop()
            mgr.start()

            assert mgr.local_observer_thread is None
            assert not mgr.running.is_set()

            release_migrate.set()
            assert mgr.wait_for_startup_preflight(timeout=5.0) is True
            assert mgr.running.is_set()
    finally:
        release_migrate.set()
        mgr.close()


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


def test_exclude_items_handles_long_223_byte_filename_without_enametoolong(
    m: Any, tmp_path: Path
) -> None:
    """UUID-only staging names avoid ENAMETOOLONG on valid 223+ byte filenames."""
    dbx = tmp_path / "dbx_r6_longname"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R6_LONG", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    long_name = "a" * 240
    long_file = dbx / long_name
    long_file.write_text("valid-long-name", encoding="utf-8")

    m.exclude_items(f"/{long_name}")
    assert not long_file.exists()
    assert f"/{long_name}" in m.sync.excluded_items
    if _kernel_leases_available():
        assert not m.sync.has_pending_excluded_cleanup_for(f"/{long_name}")


def test_pending_exclusion_cache_avoids_repeated_decoding_during_scan(
    m: Any, tmp_path: Path
) -> None:
    """Scanning unrelated files uses cached pending path set instead of decoding records per file."""
    dbx = tmp_path / "dbx_r6_perf"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R6_PERF", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    big_dir = dbx / "big_excl"
    big_dir.mkdir()
    for i in range(50):
        (big_dir / f"e_{i}.txt").write_text("x", encoding="utf-8")
    for i in range(60):
        (dbx / f"unrelated_{i}.txt").write_text("u", encoding="utf-8")

    with (
        patch("maestral.sync.os.rename", side_effect=PermissionError(errno.EACCES, "denied")),
        patch("maestral.sync.os.unlink", side_effect=PermissionError(errno.EACCES, "denied")),
        pytest.raises(MaestralApiError),
    ):
        m.exclude_items("/big_excl")

    iter_spy = Mock(wraps=m.sync._iter_pending_exclusions)
    with patch.object(m.sync, "_iter_pending_exclusions", iter_spy):
        m.sync._get_local_changes_while_inactive()

    # Should decode at most ONCE at scan start, never per scanned file.
    assert iter_spy.call_count <= 1


def test_database_external_rollback_before_conn_execute_and_ddl() -> None:
    """External conn.rollback() invalidates ORM cache even before direct conn.execute and re-arms tx for DDL."""
    conn = sqlite3.connect(":memory:")
    try:
        db = Database(conn)
        mgr = Manager(db, IndexEntry)
        e1 = IndexEntry(
            dbx_id="id:e1",
            dbx_path_cased="/e1.txt",
            dbx_path_lower="/e1.txt",
            item_type=ItemType.File,
            last_sync=1.0,
            rev="r1",
            content_hash="h1",
            symlink_target=None,
        )

        # Case A: conn.rollback() followed directly by conn.execute(INSERT...) before mgr.get().
        with db.transaction():
            mgr.save(e1)
            conn.rollback()
            conn.execute(
                "INSERT INTO 'index' "
                "(dbx_id, dbx_path_cased, dbx_path_lower, item_type, last_sync, "
                "rev, content_hash, symlink_target) "
                "VALUES ('id:e2', ?, ?, 'File', 2.0, 'r2', 'h2', NULL)",
                (b"/e2.txt", b"/e2.txt"),
            )
            assert mgr.get("/e1.txt") is None
            assert mgr.get("/e2.txt") is not None

        assert mgr.get("/e1.txt") is None
        assert mgr.get("/e2.txt") is not None

        # Case B: conn.rollback() followed by db.execute(CREATE TABLE...) and exception must roll back DDL.
        with pytest.raises(RuntimeError):
            with db.transaction():
                conn.rollback()
                db.execute("CREATE TABLE leak_check (id INTEGER PRIMARY KEY)")
                raise RuntimeError("abort after DDL")

        tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "leak_check" not in tables
    finally:
        conn.close()


def test_user_config_cleanup_preserves_versioned_trailing_dot_parent_backup(
    tmp_path: Path,
) -> None:
    """Cleaning profile 'work-2.0.' preserves legacy versioned backup 'work-2.0..ini.bak' of 'work.ini'."""
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_dir = tmp_path / "backups_ver_trailing_dot"
    cfg_dir.mkdir()
    UserConfig(
        str(cfg_dir / "work.ini"),
        defaults={"s": {"k": "v_work"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_ver_dot = UserConfig(
        str(cfg_dir / "work-2.0..ini"),
        defaults={"s": {"k": "v_dot"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_ver_dot._make_backup()
    backup_dir = Path(conf_ver_dot._dirname) / conf_ver_dot._backup_folder
    legacy_parent_ver_bak = backup_dir / "work-2.0..ini.bak"
    legacy_parent_ver_bak.write_text("legacy-work-v2", encoding="utf-8")

    own_bak = Path(conf_ver_dot.backup_path_for_version(None))
    assert own_bak.name == "work-2.0..ini.backup.bak"
    assert own_bak.exists()

    conf_ver_dot.cleanup()
    assert not own_bak.exists()
    assert legacy_parent_ver_bak.exists()
    assert legacy_parent_ver_bak.read_text(encoding="utf-8") == "legacy-work-v2"


# ---- Astra round-7 regression tests --------------------------------------------------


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


def test_database_transaction_guard_preserves_caller_savepoints_and_active_cursors() -> None:
    """Non-destructive tx guard preserves caller SAVEPOINTs and concurrent INSERT...RETURNING cursors."""
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        db = Database(conn)

        # Case A: Caller SAVEPOINT + ROLLBACK TO survives db.execute() inside db.transaction().
        with db.transaction():
            db.execute("INSERT INTO items VALUES (1)")
            db.execute("SAVEPOINT one")
            db.execute("INSERT INTO items VALUES (2)")
            db.execute("ROLLBACK TO one")
            db.execute("RELEASE one")

        rows = [r[0] for r in conn.execute("SELECT id FROM items ORDER BY id").fetchall()]
        assert rows == [1]

        # Case B: Partially consumed INSERT...RETURNING cursor does not fail on next db.execute().
        with db.transaction():
            cur = db.execute("INSERT INTO items VALUES (10), (20), (30) RETURNING id")
            first = cur.fetchone()
            assert first is not None and first[0] == 10
            db.execute("INSERT INTO items VALUES (40)")
            rest = [r[0] for r in cur.fetchall()]
            assert rest == [20, 30]

        rows2 = [r[0] for r in conn.execute("SELECT id FROM items ORDER BY id").fetchall()]
        assert rows2 == [1, 10, 20, 30, 40]
    finally:
        conn.close()


# ---- Astra round-8 regression tests --------------------------------------------------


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


def test_r8_b3_include_items_multi_path_and_ancestor_of_excluded_child(
    m: Any, tmp_path: Path
) -> None:
    """B3: include_items handles multiple sibling paths simultaneously and ancestors of excluded children."""
    dbx = tmp_path / "dbx_r8_b3"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R8_B3", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    # Case A: include_items("/work/left", "/work/right") on interrupted /work cleanup.
    work = dbx / "work"
    (work / "left").mkdir(parents=True)
    (work / "right").mkdir(parents=True)
    f_left = work / "left" / "a.txt"
    f_right = work / "right" / "b.txt"
    f_left.write_text("left", encoding="utf-8")
    f_right.write_text("right", encoding="utf-8")

    with (
        patch("maestral.sync.os.rename", side_effect=PermissionError(errno.EACCES, "denied")),
        patch("maestral.sync.os.unlink", side_effect=PermissionError(errno.EACCES, "denied")),
        pytest.raises(MaestralApiError),
    ):
        m.exclude_items("/work")

    entries = [
        core.FolderMetadata(
            name="left",
            path_lower="/work/left",
            path_display="/work/left",
            id="id:l",
            shared=False,
        ),
        core.FolderMetadata(
            name="right",
            path_lower="/work/right",
            path_display="/work/right",
            id="id:r",
            shared=False,
        ),
    ]
    list_res = core.ListFolderResult(entries=entries, has_more=False, cursor="c1")
    with patch.object(m.client, "list_folder_iterator", return_value=iter([list_res])):
        m.include_items("/work/left", "/work/right")

    assert m.excluded_items == set()
    m.sync.resume_pending_excluded_deletions()
    assert f_left.exists()
    assert f_right.exists()

    # Case B: include_items("/work2") when only /work2/left is excluded.
    work2 = dbx / "work2"
    (work2 / "left").mkdir(parents=True)
    f2 = work2 / "left" / "keep.txt"
    f2.write_text("keep", encoding="utf-8")
    with (
        patch("maestral.sync.os.rename", side_effect=PermissionError(errno.EACCES, "denied")),
        patch("maestral.sync.os.unlink", side_effect=PermissionError(errno.EACCES, "denied")),
        pytest.raises(MaestralApiError),
    ):
        m.exclude_items("/work2/left")

    assert m.excluded_items == {"/work2/left"}
    m.include_items("/work2")
    assert m.excluded_items == set()
    m.sync.resume_pending_excluded_deletions()
    assert f2.exists()
    assert f2.read_text(encoding="utf-8") == "keep"


def test_r8_b9_team_migration_does_not_promote_uncommitted_exclusion(
    m: Any, tmp_path: Path
) -> None:
    """B9: Team migration discards uncommitted exclusion intents instead of promoting them."""
    dbx = tmp_path / "dbx_r8_b9"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R8_B9", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"
    m._state.set("account", "path_root_type", "user")
    m._state.set("account", "home_path", "")

    work = dbx / "work"
    work.mkdir()
    first = work / "first.txt"
    first.write_text("must-survive", encoding="utf-8")

    # Interrupt exclude_items after Phase 1 intent write, failing both config save and rollback.
    orig_state_save = m.sync._state.save
    calls = {"n": 0}

    def _fail_rollback(*args: Any, **kwargs: Any) -> None:
        calls["n"] += 1
        if calls["n"] >= 2:
            raise OSError(errno.ENOSPC, "disk full")
        orig_state_save(*args, **kwargs)

    with (
        patch.object(m.sync._state, "save", side_effect=_fail_rollback),
        patch.object(m.sync._conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        m.exclude_items("/work")

    assert m.excluded_items == set()
    assert len(list(m.sync._pending_excluded_deletions)) == 1
    assert not m.sync.has_pending_excluded_cleanup_for("/work")

    team_root = core.TeamRootInfo(
        root_namespace_id="ns-root",
        home_namespace_id="ns-home",
        home_path="/Home",
    )
    fake_account = Mock(account_id="dbid:R8_B9", root_info=team_root, team=Mock(name="Acme"))
    with (
        patch.object(m.sync.client, "get_account_info", return_value=fake_account),
        patch.object(m.sync.client, "update_path_root"),
    ):
        m.manager._update_path_root()

    m.sync.resume_pending_excluded_deletions()
    migrated_first = dbx / "Home" / "work" / "first.txt"
    assert migrated_first.exists()
    assert migrated_first.read_text(encoding="utf-8") == "must-survive"
    assert not m.sync.has_pending_excluded_cleanup_for("/home/work")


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


# ---- Astra round-9 regression tests --------------------------------------------------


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


def test_r9_b8_concurrent_selective_sync_operations_do_not_overwrite(
    m: Any, tmp_path: Path
) -> None:
    """B8: Concurrent include_items / exclude_items revalidate under sync_lock without losing updates."""
    dbx = tmp_path / "dbx_r9_b8"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R9_B8", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    (dbx / "work" / "left").mkdir(parents=True)
    (dbx / "work" / "right").mkdir(parents=True)
    (dbx / "else").mkdir()
    (dbx / "else" / "f.txt").write_text("else", encoding="utf-8")
    m.exclude_items("/work")

    entries = [
        core.FolderMetadata(
            name="left", path_lower="/work/left", path_display="/work/left", id="id:l", shared=False
        ),
        core.FolderMetadata(
            name="right", path_lower="/work/right", path_display="/work/right", id="id:r", shared=False
        ),
    ]
    entered_list = threading.Event()
    allow_resume = threading.Event()

    def _paused_list(folder: str) -> Any:
        entered_list.set()
        assert allow_resume.wait(timeout=5.0)
        return iter([core.ListFolderResult(entries=entries, has_more=False, cursor="c1")])

    t1_err: list[BaseException] = []

    def _run_include() -> None:
        try:
            m.include_items("/work/left")
        except BaseException as exc:
            t1_err.append(exc)

    with patch.object(m.client, "list_folder_iterator", side_effect=_paused_list):
        t1 = threading.Thread(target=_run_include)
        t1.start()
        assert entered_list.wait(timeout=5.0)
        # Concurrent exclude_items("/else") commits while include_items is listing.
        m.exclude_items("/else")
        allow_resume.set()
        t1.join(timeout=5.0)

    assert not t1_err
    assert m.excluded_items == {"/work/right", "/else"}


def test_r9_b9_case_only_team_home_migration_is_consistent(
    m: Any, tmp_path: Path
) -> None:
    """B9: Team switch changing /Home -> /HOME moves physical home and keeps personal files intact."""
    dbx = tmp_path / "dbx_r9_b9"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R9_B9", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"
    m._state.set("account", "path_root_type", "team")
    m._state.set("account", "home_path", "/Home")

    home_work = dbx / "Home" / "work"
    home_work.mkdir(parents=True)
    keep_f = dbx / "Home" / "keep.txt"
    keep_f.write_text("personal", encoding="utf-8")

    team_upper = core.TeamRootInfo(
        root_namespace_id="ns-root-2", home_namespace_id="ns-home-2", home_path="/HOME"
    )
    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(
                account_id="dbid:R9_B9", root_info=team_upper, team=Mock(name="T2")
            ),
        ),
        patch.object(m.sync.client, "update_path_root"),
    ):
        m.manager._update_path_root()

    top_names = [p.name for p in dbx.iterdir() if p.name != ".maestral.cache"]
    assert top_names == ["HOME"]
    assert (dbx / "HOME" / "keep.txt").read_text(encoding="utf-8") == "personal"


# ---- Round 10 regression tests (B1-B8, M1-M2) ---------------------------------------


def _r10_hash_bytes(data: bytes) -> str:
    h = DropboxContentHasher()
    h.update(data)
    return h.hexdigest()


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


def test_r10_b5_cross_fs_relocation_refuses_open_writer(
    m: Any, tmp_path: Path
) -> None:
    """B5: Cross-filesystem Dropbox relocation refuses to run while staged/detached files have open writers."""
    _require_kernel_leases()
    import shutil
    import tempfile

    shm_root = Path("/dev/shm")
    use_real_cross_fs = (
        shm_root.is_dir()
        and os.access(shm_root, os.W_OK)
        and os.stat(shm_root).st_dev != os.stat(tmp_path).st_dev
    )
    real_src_parent: Path | None = None
    if use_real_cross_fs:
        real_src_parent = Path(tempfile.mkdtemp(prefix="maestral_r10_b5_", dir="/dev/shm"))
        old_dbx = real_src_parent / "dbx_old"
    else:
        old_dbx = tmp_path / "dbx_old"
    new_dbx = tmp_path / "dbx_new"
    old_dbx.mkdir()

    try:
        m.cred_storage.save_creds("dbid:R10_B5", "tok")
        m.sync.dropbox_path = str(old_dbx)
        m.sync.local_cursor = 100.0
        m.sync.remote_cursor = "cursor-1"

        work = old_dbx / "work"
        work.mkdir()
        left = work / "left.txt"
        left.write_bytes(b"open-base")

        with open(left, "ab") as fh:
            with pytest.raises(MaestralApiError):
                m.exclude_items("/work")
            assert m.sync.has_pending_excluded_cleanup_for("/work")

            if use_real_cross_fs:
                with pytest.raises(MaestralApiError, match="cross-filesystem|open for writing"):
                    m.move_dropbox_directory(str(new_dbx))
            else:
                orig_stat = os.stat

                def _fake_cross_dev(p: Any, *args: Any, **kwargs: Any) -> Any:
                    st = orig_stat(p, *args, **kwargs)
                    if Path(p) == tmp_path:
                        return os.stat_result(
                            (st.st_mode, st.st_ino, st.st_dev + 999, *st[3:])
                        )
                    return st

                with (
                    patch("maestral.main.os.stat", side_effect=_fake_cross_dev),
                    pytest.raises(MaestralApiError, match="cross-filesystem|open for writing"),
                ):
                    m.move_dropbox_directory(str(new_dbx))

            # Source must remain unmoved and inode still linked so late writes survive!
            assert old_dbx.is_dir()
            assert not new_dbx.exists()
            assert os.fstat(fh.fileno()).st_nlink >= 1
            fh.write(b"-late-append")
            fh.flush()

        # Once the writer closes, pending excluded cleanup completes cleanly.
        m.sync.resume_pending_excluded_deletions()
        assert not m.sync.has_pending_excluded_cleanup_for("/work")

        # Also verify an open writer on a normal synced file blocks cross-FS relocation.
        active = old_dbx / "active.txt"
        active.write_bytes(b"live-open")
        with open(active, "ab") as afh:
            if use_real_cross_fs:
                with pytest.raises(MaestralApiError, match="open for writing"):
                    m.move_dropbox_directory(str(new_dbx))
            else:
                with (
                    patch("maestral.main.os.stat", side_effect=_fake_cross_dev),
                    pytest.raises(MaestralApiError, match="open for writing"),
                ):
                    m.move_dropbox_directory(str(new_dbx))
            assert old_dbx.is_dir() and not new_dbx.exists()
            afh.write(b"-tail")
            afh.flush()
        assert active.read_bytes() == b"live-open-tail"
    finally:
        if real_src_parent is not None:
            shutil.rmtree(real_src_parent, ignore_errors=True)


def test_r10_b7_relocation_journal_recovers_from_enospc_on_state_and_config_save(
    m: Any, tmp_path: Path
) -> None:
    """B7: Pre-move relocation journal recovers cleanly after ENOSPC on config save."""
    import shutil
    import tempfile

    shm_root = Path("/dev/shm")
    use_real_cross_fs = (
        shm_root.is_dir()
        and os.access(shm_root, os.W_OK)
        and os.stat(shm_root).st_dev != os.stat(tmp_path).st_dev
    )
    real_parents: list[Path] = []

    def _make_old_dbx(tag: str) -> Path:
        if use_real_cross_fs:
            p = Path(tempfile.mkdtemp(prefix=f"maestral_r10_b7_{tag}_", dir="/dev/shm"))
            real_parents.append(p)
            d = p / "dbx_old"
        else:
            d = tmp_path / f"dbx_old_{tag}"
        d.mkdir()
        return d

    try:
        # Case A: ENOSPC on conf.save() right after cross-FS publish (maestral.ini still has old_b!).
        old_b = _make_old_dbx("b")
        new_b = tmp_path / "dbx_new_b"
        m.cred_storage.save_creds("dbid:R10_B7", "tok")
        m.sync.dropbox_path = str(old_b)
        m.sync.local_cursor = 100.0
        m.sync.remote_cursor = "cursor-1"
        work_b = old_b / "work_b"
        work_b.mkdir()
        (work_b / "clean_b.txt").write_text("unchanged-b", encoding="utf-8")
        (old_b / "keep.txt").write_text("keep-b", encoding="utf-8")
        with (
            patch("maestral.sync.os.unlink", side_effect=PermissionError(errno.EACCES, "pause")),
            pytest.raises(MaestralApiError),
        ):
            m.exclude_items("/work_b")

        with (
            patch.object(
                m.sync._conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")
            ),
            pytest.raises(OSError),
        ):
            if use_real_cross_fs:
                m.move_dropbox_directory(str(new_b))
            else:
                orig_stat = os.stat

                def _cross_b(p: Any, *args: Any, **kwargs: Any) -> Any:
                    st = orig_stat(p, *args, **kwargs)
                    if Path(p) in (tmp_path, new_b):
                        return os.stat_result((st.st_mode, st.st_ino, st.st_dev + 999, *st[3:]))
                    return st

                with patch("maestral.main.os.stat", side_effect=_cross_b):
                    m.move_dropbox_directory(str(new_b))

        assert not old_b.exists()
        assert new_b.is_dir()

        # Cold restart recovers dropbox_path in maestral.ini AND finishes staged cleanup!
        m_restarted_b = Maestral(m.config_name)
        try:
            assert m_restarted_b.sync.dropbox_path == str(new_b.resolve())
            assert m_restarted_b.sync._conf.get("sync", "path") == str(new_b.resolve())
            assert (new_b / "keep.txt").read_text(encoding="utf-8") == "keep-b"
            m_restarted_b.sync.resume_pending_excluded_deletions()
            assert not (new_b / "work_b" / "clean_b.txt").exists()
            assert not m_restarted_b.sync.has_pending_excluded_cleanup_for("/work_b")
            assert not Path(m_restarted_b.sync._relocation_journal_path()).exists()
        finally:
            m_restarted_b.close()

        # Case B: remove_configuration() removes sidecar journals (.relocation_journal.json, .det.jsonl).
        cfg_sidecar = "r10_sidecar_cleanup"
        state_dir = Path(get_data_path("maestral"))
        reloc_j = state_dir / f"{cfg_sidecar}.relocation_journal.json"
        det_j = state_dir / f"{cfg_sidecar}.excl_{'a' * 32}.det.jsonl"
        reloc_j.write_text("{}", encoding="utf-8")
        det_j.write_text("{}\n", encoding="utf-8")
        remove_configuration(cfg_sidecar)
        assert not reloc_j.exists()
        assert not det_j.exists()
    finally:
        for rp in real_parents:
            shutil.rmtree(rp, ignore_errors=True)


# ---- Round 11 regression tests (B1-B6, M1-M4) ---------------------------------------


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


def test_r11_b3_interrupted_relocation_blocks_sync_and_prevents_remote_deletion(
    m: Any, tmp_path: Path
) -> None:
    """B3: Ambiguous/interrupted relocation journal blocks sync and prevents remote client.remove()."""
    import shutil
    import tempfile

    shm_root = Path("/dev/shm")
    use_real_cross_fs = (
        shm_root.is_dir()
        and os.access(shm_root, os.W_OK)
        and os.stat(shm_root).st_dev != os.stat(tmp_path).st_dev
    )
    real_parents: list[Path] = []

    def _make_old(tag: str) -> Path:
        if use_real_cross_fs:
            p = Path(tempfile.mkdtemp(prefix=f"maestral_r11_b3_{tag}_", dir="/dev/shm"))
            real_parents.append(p)
            d = p / "dbx_old"
        else:
            d = tmp_path / f"dbx_old_{tag}"
        d.mkdir()
        return d

    try:
        # Case A: Cross-FS move interrupted after copytree + deleting 1 source file (both roots survive).
        old_a = _make_old("a")
        new_a = tmp_path / "dbx_new_a"
        m.cred_storage.save_creds("dbid:R11_B3", "tok")
        m.sync.dropbox_path = str(old_a)
        m.sync.local_cursor = 100.0
        m.sync.remote_cursor = "cursor-1"

        work = old_a / "work"
        work.mkdir()
        f1 = work / "first.txt"
        f2 = work / "second.txt"
        f1.write_text("one", encoding="utf-8")
        f2.write_text("two", encoding="utf-8")
        with m.sync._database_access():
            m.sync._index_table.update(_make_index_entry("/work", item_type=ItemType.Folder))
            m.sync._index_table.update(_make_index_entry("/work/first.txt", rev="123"))
            m.sync._index_table.update(_make_index_entry("/work/second.txt", rev="124"))

        interrupted_stage: list[Path] = []
        orig_remove_stage = m.sync._remove_verified_relocation_source

        def _interrupt_stage_remove(old_stage_p: str, new_root_p: str) -> None:
            p_path = Path(old_stage_p)
            if ".maestral_old_" in p_path.name and not interrupted_stage:
                interrupted_stage.append(p_path)
                (p_path / "work" / "first.txt").unlink()
                raise OSError(errno.EIO, "simulated crash mid-stage-remove")
            orig_remove_stage(old_stage_p, new_root_p)

        with (
            patch.object(
                m.sync,
                "_remove_verified_relocation_source",
                side_effect=_interrupt_stage_remove,
            ),
            pytest.raises(OSError),
        ):
            if use_real_cross_fs:
                m.move_dropbox_directory(str(new_a))
            else:
                orig_stat = os.stat

                def _cross(p: Any, *args: Any, **kwargs: Any) -> Any:
                    st = orig_stat(p, *args, **kwargs)
                    if Path(p) in (tmp_path, new_a):
                        return os.stat_result((st.st_mode, st.st_ino, st.st_dev + 999, *st[3:]))
                    return st

                with patch("maestral.main.os.stat", side_effect=_cross):
                    m.move_dropbox_directory(str(new_a))

        assert interrupted_stage and interrupted_stage[0].is_dir() and new_a.is_dir()
        # Simulate new_a becoming unavailable AND even moving half-deleted stage
        # back to old_a: committed journal MUST refuse to accept incomplete old_a!
        new_a_moved_away = tmp_path / "dbx_new_a_offline"
        new_a.rename(new_a_moved_away)
        interrupted_stage[0].rename(old_a)

        m_restarted = Maestral(m.config_name)
        try:
            with patch.object(m_restarted.sync.client, "remove") as mock_rm:
                with pytest.raises(NoDropboxDirError):
                    m_restarted.sync.upload_local_changes_while_inactive()
                with pytest.raises(NoDropboxDirError):
                    m_restarted.sync.ensure_dropbox_folder_present()
                mock_rm.assert_not_called()
        finally:
            m_restarted.close()

        # Case B: ENOSPC on conf.save() followed by recreating an empty old_path dir.
        m.sync.clear_relocation_journal()
        old_b = _make_old("b")
        new_b = tmp_path / "dbx_new_b"
        m.sync.dropbox_path = str(old_b)
        (old_b / "work").mkdir()
        (old_b / "work" / "keep.txt").write_text("keep", encoding="utf-8")

        with (
            patch.object(m.sync._conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
            pytest.raises(OSError),
        ):
            m.move_dropbox_directory(str(new_b))

        assert not old_b.exists() and new_b.is_dir()
        old_b.mkdir()  # Empty recreated directory at original path!

        m_restarted_b = Maestral(m.config_name)
        try:
            with patch.object(m_restarted_b.sync.client, "remove") as mock_rm_b:
                with pytest.raises(NoDropboxDirError):
                    m_restarted_b.sync.upload_local_changes_while_inactive()
                mock_rm_b.assert_not_called()
        finally:
            m_restarted_b.close()
    finally:
        m.sync.clear_relocation_journal()
        for rp in real_parents:
            shutil.rmtree(rp, ignore_errors=True)


# ---- Round 12 adversarial regression tests (B1-B8, M1-M4) --------------------


def test_r12_b1_failed_relocation_preserves_independently_created_destination(
    m: Any, tmp_path: Path
) -> None:
    """B1: Concurrently created destination directories are NEVER deleted on failed relocation."""
    _require_kernel_leases()
    import shutil
    import tempfile

    shm_root = Path("/dev/shm")
    use_real_cross_fs = (
        shm_root.is_dir()
        and os.access(shm_root, os.W_OK)
        and os.stat(shm_root).st_dev != os.stat(tmp_path).st_dev
    )
    real_parents: list[Path] = []

    def _make_old(tag: str) -> Path:
        if use_real_cross_fs:
            p = Path(tempfile.mkdtemp(prefix=f"maestral_r12_b1_{tag}_", dir="/dev/shm"))
            real_parents.append(p)
            d = p / "dbx_old"
        else:
            d = tmp_path / f"dbx_old_{tag}"
        d.mkdir()
        (d / "mine.txt").write_text("source-data", encoding="utf-8")
        return d

    def _run_move(new_target: Path) -> None:
        if use_real_cross_fs:
            m.move_dropbox_directory(str(new_target))
        else:
            orig_stat = os.stat

            def _cross(p: Any, *args: Any, **kwargs: Any) -> Any:
                st = orig_stat(p, *args, **kwargs)
                if Path(p) in (tmp_path, new_target):
                    return os.stat_result((st.st_mode, st.st_ino, st.st_dev + 999, *st[3:]))
                return st

            with patch("maestral.main.os.stat", side_effect=_cross):
                m.move_dropbox_directory(str(new_target))

    try:
        m.cred_storage.save_creds("dbid:R12_B1", "tok")
        m.sync.local_cursor = 100.0
        m.sync.remote_cursor = "cursor-1"

        # Case 1: Independent destination created right BEFORE copytree starts.
        old_1 = _make_old("c1")
        new_1 = tmp_path / "independent_dest_1"
        m.sync.dropbox_path = str(old_1)
        orig_mkdtemp = tempfile.mkdtemp

        def _create_dest_before_copy(*args: Any, **kwargs: Any) -> str:
            res = orig_mkdtemp(*args, **kwargs)
            new_1.mkdir()
            (new_1 / "unrelated.txt").write_text("precious-user-data", encoding="utf-8")
            return res

        with (
            patch("maestral.main.tempfile.mkdtemp", side_effect=_create_dest_before_copy),
            pytest.raises(FileExistsError),
        ):
            _run_move(new_1)

        assert (new_1 / "unrelated.txt").read_text(encoding="utf-8") == "precious-user-data"
        assert (old_1 / "mine.txt").read_text(encoding="utf-8") == "source-data"
        assert not list(tmp_path.glob(".independent_dest_1.maestral_move_*"))

        # Case 2: Independent destination created right BEFORE rename_noreplace(tmp_dest, new_2).
        old_2 = _make_old("c2")
        new_2 = tmp_path / "independent_dest_2"
        m.sync.dropbox_path = str(old_2)
        orig_rename_noreplace = rename_noreplace

        def _create_dest_at_publish(src: str, dst: str) -> None:
            if Path(dst) == new_2:
                new_2.mkdir()
                (new_2 / "precious.txt").write_text("keep-me", encoding="utf-8")
            orig_rename_noreplace(src, dst)

        with (
            patch("maestral.main.rename_noreplace", side_effect=_create_dest_at_publish),
            pytest.raises(FileExistsError),
        ):
            _run_move(new_2)

        assert (new_2 / "precious.txt").read_text(encoding="utf-8") == "keep-me"
        assert (old_2 / "mine.txt").read_text(encoding="utf-8") == "source-data"
        assert not list(tmp_path.glob(".independent_dest_2.maestral_move_*"))

        # Case 3: Same-FS move refuses to overwrite a concurrently created EMPTY directory.
        old_3 = tmp_path / "same_fs_old"
        new_3 = tmp_path / "same_fs_empty_dest"
        old_3.mkdir()
        (old_3 / "s.txt").write_text("s", encoding="utf-8")
        m.sync.dropbox_path = str(old_3)

        def _create_empty_at_same_fs(src: str, dst: str) -> None:
            if Path(dst) == new_3:
                new_3.mkdir()
            orig_rename_noreplace(src, dst)

        with (
            patch("maestral.main.rename_noreplace", side_effect=_create_empty_at_same_fs),
            pytest.raises(FileExistsError),
        ):
            m.move_dropbox_directory(str(new_3))

        assert new_3.is_dir() and not (new_3 / "s.txt").exists()
        assert (old_3 / "s.txt").read_text(encoding="utf-8") == "s"
    finally:
        for rp in real_parents:
            shutil.rmtree(rp, ignore_errors=True)


def test_r12_b3_relocation_recovery_rejects_replaced_empty_destination(
    m: Any, tmp_path: Path
) -> None:
    """B3: Replacing destination with an empty directory after config-save failure is rejected."""
    old_d = tmp_path / "dbx_old_b3"
    new_d = tmp_path / "dbx_new_b3"
    old_d.mkdir()
    work = old_d / "work"
    work.mkdir()
    (work / "keep.txt").write_text("keep", encoding="utf-8")

    m.cred_storage.save_creds("dbid:R12_B3", "tok")
    m.sync.dropbox_path = str(old_d)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"
    with m.sync._database_access():
        m.sync._index_table.update(_make_index_entry("/work", item_type=ItemType.Folder))
        m.sync._index_table.update(_make_index_entry("/work/keep.txt", rev="123"))

    with (
        patch.object(m.sync._conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        m.move_dropbox_directory(str(new_d))

    assert not old_d.exists() and new_d.is_dir()
    # Replace destination with a freshly created empty directory!
    moved_real = tmp_path / "dbx_new_b3_real"
    new_d.rename(moved_real)
    new_d.mkdir()

    m_restarted = Maestral(m.config_name)
    try:
        with patch.object(m_restarted.sync.client, "remove") as mock_rm:
            with pytest.raises(NoDropboxDirError):
                m_restarted.sync.upload_local_changes_while_inactive()
            with pytest.raises(NoDropboxDirError):
                m_restarted.sync.ensure_dropbox_folder_present()
            mock_rm.assert_not_called()
    finally:
        m_restarted.sync.clear_relocation_journal()
        m_restarted.close()


# ---- Round 13 adversarial regression tests -----------------------------------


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


def test_r14_b4_cleanup_never_recreates_vanished_dropbox_root(
    m: Any, tmp_path: Path
) -> None:
    """R14 B4: Vanishing Dropbox root before exclusion staging or cache creation is NEVER recreated."""
    dbx1 = tmp_path / "dbx_r14_b4_a"
    moved1 = tmp_path / "dbx_r14_b4_a_moved"
    dbx1.mkdir()
    m.cred_storage.save_creds("dbid:R14_B4", "tok")
    m.sync.dropbox_path = str(dbx1)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"
    (dbx1 / "keep.txt").write_text("important", encoding="utf-8")
    (dbx1 / "excl").mkdir()
    (dbx1 / "excl" / "x.txt").write_text("x", encoding="utf-8")

    # Rename the entire Dropbox root away right before staging makedirs runs.
    orig_makedirs_in_dbx = m.sync._makedirs_inside_dropbox

    def _vanish_root_before_excl_stage(target_dir: str, **kw: Any) -> None:
        if dbx1.exists():
            dbx1.rename(moved1)
        orig_makedirs_in_dbx(target_dir, **kw)

    with (
        patch.object(
            m.sync, "_makedirs_inside_dropbox", side_effect=_vanish_root_before_excl_stage
        ),
        pytest.raises(NoDropboxDirError),
    ):
        m.sync.remove_excluded_local_path("/excl", norm_local=str(dbx1 / "excl"))
    assert not dbx1.exists()

    # ensure_cache_dir_present() on a vanished root raises NoDropboxDirError without recreating root.
    with pytest.raises(NoDropboxDirError):
        m.sync.ensure_cache_dir_present()
    assert not dbx1.exists()


def test_r14_b5_open_writer_preserved_on_team_departure_and_remote_replace(
    m: Any, tmp_path: Path
) -> None:
    """R14 B5: Open writers keep st_nlink >= 1 during team departure, remote file update, and remote folder replace."""
    _require_kernel_leases()
    dbx = tmp_path / "dbx_r14_b5"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R14_B5", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"
    fake_acct = Mock(
        account_id="dbid:R14_B5",
        display_name="Test User",
        email="test@example.com",
    )

    # Case A: Team departure preserves indexed file held open for append.
    team_dir = dbx / "TeamShared"
    team_dir.mkdir()
    team_file = team_dir / "doc.txt"
    team_file.write_bytes(b"team-v1")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry("/TeamShared", item_type=ItemType.Folder, last_sync=9999999999.0)
        )
        m.sync._index_table.update(
            _make_index_entry(
                "/TeamShared/doc.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"team-v1"),
            )
        )

    with open(team_file, "ab") as wfh:
        with os.scandir(dbx) as scan_it:
            entry = next(e for e in scan_it if e.name == "TeamShared")
            m.manager._remove_or_preserve_team_entry(entry)
        assert os.fstat(wfh.fileno()).st_nlink >= 1
        wfh.write(b"-late-team")
        wfh.flush()

    backups = list(tmp_path.glob("TeamShared (*unsynced team backup*)"))
    assert backups and (backups[0] / "doc.txt").read_bytes() == b"team-v1-late-team"

    # Case B: Remote file replacement preserves open writer when kernel leases are available,
    # and replaces cleanly with zero cache leak when leases are unavailable (macOS/foreign-owned).
    _require_kernel_leases()
    rf = dbx / "rep_default.txt"
    rf.write_bytes(b"orig-v1")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/rep_default.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"orig-v1"),
            )
        )

    def _fake_download(_dbx_path: str, dst: str, **_kw: Any) -> FileMetadata:
        Path(dst).write_bytes(b"remote-v2")
        return FileMetadata(
            name=rf.name,
            path_lower="/rep_default.txt",
            path_display="/rep_default.txt",
            id="id:rep_default",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r2",
            size=9,
            content_hash=_r10_hash_bytes(b"remote-v2"),
            symlink_target=None,
            shared=False,
            modified_by="dbid:R14_B5",
            is_downloadable=True,
        )

    ev_file = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        dbx_path="/rep_default.txt",
        dbx_path_lower="/rep_default.txt",
        local_path=str(rf),
        status=SyncStatus.Queued,
        size=9,
        sync_time=0.0,
        completed=0,
        rev="r2",
        content_hash=_r10_hash_bytes(b"remote-v2"),
        change_dbid="dbid:R14_B5",
    )
    with open(rf, "ab") as wfh:
        with (
            patch.object(m.sync.client, "get_account_info", return_value=fake_acct),
            patch.object(m.sync.client, "download", side_effect=_fake_download),
        ):
            m.sync._on_remote_file(ev_file)
        assert os.fstat(wfh.fileno()).st_nlink >= 1
        wfh.write(b"-late-write")
        wfh.flush()

    assert rf.read_bytes() == b"remote-v2"
    cc_matches = [
        p
        for p in dbx.glob("rep_default*")
        if p != rf and p.read_bytes() == b"orig-v1-late-write"
    ]
    assert cc_matches

    # Case C: Remote folder replacing an indexed file preserves open writer.
    rdir = dbx / "file_to_dir"
    rdir.write_bytes(b"file-v1")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/file_to_dir",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"file-v1"),
            )
        )
    ev_dir = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Added,
        dbx_path="/file_to_dir",
        dbx_path_lower="/file_to_dir",
        dbx_id="id:folder_r14",
        local_path=str(rdir),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
        rev="folder",
        change_dbid="dbid:R14_B5",
    )
    with open(rdir, "ab") as wfh:
        with patch.object(m.sync.client, "get_account_info", return_value=fake_acct):
            m.sync._on_remote_folder(ev_dir)
        assert os.fstat(wfh.fileno()).st_nlink >= 1
        wfh.write(b"-late-folder")
        wfh.flush()
    assert rdir.is_dir()
    if not _kernel_leases_available():
        m.sync.resume_pending_excluded_deletions()
    assert any(
        p.is_file() and p.read_bytes() == b"file-v1-late-folder"
        for p in dbx.glob("file_to_dir*")
    )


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


def test_r16_relocation_incomplete_dest_and_partial_include_case_variant(
    m: Any, tmp_path: Path
) -> None:
    """Round 16 B2/B3: cross-FS relocation rejects incomplete dest; partial include finds cased siblings."""
    dbx = tmp_path / "dbx_r16_rel"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R16_2", "tok")
    m.sync.dropbox_path = str(dbx)

    # 1. Partial include on case-sensitive FS when /Work (capital W) is on disk and
    # excluded_items stores normalized "/work".
    if m.sync.is_fs_case_sensitive:
        work_dir = dbx / "Work"
        work_dir.mkdir()
        (work_dir / "a.txt").write_bytes(b"public")
        (work_dir / "secret.txt").write_bytes(b"private-must-stay-excluded")
        m.sync.excluded_items = {"/work"}
        children = m.sync.get_local_excluded_direct_children("/work")
        assert "/work/secret.txt" in children
        assert "/work/a.txt" in children

    # 2. Normal cross-FS move_dropbox_directory MUST reject destination missing an indexed child.
    sub = dbx / "sub"
    sub.mkdir()
    a_file = sub / "a"
    a_file.write_bytes(b"indexed-data")
    a_hash = _r10_hash_bytes(b"indexed-data")
    m.sync._index_table.save(
        IndexEntry(
            dbx_id="id:r16_sub",
            dbx_path_cased="/sub",
            dbx_path_lower="/sub",
            item_type=ItemType.Folder,
            last_sync=time.time(),
            rev="folder",
            content_hash=None,
            symlink_target=None,
        )
    )
    m.sync._index_table.save(
        IndexEntry(
            dbx_id="id:r16_a",
            dbx_path_cased="/sub/a",
            dbx_path_lower="/sub/a",
            item_type=ItemType.File,
            last_sync=time.time(),
            rev="r1",
            content_hash=a_hash,
            symlink_target=None,
        )
    )

    new_dest = tmp_path / "dest_incomplete"
    orig_stat = os.stat

    def _fake_cross_dev(p: Any, *a: Any, **kw: Any) -> Any:
        r = orig_stat(p, *a, **kw)
        if Path(p) == new_dest.parent:
            v = list(r)
            v[2] = r.st_dev + 7777
            return os.stat_result(v)
        return r

    orig_write_j = m.sync.write_relocation_journal

    def _remove_child_on_commit(*a: Any, **kw: Any) -> None:
        orig_write_j(*a, **kw)
        if kw.get("phase") == "committed" and (new_dest / "sub" / "a").exists():
            (new_dest / "sub" / "a").unlink()

    with (
        patch("maestral.main.os.stat", side_effect=_fake_cross_dev),
        patch.object(
            m.sync, "write_relocation_journal", side_effect=_remove_child_on_commit
        ),
        pytest.raises(MaestralApiError, match="changed or is incomplete"),
    ):
        m.move_dropbox_directory(str(new_dest))

    # Relocation journal must remain intact to block unintended remote remove('/sub/a')!
    assert m.sync.has_unresolved_relocation_journal()
    m.sync.clear_relocation_journal()


def test_r16_team_migration_exact_case_unavailable_leases_and_rename_fallback(
    m: Any, tmp_path: Path
) -> None:
    """Round 16 Material 1/2/3: team migration Me/ vs me/, unavailable-lease rescue, rename fallback."""
    from maestral import sync as sync_mod
    from maestral.utils import path as path_utils
    from maestral.utils.path import rename_noreplace

    # 1. Material 1: On case-sensitive FS with both Me/ and me/, team departure MUST pick exact Me/
    # regardless of scandir enumeration order!
    dbx = tmp_path / "dbx_r16_tm"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:R16_TM", "tok")
    m.sync.dropbox_path = str(dbx)
    if m.sync.is_fs_case_sensitive:
        m._state.set("account", "path_root_type", "team")
        m._state.set("account", "home_path", "/Me")
        (dbx / "Me").mkdir()
        (dbx / "Me" / "personal.txt").write_bytes(b"real-personal")
        (dbx / "me").mkdir()
        (dbx / "me" / "other.txt").write_bytes(b"unsynced-lowercase")

        orig_get_equiv = path_utils.get_existing_equivalent_paths

        def _lowercase_first(
            p: str, root: str = os.sep, *a: Any, **kw: Any
        ) -> list[str]:
            res = orig_get_equiv(p, root, *a, **kw)
            # Force lowercase "me" FIRST to prove exact-case selection does not depend on order.
            return sorted(
                res, key=lambda s: (0 if os.path.basename(s) == "me" else 1, s)
            )

        user_root = core.UserRootInfo(root_namespace_id="u", home_namespace_id="u")
        with (
            patch(
                "maestral.manager.get_existing_equivalent_paths",
                side_effect=_lowercase_first,
            ),
            patch.object(
                m.sync.client,
                "get_account_info",
                return_value=Mock(
                    account_id="dbid:R16_TM", root_info=user_root, team=None
                ),
            ),
            patch.object(m.sync.client, "update_path_root"),
        ):
            m.manager._update_path_root()

        assert (dbx / "personal.txt").read_bytes() == b"real-personal"
        assert not (dbx / "other.txt").exists()
        backups = list(tmp_path.glob("me (*unsynced team backup*)"))
        assert (
            backups and (backups[0] / "other.txt").read_bytes() == b"unsynced-lowercase"
        )

    # 2. Material 2: Unavailable leases + remote file replacing local folder with modified & unchanged children:
    # modified child MUST be preserved as a conflicted copy while unchanged child is cleanly deleted
    # with ZERO files retained in .maestral.cache!
    dbx2 = tmp_path / "dbx_r16_tomb"
    dbx2.mkdir()
    m.sync.dropbox_path = str(dbx2)
    folder = dbx2 / "docs"
    folder.mkdir()
    unchanged = folder / "unchanged.txt"
    modified = folder / "modified.txt"
    unchanged.write_bytes(b"same-v1")
    modified.write_bytes(b"edited-local-v2")
    h_unch = _r10_hash_bytes(b"same-v1")
    h_mod = _r10_hash_bytes(b"orig-v1")
    now_t = time.time() + 60
    m.sync._index_table.save(
        IndexEntry(
            dbx_id="id:d",
            dbx_path_cased="/docs",
            dbx_path_lower="/docs",
            item_type=ItemType.Folder,
            last_sync=now_t,
            rev="folder",
            content_hash=None,
            symlink_target=None,
        )
    )
    m.sync._index_table.save(
        IndexEntry(
            dbx_id="id:u",
            dbx_path_cased="/docs/unchanged.txt",
            dbx_path_lower="/docs/unchanged.txt",
            item_type=ItemType.File,
            last_sync=now_t,
            rev="r1",
            content_hash=h_unch,
            symlink_target=None,
        )
    )
    m.sync._index_table.save(
        IndexEntry(
            dbx_id="id:m",
            dbx_path_cased="/docs/modified.txt",
            dbx_path_lower="/docs/modified.txt",
            item_type=ItemType.File,
            last_sync=now_t,
            rev="r2",
            content_hash=h_mod,
            symlink_target=None,
        )
    )

    remote_doc_bytes = b"remote-file-replacing-dir"
    ev_rep = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/docs",
        dbx_path_lower="/docs",
        local_path=str(folder),
        dbx_id="id:d_file",
        rev="r_file",
        content_hash=_r10_hash_bytes(remote_doc_bytes),
        size=len(remote_doc_bytes),
        completed=0,
    )

    def _dl_docs(_rev: str, dst: str, **_kw: Any) -> FileMetadata:
        Path(dst).write_bytes(remote_doc_bytes)
        return FileMetadata(
            name="docs",
            path_lower="/docs",
            path_display="/docs",
            id="id:d_file",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r_file",
            size=len(remote_doc_bytes),
            content_hash=_r10_hash_bytes(remote_doc_bytes),
            symlink_target=None,
            shared=False,
            modified_by="dbid:R16_TM",
            is_downloadable=True,
        )

    with (
        patch.object(sync_mod, "_F_SETLEASE", None),
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(account_id="dbid:R16_TM", display_name="User", email="u@e.com"),
        ),
        patch.object(m.sync.client, "download", side_effect=_dl_docs),
    ):
        status_rep = m.sync._on_remote_file(ev_rep)

    assert status_rep is SyncStatus.Conflict
    assert folder.read_bytes() == remote_doc_bytes
    rescued = list(dbx2.glob("docs (*conflicted copy*)/modified.txt"))
    assert rescued and rescued[0].read_bytes() == b"edited-local-v2"
    # Zero .maestral.cache tombstone retention leak under unavailable leases!
    cache_dir = dbx2 / ".maestral.cache"
    assert not (cache_dir / "tombstone_cleanup").exists()

    # 3. Material 3: rename_noreplace fallback NEVER deletes a replacement arriving right before removal!
    src3 = tmp_path / "r16_rn_src"
    dst3 = tmp_path / "r16_rn_dst"
    src3.write_bytes(b"first-inode")
    orig_rename = os.rename
    raced_rn = False

    def _replace_before_detach_rename(s: Any, d: Any) -> None:
        nonlocal raced_rn
        if (
            not raced_rn
            and Path(s) == src3
            and ".maestral.excl." in os.path.basename(str(d))
        ):
            raced_rn = True
            rep = tmp_path / "r16_rn_rep"
            rep.write_bytes(b"concurrent-replacement-after-link")
            os.replace(rep, src3)
        orig_rename(s, d)

    with (
        patch.object(path_utils, "_LIBC", None),
        patch.object(os, "rename", side_effect=_replace_before_detach_rename),
    ):
        rename_noreplace(str(src3), str(dst3))

    assert dst3.read_bytes() == b"first-inode"
    assert src3.read_bytes() == b"concurrent-replacement-after-link"


# ---- Fable 5.2 & Round 17 simplification / operational-safety regression tests -------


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


def test_special_files_skipped_in_excluded_and_deleted_dirs(
    m: Any, tmp_path: Path
) -> None:
    """Sockets and FIFOs inside excluded/deleted dirs are skipped cleanly without hanging or wedging."""
    import socket
    from contextlib import chdir

    dbx = tmp_path / "dbx_special"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:SPEC_1", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    excl = dbx / "with_special"
    excl.mkdir()
    (excl / "normal.txt").write_bytes(b"ok")
    fifo_p = excl / "pipe.fifo"
    os.mkfifo(fifo_p)
    sock_p = excl / "ipc.sock"
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        # The test directory alone can exceed the platform socket path limit.
        with chdir(excl):
            srv.bind(sock_p.name)
        # Excluding folder with regular file + FIFO + socket deletes regular file and skips special files cleanly.
        m.exclude_items("/with_special")
        assert "/with_special" in m.sync.excluded_items
        assert not excl.exists()
        assert not m.sync.has_pending_excluded_cleanup_for("/with_special")
    finally:
        srv.close()


def test_atomic_remote_file_update_no_unlink_before_replace(
    m: Any, tmp_path: Path
) -> None:
    """Verified remote file update uses atomic overwrite=True move without pre-unlinking target."""
    from maestral import sync as sync_mod

    dbx = tmp_path / "dbx_atomic_upd"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:ATOM_1", "tok")
    m.sync.dropbox_path = str(dbx)
    target = dbx / "live.txt"
    target.write_bytes(b"v1-live")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/live.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"v1-live"),
            )
        )

    def _dl(_rev: str, dst: str, **_kw: Any) -> FileMetadata:
        Path(dst).write_bytes(b"v2-live")
        return FileMetadata(
            name="live.txt",
            path_lower="/live.txt",
            path_display="/live.txt",
            id="id:live",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r2",
            size=7,
            content_hash=_r10_hash_bytes(b"v2-live"),
            symlink_target=None,
            shared=False,
            modified_by="dbid:ATOM_1",
            is_downloadable=True,
        )

    ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        dbx_path="/live.txt",
        dbx_path_lower="/live.txt",
        local_path=str(target),
        status=SyncStatus.Queued,
        size=7,
        sync_time=0.0,
        completed=0,
        rev="r2",
        content_hash=_r10_hash_bytes(b"v2-live"),
    )

    unlinked_targets: list[str] = []
    orig_unlink = os.unlink

    def _watch_unlink(p: Any, *a: Any, **kw: Any) -> None:
        if Path(os.fsdecode(p)) == target:
            unlinked_targets.append(os.fsdecode(p))
        orig_unlink(p, *a, **kw)

    move_overwrites: list[bool] = []
    orig_move = sync_mod.move

    def _watch_move(src: str, dst: str, **kw: Any) -> Any:
        if Path(dst) == target:
            move_overwrites.append(bool(kw.get("overwrite", True)))
        return orig_move(src, dst, **kw)

    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(account_id="dbid:ATOM_1", display_name="User", email="u@e.com"),
        ),
        patch.object(m.sync.client, "download", side_effect=_dl),
        patch("maestral.sync.os.unlink", side_effect=_watch_unlink),
        patch("maestral.sync.move", side_effect=_watch_move),
    ):
        assert m.sync._on_remote_file(ev) is SyncStatus.Done

    assert target.read_bytes() == b"v2-live"
    assert unlinked_targets == [], "Target must not be unlinked before atomic replace"
    assert move_overwrites == [True]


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


def test_appdirs_strips_inherited_setgid_bit(tmp_path: Path) -> None:
    """to_full_path(..., dir_mode=0o700) strips inherited setgid bits (02700 -> 0700)."""
    import stat

    from maestral.utils.appdirs import to_full_path

    app_dir = tmp_path / "setgid_app_dir"
    app_dir.mkdir(mode=0o700)
    os.chmod(app_dir, 0o2700)
    if (os.lstat(app_dir).st_mode & stat.S_ISGID) == 0:
        pytest.skip("Filesystem does not preserve setgid bit on test directory")

    to_full_path(str(tmp_path), "setgid_app_dir", None, create=True, dir_mode=0o700)
    assert (os.lstat(app_dir).st_mode & 0o7777) == 0o700


def test_partial_include_preserves_excluded_local_sibling_across_scans(
    m: Any, tmp_path: Path
) -> None:
    """Partial include_items('/Work/a.txt') keeps /Work/secret.txt excluded without conflict rename or upload."""
    dbx = tmp_path / "dbx_partial_sib"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:PSIB_1", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    work = dbx / "Work"
    work.mkdir()
    a_file = work / "a.txt"
    secret = work / "secret.txt"
    a_file.write_bytes(b"public-a")
    secret.write_bytes(b"private-secret")
    m.sync.excluded_items = {"/work"}

    entries = [
        core.FileMetadata(
            name="a.txt",
            path_lower="/work/a.txt",
            path_display="/Work/a.txt",
            id="id:a",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r1",
            size=8,
            content_hash=_r10_hash_bytes(b"public-a"),
            symlink_target=None,
            shared=False,
            modified_by=None,
            is_downloadable=True,
        ),
    ]
    list_res = core.ListFolderResult(entries=entries, has_more=False, cursor="c1")
    with patch.object(m.client, "list_folder_iterator", return_value=iter([list_res])):
        m.include_items("/Work/a.txt")

    assert "/work/secret.txt" in m.sync.excluded_items
    assert "/work/a.txt" not in m.sync.excluded_items

    # Across repeated offline scans + selective-sync conflict checks, secret.txt is never renamed or uploaded!
    for _ in range(2):
        events, _ = m.sync._get_local_changes_while_inactive()
        assert not any(Path(e.src_path) == secret for e in events)
        ev_secret = SyncEvent(
            direction=SyncDirection.Up,
            item_type=ItemType.File,
            change_type=ChangeType.Added,
            dbx_path="/Work/secret.txt",
            dbx_path_lower="/work/secret.txt",
            local_path=str(secret),
            status=SyncStatus.Queued,
            size=14,
            sync_time=0.0,
            completed=0,
        )
        assert m.sync._handle_selective_sync_conflict(ev_secret) is True
        assert secret.exists() and secret.read_bytes() == b"private-secret"
        assert list(work.glob("*selective sync conflict*")) == []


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


def test_non_overwriting_case_change_and_team_backup_collisions(
    m: Any, tmp_path: Path
) -> None:
    """_apply_case_change and team backup moves never overwrite concurrently created colliding files."""
    dbx = tmp_path / "dbx_no_clobber"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:NOCLOB_1", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.client._cached_account_info = Mock(
        account_id="dbid:NOCLOB_1", display_name="User", email="u@e.com"
    )

    if m.sync.is_fs_case_sensitive:
        old_case = dbx / "note.txt"
        new_case = dbx / "Note.txt"
        old_case.write_bytes(b"indexed-lower")
        with m.sync._database_access():
            m.sync._index_table.update(
                _make_index_entry("/note.txt", rev="r1", last_sync=9999999999.0)
            )
        ev_case = SyncEvent(
            direction=SyncDirection.Down,
            item_type=ItemType.File,
            change_type=ChangeType.Modified,
            dbx_path="/Note.txt",
            dbx_path_lower="/note.txt",
            local_path=str(new_case),
            status=SyncStatus.Queued,
            size=13,
            sync_time=0.0,
            completed=0,
            change_dbid="dbid:NOCLOB_1",
        )
        from maestral import sync as sync_mod

        orig_move = sync_mod.move
        raced = False

        def _collide_on_case_move(src: str, dst: str, **kw: Any) -> Any:
            nonlocal raced
            if not raced and Path(src) == old_case and Path(dst) == new_case:
                raced = True
                new_case.write_bytes(b"concurrent-upper-data")
            return orig_move(src, dst, **kw)

        with patch("maestral.sync.move", side_effect=_collide_on_case_move):
            m.sync._apply_case_change(ev_case)

        assert new_case.read_bytes() == b"indexed-lower"
        ccs = list(dbx.glob("Note (*conflicted copy*).txt"))
        assert ccs and ccs[0].read_bytes() == b"concurrent-upper-data"

    # Team backup collision: pre-existing backup file must never be clobbered.
    team_f = dbx / "TeamUnsynced.txt"
    team_f.write_bytes(b"unsynced-team-work")
    pre_backup = tmp_path / "TeamUnsynced (unsynced team backup).txt"
    pre_backup.write_bytes(b"existing-backup-must-survive")
    with os.scandir(dbx) as scan_it:
        entry = next(e for e in scan_it if e.name == "TeamUnsynced.txt")
        m.manager._remove_or_preserve_team_entry(entry)
    assert pre_backup.read_bytes() == b"existing-backup-must-survive"
    all_backups = list(tmp_path.glob("TeamUnsynced (*unsynced team backup*).txt"))
    assert len(all_backups) == 2
    assert {p.read_bytes() for p in all_backups} == {
        b"existing-backup-must-survive",
        b"unsynced-team-work",
    }


def test_malformed_relocation_journal_quarantined_and_names_path(
    m: Any, tmp_path: Path
) -> None:
    """Corrupt or non-dict relocation journals are quarantined and raise NoDropboxDirError naming the path."""
    dbx = tmp_path / "dbx_malformed_j"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:MALJ_1", "tok")
    m.sync.dropbox_path = str(dbx)
    j_path = Path(m.sync._relocation_journal_path())

    for payload in ("{not-valid-json", '["a-list-not-dict"]'):
        j_path.write_text(payload, encoding="utf-8")
        with pytest.raises(NoDropboxDirError) as exc_info:
            m.sync.ensure_relocation_reconciled()
        assert str(j_path) in str(exc_info.value) or j_path.name in str(exc_info.value)
        assert not j_path.exists()
        quarantined = list(j_path.parent.glob(f"{j_path.name}.corrupt.*"))
        assert quarantined, "Malformed journal should be quarantined"
        for q in quarantined:
            q.unlink()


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


def test_double_enospc_exclude_rollback_never_deletes_uncommitted_dir(
    m: Any, tmp_path: Path
) -> None:
    """If conf.save() AND rollback discard() both fail with ENOSPC, cleanup never deletes non-excluded data."""
    dbx = tmp_path / "dbx_double_enospc"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:DENOSPC_1", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    secret = dbx / "secret"
    secret.mkdir()
    keep = secret / "keep.txt"
    keep.write_bytes(b"must-not-be-deleted")

    orig_state_save = m.sync._state.save
    state_saves = {"n": 0}

    def _fail_second_state_save(*args: Any, **kwargs: Any) -> Any:
        state_saves["n"] += 1
        if state_saves["n"] >= 2:
            raise OSError(errno.ENOSPC, "disk full on rollback discard")
        return orig_state_save(*args, **kwargs)

    with (
        patch.object(m.sync._conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        patch.object(m.sync._state, "save", side_effect=_fail_second_state_save),
        pytest.raises(OSError),
    ):
        m.exclude_items("/secret")

    # Config rolled back cleanly, while an orphaned uncommitted marker remained in state.
    assert "/secret" not in m.sync.excluded_items
    assert not m.sync.has_pending_excluded_cleanup_for("/secret")

    # Resuming cleanup after disk space returns MUST discard the orphan marker WITHOUT deleting /secret!
    m.sync.resume_pending_excluded_deletions()
    assert keep.exists() and keep.read_bytes() == b"must-not-be-deleted"
    assert list(m.sync._pending_excluded_deletions) == []


def test_remote_deletion_preserves_partial_include_local_sibling_protection(
    m: Any, tmp_path: Path
) -> None:
    """Remote deletion of /Work/secret.txt or /Work never clears preserve_local protection or deletes/uploads it."""
    dbx = tmp_path / "dbx_rem_del_sib"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:RDSIB_1", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"

    work = dbx / "Work"
    work.mkdir()
    a_file = work / "a.txt"
    secret = work / "secret.txt"
    a_file.write_bytes(b"public-a")
    secret.write_bytes(b"private-secret")
    m.sync.excluded_items = {"/work"}

    entries = [
        core.FileMetadata(
            name="a.txt",
            path_lower="/work/a.txt",
            path_display="/Work/a.txt",
            id="id:a",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r1",
            size=8,
            content_hash=_r10_hash_bytes(b"public-a"),
            symlink_target=None,
            shared=False,
            modified_by=None,
            is_downloadable=True,
        ),
    ]
    list_res = core.ListFolderResult(entries=entries, has_more=False, cursor="c1")
    with patch.object(m.client, "list_folder_iterator", return_value=iter([list_res])):
        m.include_items("/Work/a.txt")

    assert "/work/secret.txt" in m.sync.excluded_items
    assert m.sync.has_preserved_local_exclusion_covering("/work/secret.txt")

    # Case A: Remote deletes /Work/secret.txt directly — must stay excluded & protected!
    ev_del_secret = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/Work/secret.txt",
        dbx_path_lower="/work/secret.txt",
        local_path=str(secret),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    m.sync.apply_remote_changes([ev_del_secret])
    assert "/work/secret.txt" in m.sync.excluded_items
    assert m.sync.has_preserved_local_exclusion_covering("/work/secret.txt")
    assert secret.exists() and secret.read_bytes() == b"private-secret"

    # Case B: Remote deletes parent /Work (with BOTH a.txt AND secret.txt indexed) —
    # must delete verified unchanged a.txt immediately (never re-uploading it) while
    # preserving indexed & protected /Work/secret.txt untouched!
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry("/Work", item_type=ItemType.Folder, last_sync=9999999999.0)
        )
        m.sync._index_table.update(
            _make_index_entry(
                "/Work/a.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"public-a"),
            )
        )
        m.sync._index_table.update(
            _make_index_entry(
                "/Work/secret.txt",
                rev="r2",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"private-secret"),
            )
        )
    ev_del_work = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        dbx_path="/Work",
        dbx_path_lower="/work",
        local_path=str(work),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    m.sync.apply_remote_changes([ev_del_work])
    assert secret.exists() and secret.read_bytes() == b"private-secret"
    assert not a_file.exists()
    assert "/work/secret.txt" in m.sync.excluded_items
    assert m.sync.has_preserved_local_exclusion_covering("/work/secret.txt")
    events, _ = m.sync._get_local_changes_while_inactive()
    assert not any(Path(e.src_path) == secret for e in events)
    assert not any(Path(e.src_path) == a_file for e in events)


def test_astra_final_review_blockers_team_migration_conflict_copy_staged_case_and_enospc(
    m: Any, tmp_path: Path
) -> None:
    """Covers all P0/P1 blockers found in Astra 6.3 final review without adding bloat."""
    from maestral import sync as sync_mod

    # 1. Team migration (user -> team): pre-migration cleanup runs BEFORE moving dirs
    # (so pending /Home/note never deletes personal /note) AND preserve_local siblings
    # remap to /home/... so they stay protected from upload.
    dbx1 = tmp_path / "dbx_tm_order"
    dbx1.mkdir()
    m.cred_storage.save_creds("dbid:ASTRA_FIN", "tok")
    m.sync.dropbox_path = str(dbx1)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"
    m._state.set("account", "path_root_type", "user")
    m._state.set("account", "home_path", "")

    personal_note = dbx1 / "note"
    personal_note.write_bytes(b"personal-note-must-survive")
    priv_dir = dbx1 / "work"
    priv_dir.mkdir()
    priv_secret = priv_dir / "secret.txt"
    priv_secret.write_bytes(b"private-before-team")

    # Simulate an uncompleted in-place exclusion for /home/note + a preserve_local sibling /work/secret.txt.
    m.sync.excluded_items = {"/home/note", "/work/secret.txt"}
    m.sync._pending_excluded_deletions.replace(
        [],
        [
            m.sync._format_pending_exclusion(
                {"id": "p1", "dbx_path": "/home/note", "rel_path": "Home/note"}
            ),
            m.sync._format_pending_exclusion(
                {"dbx_path": "/work/secret.txt", "preserve_local": True}
            ),
        ],
    )
    m.sync._refresh_pending_excluded_cache()

    team_root = core.TeamRootInfo(
        root_namespace_id="ns-root", home_namespace_id="ns-home", home_path="/Home"
    )
    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(
                account_id="dbid:ASTRA_FIN", root_info=team_root, team=Mock(name="T")
            ),
        ),
        patch.object(m.sync.client, "update_path_root"),
    ):
        m.manager._update_path_root()

    assert (dbx1 / "Home" / "note").read_bytes() == b"personal-note-must-survive"
    assert "/home/work/secret.txt" in m.sync.excluded_items
    assert m.sync.has_preserved_local_exclusion_covering("/home/work/secret.txt")
    assert (dbx1 / "Home" / "work" / "secret.txt").read_bytes() == b"private-before-team"
    ev_after_tm, _ = m.sync._get_local_changes_while_inactive()
    assert not any(
        Path(e.src_path) == (dbx1 / "Home" / "work" / "secret.txt") for e in ev_after_tm
    )

    # 2. Same-tick cached hash bypass on destructive verification (remote delete).
    dbx2 = tmp_path / "dbx_same_tick"
    dbx2.mkdir()
    m.sync.dropbox_path = str(dbx2)
    m.sync.excluded_items = set()
    m.sync._pending_excluded_deletions.clear()
    m.sync._refresh_pending_excluded_cache()
    f_tick = dbx2 / "tick.txt"
    f_tick.write_bytes(b"AAAA")
    h_a = _r10_hash_bytes(b"AAAA")
    with m.sync._database_access():
        m.sync._index_table.clear()
        m.sync._index_table.update(
            _make_index_entry(
                "/tick.txt", rev="r1", last_sync=9999999999.0, content_hash_val=h_a
            )
        )
    # Edit AAAA -> BBBB and poison hash_cache with matching stat timestamps & stale hash_a!
    f_tick.write_bytes(b"BBBB")
    st_b = os.lstat(f_tick)
    m.sync._save_local_hash(
        st_b.st_ino,
        str(f_tick),
        h_a,
        st_b.st_mtime,
        device=st_b.st_dev,
        size=st_b.st_size,
        mtime_ns=st_b.st_mtime_ns,
        ctime_ns=st_b.st_ctime_ns,
    )
    ev_del_tick = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        dbx_path="/tick.txt",
        dbx_path_lower="/tick.txt",
        local_path=str(f_tick),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    assert m.sync._on_remote_deleted(ev_del_tick) in (
        SyncStatus.Skipped,
        SyncStatus.Conflict,
    )
    assert f_tick.read_bytes() == b"BBBB"

    # 3. Remote file replacing /Work remaps preserve_local exclusion onto conflict copy dir.
    work3 = dbx2 / "Work"
    work3.mkdir()
    sec3 = work3 / "secret.txt"
    sec3.write_bytes(b"secret-in-conflict-dir")
    m.sync.excluded_items = {"/work/secret.txt"}
    m.sync.register_preserved_local_exclusions(["/work/secret.txt"], {"/work/secret.txt"})
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry("/Work", item_type=ItemType.Folder, last_sync=9999999999.0)
        )
    remote_w = b"remote-file-at-work"

    def _dl_w(_rev: str, dst: str, **_kw: Any) -> FileMetadata:
        Path(dst).write_bytes(remote_w)
        return FileMetadata(
            name="Work",
            path_lower="/work",
            path_display="/Work",
            id="id:wf",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r9",
            size=len(remote_w),
            content_hash=_r10_hash_bytes(remote_w),
            symlink_target=None,
            shared=False,
            modified_by="dbid:ASTRA_FIN",
            is_downloadable=True,
        )

    ev_wf = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        dbx_path="/Work",
        dbx_path_lower="/work",
        local_path=str(work3),
        status=SyncStatus.Queued,
        size=len(remote_w),
        sync_time=0.0,
        completed=0,
        rev="r9",
        content_hash=_r10_hash_bytes(remote_w),
    )
    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(
                account_id="dbid:ASTRA_FIN", display_name="User", email="u@e.com"
            ),
        ),
        patch.object(m.sync.client, "download", side_effect=_dl_w),
    ):
        assert m.sync._on_remote_file(ev_wf) is SyncStatus.Conflict

    assert work3.read_bytes() == remote_w
    cc_secs = list(dbx2.glob("Work (*conflicted copy*)/secret.txt"))
    assert cc_secs and cc_secs[0].read_bytes() == b"secret-in-conflict-dir"
    cc_sec_lower = m.sync.to_dbx_path_lower(str(cc_secs[0]))
    assert cc_sec_lower in m.sync.excluded_items
    assert m.sync.has_preserved_local_exclusion_covering(cc_sec_lower)
    ev_after_cc, _ = m.sync._get_local_changes_while_inactive()
    assert not any(Path(e.src_path) == cc_secs[0] for e in ev_after_cc)

    # 4. Staged /Mixed/Sub/secret.txt discovered on case-sensitive partial include.
    if m.sync.is_fs_case_sensitive:
        mixed = dbx2 / "Mixed"
        (mixed / "Sub").mkdir(parents=True)
        (mixed / "Sub" / "secret.txt").write_bytes(b"staged-cased-secret")
        with (
            patch(
                "maestral.sync.os.unlink",
                side_effect=PermissionError(errno.EACCES, "blocked"),
            ),
            pytest.raises(MaestralApiError),
        ):
            m.exclude_items("/Mixed")
        assert not mixed.exists()
        found = m.sync.get_local_excluded_direct_children("/mixed/sub")
        assert "/mixed/sub/secret.txt" in found
        # 5. Remote deletion during active unfinished cleanup MUST NOT drop exclusion or restore staged tree!
        ev_del_mixed = SyncEvent(
            direction=SyncDirection.Down,
            item_type=ItemType.Folder,
            change_type=ChangeType.Removed,
            dbx_path="/Mixed",
            dbx_path_lower="/mixed",
            local_path=str(mixed),
            status=SyncStatus.Queued,
            size=0,
            sync_time=0.0,
            completed=0,
        )
        m.sync.apply_remote_changes([ev_del_mixed])
        assert "/mixed" in m.sync.excluded_items
        assert not mixed.exists()
        m.sync.resume_pending_excluded_deletions()

    # 6. ENOSPC saving preserve_local during partial include aborts BEFORE committing excluded_items.
    inc_dir = dbx2 / "IncDir"
    inc_dir.mkdir()
    (inc_dir / "a.txt").write_bytes(b"a")
    (inc_dir / "priv.txt").write_bytes(b"priv")
    m.sync.excluded_items = {"/incdir"}
    list_inc = core.ListFolderResult(
        entries=[
            core.FileMetadata(
                name="a.txt",
                path_lower="/incdir/a.txt",
                path_display="/IncDir/a.txt",
                id="id:ia",
                client_modified=datetime.now(timezone.utc),
                server_modified=datetime.now(timezone.utc),
                rev="r1",
                size=1,
                content_hash=_r10_hash_bytes(b"a"),
                symlink_target=None,
                shared=False,
                modified_by=None,
                is_downloadable=True,
            )
        ],
        has_more=False,
        cursor="c1",
    )
    with (
        patch.object(m.client, "list_folder_iterator", return_value=iter([list_inc])),
        patch.object(m.sync._state, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        m.include_items("/IncDir/a.txt")
    assert m.sync.excluded_items == {"/incdir"}

    # 7. EXDEV atomic replace re-verifies target after copy2 so mid-copy local edits are preserved!
    ex_f = dbx2 / "ex_edit.txt"
    ex_f.write_bytes(b"orig-ex")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/ex_edit.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"orig-ex"),
            )
        )

    def _dl_ex(_rev: str, dst: str, **_kw: Any) -> FileMetadata:
        Path(dst).write_bytes(b"remote-ex-v2")
        return FileMetadata(
            name="ex_edit.txt",
            path_lower="/ex_edit.txt",
            path_display="/ex_edit.txt",
            id="id:exed",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r2",
            size=12,
            content_hash=_r10_hash_bytes(b"remote-ex-v2"),
            symlink_target=None,
            shared=False,
            modified_by="dbid:ASTRA_FIN",
            is_downloadable=True,
        )

    orig_move = sync_mod.move
    orig_copy2 = sync_mod.shutil.copy2

    def _exdev_on_overwrite(src: str, dst: str, **kw: Any) -> Any:
        if Path(dst) == ex_f and kw.get("overwrite"):
            raise OSError(errno.EXDEV, "cross-device")
        return orig_move(src, dst, **kw)

    def _edit_during_copy2(src: str, dst: str, *a: Any, **kw: Any) -> Any:
        res = orig_copy2(src, dst, *a, **kw)
        if ".maestral.tmp." in os.path.basename(str(dst)):
            ex_f.write_bytes(b"edited-during-exdev-copy")
        return res

    ev_ex = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        dbx_path="/ex_edit.txt",
        dbx_path_lower="/ex_edit.txt",
        local_path=str(ex_f),
        status=SyncStatus.Queued,
        size=12,
        sync_time=0.0,
        completed=0,
        rev="r2",
        content_hash=_r10_hash_bytes(b"remote-ex-v2"),
    )
    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(
                account_id="dbid:ASTRA_FIN", display_name="User", email="u@e.com"
            ),
        ),
        patch.object(m.sync.client, "download", side_effect=_dl_ex),
        patch("maestral.sync.move", side_effect=_exdev_on_overwrite),
        patch("maestral.sync.shutil.copy2", side_effect=_edit_during_copy2),
    ):
        assert m.sync._on_remote_file(ev_ex) is SyncStatus.Conflict

    assert ex_f.read_bytes() == b"remote-ex-v2"
    ex_ccs = list(dbx2.glob("ex_edit (*conflicted copy*).txt"))
    assert ex_ccs and ex_ccs[0].read_bytes() == b"edited-during-exdev-copy"

    # 8. Relocation journal persists old_stage in phase='copying' so crash after detach auto-restores!
    old_r = tmp_path / "dbx_rel_old"
    new_r = tmp_path / "dbx_rel_new"
    old_r.mkdir()
    (old_r / "keep.txt").write_bytes(b"rel-keep")
    m.sync.dropbox_path = str(old_r)
    m.sync.excluded_items = set()
    m.sync._pending_excluded_deletions.clear()
    m.sync._refresh_pending_excluded_cache()

    orig_stat = os.stat
    orig_rn = sync_mod.rename_noreplace

    def _fake_xdev_r(p: Any, *a: Any, **kw: Any) -> Any:
        r = orig_stat(p, *a, **kw)
        if Path(p) == new_r.parent:
            v = list(r)
            v[2] = r.st_dev + 8888
            return os.stat_result(v)
        return r

    detached_stage: list[str] = []

    def _crash_after_detach(src: str, dst: str) -> None:
        if Path(src) == old_r and ".maestral_old_" in os.path.basename(dst):
            orig_rn(src, dst)
            detached_stage.append(dst)
            # Simulate hard crash (bypassing rollback) right after detaching old_r -> old_stage!
            raise BaseException("simulated hard crash after detach")
        orig_rn(src, dst)

    with (
        patch("maestral.main.os.stat", side_effect=_fake_xdev_r),
        patch("maestral.main.rename_noreplace", side_effect=_crash_after_detach),
        pytest.raises(BaseException, match="simulated hard crash"),
    ):
        m.move_dropbox_directory(str(new_r))

    assert detached_stage and not old_r.exists() and not new_r.exists()
    # Cold restart automatically restores old_stage -> old_r using persisted old_stage in journal!
    m_rec = Maestral(m.config_name)
    try:
        assert old_r.is_dir()
        assert (old_r / "keep.txt").read_bytes() == b"rel-keep"
        assert not m_rec.sync.has_unresolved_relocation_journal()
    finally:
        m_rec.close()


def test_astra_reverify_5_items_deadlock_eacces_migration_nested_sub_and_dest_vanish(
    m: Any, tmp_path: Path
) -> None:
    """Covers the 5 remaining items from Astra's re-verification pass cleanly."""
    from maestral import sync as sync_mod

    # 1. EACCES blocking in-place exclusion cleanup before user->team migration:
    # remapped exclusion keeps preserve_local protection so secret.txt is never renamed/uploaded!
    dbx1 = tmp_path / "dbx_eacces_tm"
    dbx1.mkdir()
    m.cred_storage.save_creds("dbid:ASTRA_R2", "tok")
    m.sync.dropbox_path = str(dbx1)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"
    m._state.set("account", "path_root_type", "user")
    m._state.set("account", "home_path", "")

    sec_f = dbx1 / "secret.txt"
    sec_f.write_bytes(b"locked-excluded-secret")
    with (
        patch("maestral.sync.os.rename", side_effect=PermissionError(errno.EACCES, "denied")),
        patch("maestral.sync.os.unlink", side_effect=PermissionError(errno.EACCES, "denied")),
        pytest.raises(MaestralApiError),
    ):
        m.exclude_items("/secret.txt")
    assert sec_f.exists()

    orig_unlink = os.unlink

    def _block_secret_unlink(p: Any, *a: Any, **kw: Any) -> None:
        if os.path.basename(os.fsdecode(p)) == "secret.txt":
            raise PermissionError(errno.EACCES, "still denied", os.fsdecode(p))
        orig_unlink(p, *a, **kw)

    team_root = core.TeamRootInfo(
        root_namespace_id="ns-root", home_namespace_id="ns-home", home_path="/Home"
    )
    with (
        patch("maestral.sync.os.unlink", side_effect=_block_secret_unlink),
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(
                account_id="dbid:ASTRA_R2", root_info=team_root, team=Mock(name="T")
            ),
        ),
        patch.object(m.sync.client, "update_path_root"),
    ):
        m.manager._update_path_root()

    moved_sec = dbx1 / "Home" / "secret.txt"
    assert moved_sec.read_bytes() == b"locked-excluded-secret"
    assert "/home/secret.txt" in m.sync.excluded_items
    assert m.sync.has_preserved_local_exclusion_covering("/home/secret.txt")
    # Next upload scan + selective-sync conflict check must NOT rename or upload secret.txt!
    ev_after, _ = m.sync._get_local_changes_while_inactive()
    assert not any(Path(e.src_path) == moved_sec for e in ev_after)
    ev_sec = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        dbx_path="/Home/secret.txt",
        dbx_path_lower="/home/secret.txt",
        local_path=str(moved_sec),
        status=SyncStatus.Queued,
        size=22,
        sync_time=0.0,
        completed=0,
    )
    assert m.sync._handle_selective_sync_conflict(ev_sec) is True
    assert moved_sec.exists()
    assert list((dbx1 / "Home").glob("*selective sync conflict*")) == []

    # 2. download_sync_cycle() (holding sync_lock + do_parallel worker pool!) replacing
    # a local dir containing preserve_local secret.txt MUST NOT DEADLOCK, and conflict-copy
    # exclusion survives reload + ENOSPC abort before move!
    dbx2 = tmp_path / "dbx_dl_cycle_cc"
    dbx2.mkdir()
    m.sync.dropbox_path = str(dbx2)
    m.sync.excluded_items = set()
    m.sync._pending_excluded_deletions.clear()
    m.sync._refresh_pending_excluded_cache()
    wdir = dbx2 / "Work"
    wdir.mkdir()
    wsec = wdir / "secret.txt"
    wsec.write_bytes(b"priv-under-dl-cycle")
    m.sync.excluded_items = {"/work/secret.txt"}
    m.sync.register_preserved_local_exclusions(["/work/secret.txt"], {"/work/secret.txt"})
    with m.sync._database_access():
        m.sync._index_table.clear()
        m.sync._index_table.update(
            _make_index_entry("/Work", item_type=ItemType.Folder, last_sync=9999999999.0)
        )

    rem_bytes = b"remote-file-via-cycle"
    rem_md = FileMetadata(
        name="Work",
        path_lower="/work",
        path_display="/Work",
        id="id:wf_cycle",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="r10",
        size=len(rem_bytes),
        content_hash=_r10_hash_bytes(rem_bytes),
        symlink_target=None,
        shared=False,
        modified_by="dbid:ASTRA_R2",
        is_downloadable=True,
    )

    def _dl_cycle(_rev: str, dst: str, **_kw: Any) -> FileMetadata:
        Path(dst).write_bytes(rem_bytes)
        return rem_md

    # First verify ENOSPC while saving conflict-copy exclusion aborts BEFORE moving /Work!
    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(account_id="dbid:ASTRA_R2", display_name="User", email="u@e.com"),
        ),
        patch.object(m.sync._conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises((OSError, MaestralApiError)),
    ):
        m.sync._move_to_conflict_copy(str(wdir), str(wdir), "dbid:ASTRA_R2", dbx_path="/Work")
    assert wdir.is_dir() and wsec.read_bytes() == b"priv-under-dl-cycle"

    # Now execute full download_sync_cycle() holding sync_lock + do_parallel worker thread!
    lfr = core.ListFolderResult(entries=[rem_md], has_more=False, cursor="cursor-2")
    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(account_id="dbid:ASTRA_R2", display_name="User", email="u@e.com"),
        ),
        patch.object(m.sync.client, "list_folder_iterator", return_value=iter([lfr])),
        patch.object(
            m.sync.client, "list_remote_changes_iterator", return_value=iter([lfr])
        ),
        patch.object(m.sync.client, "download", side_effect=_dl_cycle),
    ):
        m.sync.download_sync_cycle()

    assert wdir.read_bytes() == rem_bytes
    cc_secs = list(dbx2.glob("Work (*conflicted copy*)/secret.txt"))
    assert cc_secs and cc_secs[0].read_bytes() == b"priv-under-dl-cycle"
    # Reload cold instance: conflict-copy secret stays excluded & protected!
    m_cold = Maestral(m.config_name)
    try:
        cc_lower = m_cold.sync.to_dbx_path_lower(str(cc_secs[0]))
        assert cc_lower in m_cold.sync.excluded_items
        assert m_cold.sync.has_preserved_local_exclusion_covering(cc_lower)
        ev_cold, _ = m_cold.sync._get_local_changes_while_inactive()
        assert not any(Path(e.src_path) == cc_secs[0] for e in ev_cold)
    finally:
        m_cold.close()

    # 3. Nested /Work2/Sub/secret.txt: deleting /Work2 remotely deletes unchanged /Work2/Sub/a.txt
    # (never re-uploading it!) while preserving /Work2/Sub/secret.txt!
    w2 = dbx2 / "Work2"
    sub2 = w2 / "Sub"
    sub2.mkdir(parents=True)
    sub_a = sub2 / "a.txt"
    sub_sec = sub2 / "secret.txt"
    sub_a.write_bytes(b"nested-unchanged-a")
    sub_sec.write_bytes(b"nested-protected-secret")
    m.sync.excluded_items = {"/work2/sub/secret.txt"}
    m.sync.register_preserved_local_exclusions(
        ["/work2/sub/secret.txt"], {"/work2/sub/secret.txt"}
    )
    with m.sync._database_access():
        m.sync._index_table.clear()
        m.sync._index_table.update(
            _make_index_entry("/Work2", item_type=ItemType.Folder, last_sync=9999999999.0)
        )
        m.sync._index_table.update(
            _make_index_entry("/Work2/Sub", item_type=ItemType.Folder, last_sync=9999999999.0)
        )
        m.sync._index_table.update(
            _make_index_entry(
                "/Work2/Sub/a.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"nested-unchanged-a"),
            )
        )
        m.sync._index_table.update(
            _make_index_entry(
                "/Work2/Sub/secret.txt",
                rev="r2",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"nested-protected-secret"),
            )
        )
    ev_del_w2 = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.Folder,
        change_type=ChangeType.Removed,
        dbx_path="/Work2",
        dbx_path_lower="/work2",
        local_path=str(w2),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    m.sync.apply_remote_changes([ev_del_w2])
    assert not sub_a.exists()
    assert sub_sec.exists() and sub_sec.read_bytes() == b"nested-protected-secret"
    ev_after_nested, _ = m.sync._get_local_changes_while_inactive()
    assert not any(Path(e.src_path) == sub_a for e in ev_after_nested)
    assert not any(Path(e.src_path) == sub_sec for e in ev_after_nested)

    # 4. Destructive verification never writes to SQLite hash_cache (no SQLite lock window).
    f_nosql = dbx2 / "nosql.txt"
    f_nosql.write_bytes(b"v1-orig")
    idx_nosql = _make_index_entry(
        "/nosql.txt",
        rev="r1",
        last_sync=9999999999.0,
        content_hash_val=_r10_hash_bytes(b"v1-orig"),
    )
    with patch.object(
        m.sync, "_save_local_hash", side_effect=AssertionError("Must not write SQLite during verify")
    ):
        assert m.sync._verify_and_unlink_indexed_file(str(f_nosql), idx_nosql) is True
    assert not f_nosql.exists()

    # 5. _remove_verified_relocation_source preserves source if destination vanishes during source hash!
    src_stage = tmp_path / "rel_stage_vanish"
    dst_root = tmp_path / "rel_new_vanish"
    src_stage.mkdir()
    dst_root.mkdir()
    (src_stage / "doc.txt").write_bytes(b"important-rel-doc")
    (dst_root / "doc.txt").write_bytes(b"important-rel-doc")
    orig_chws = sync_mod.content_hash_with_stat

    def _vanish_dst_on_src_hash(p: str, *a: Any, **kw: Any) -> Any:
        res = orig_chws(p, *a, **kw)
        if Path(p) == (src_stage / "doc.txt") and (dst_root / "doc.txt").exists():
            (dst_root / "doc.txt").unlink()
        return res

    with patch("maestral.sync.content_hash_with_stat", side_effect=_vanish_dst_on_src_hash):
        cleared = m.sync._remove_verified_relocation_source(str(src_stage), str(dst_root))
    assert cleared is False
    assert (src_stage / "doc.txt").exists()
    assert (src_stage / "doc.txt").read_bytes() == b"important-rel-doc"


def test_astra_final_3_blockers_exdev_writer_race_0555_conflict_copy_and_reloc_journal(
    m: Any, tmp_path: Path
) -> None:
    """Covers #2 (EXDEV post-hash race), #3 (0555 conflict copy), and #7 (relocation journal retention)."""
    from maestral import sync as sync_mod

    dbx = tmp_path / "dbx_fin3"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:FIN3", "tok")
    m.sync.dropbox_path = str(dbx)
    m.sync.local_cursor = 100.0
    m.sync.remote_cursor = "cursor-1"
    fake_acct = Mock(account_id="dbid:FIN3", display_name="User", email="u@e.com")

    # 1. (#2) Atomic local save arriving DURING _has_active_writer() on EXDEV replace is preserved!
    ex_f = dbx / "race_ex.txt"
    ex_f.write_bytes(b"v1-base")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/race_ex.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"v1-base"),
            )
        )

    rem_ex_md = FileMetadata(
        name="race_ex.txt",
        path_lower="/race_ex.txt",
        path_display="/race_ex.txt",
        id="id:rex",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="r2",
        size=10,
        content_hash=_r10_hash_bytes(b"v2-remote!"),
        symlink_target=None,
        shared=False,
        modified_by="dbid:FIN3",
        is_downloadable=True,
    )

    def _dl_rex(_rev: str, dst: str, **_kw: Any) -> FileMetadata:
        Path(dst).write_bytes(b"v2-remote!")
        return rem_ex_md

    orig_move = sync_mod.move
    orig_has_writer = m.sync._has_active_writer
    in_exdev_copy = {"flag": False}
    raced_writer = {"done": False}

    def _exdev_mv(src: str, dst: str, **kw: Any) -> Any:
        if Path(dst) == ex_f and kw.get("overwrite"):
            in_exdev_copy["flag"] = True
            raise OSError(errno.EXDEV, "cross-device")
        return orig_move(src, dst, **kw)

    def _swap_during_writer_probe(p: str) -> bool:
        res = orig_has_writer(p)
        if in_exdev_copy["flag"] and not raced_writer["done"] and Path(p) == ex_f:
            raced_writer["done"] = True
            tmp_rep = dbx / ".atomic_save_tmp"
            tmp_rep.write_bytes(b"atomic-save-during-writer-probe")
            os.replace(tmp_rep, ex_f)
        return res

    lfr_ex = core.ListFolderResult(entries=[rem_ex_md], has_more=False, cursor="c2")
    with (
        patch.object(m.sync.client, "get_account_info", return_value=fake_acct),
        patch.object(
            m.sync.client, "list_remote_changes_iterator", return_value=iter([lfr_ex])
        ),
        patch.object(m.sync.client, "download", side_effect=_dl_rex),
        patch("maestral.sync.move", side_effect=_exdev_mv),
        patch.object(m.sync, "_has_active_writer", side_effect=_swap_during_writer_probe),
    ):
        m.sync.download_sync_cycle()

    assert ex_f.read_bytes() == b"v2-remote!"
    ccs_ex = list(dbx.glob("race_ex (*conflicted copy*).txt"))
    assert ccs_ex and ccs_ex[0].read_bytes() == b"atomic-save-during-writer-probe"

    # 2. (#3) In-place blocked exclusion (0555 parent) moved to conflict copy stays protected after reload!
    wdir = dbx / "Work0555"
    wdir.mkdir()
    wsec = wdir / "secret.txt"
    wsec.write_bytes(b"priv-0555-secret")
    os.chmod(wdir, 0o555)
    try:
        with pytest.raises(MaestralApiError):
            m.exclude_items("/Work0555/secret.txt")
        assert "/work0555/secret.txt" in m.sync.excluded_items
        assert wsec.exists()
        with m.sync._database_access():
            m.sync._index_table.update(
                _make_index_entry("/Work0555", item_type=ItemType.Folder, last_sync=9999999999.0)
            )
        rem_w_md = FileMetadata(
            name="Work0555",
            path_lower="/work0555",
            path_display="/Work0555",
            id="id:w555",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r3",
            size=9,
            content_hash=_r10_hash_bytes(b"rem-w555!"),
            symlink_target=None,
            shared=False,
            modified_by="dbid:FIN3",
            is_downloadable=True,
        )

        def _dl_w555(_rev: str, dst: str, **_kw: Any) -> FileMetadata:
            Path(dst).write_bytes(b"rem-w555!")
            return rem_w_md

        lfr_w = core.ListFolderResult(entries=[rem_w_md], has_more=False, cursor="c3")
        with (
            patch.object(m.sync.client, "get_account_info", return_value=fake_acct),
            patch.object(
                m.sync.client, "list_remote_changes_iterator", return_value=iter([lfr_w])
            ),
            patch.object(m.sync.client, "download", side_effect=_dl_w555),
        ):
            m.sync.download_sync_cycle()
    finally:
        for p in dbx.glob("Work0555*"):
            if p.is_dir():
                os.chmod(p, 0o755)

    cc_w555 = list(dbx.glob("Work0555 (*conflicted copy*)/secret.txt"))
    assert cc_w555 and cc_w555[0].read_bytes() == b"priv-0555-secret"
    m_reload = Maestral(m.config_name)
    try:
        cc_lower = m_reload.sync.to_dbx_path_lower(str(cc_w555[0]))
        assert cc_lower in m_reload.sync.excluded_items
        assert m_reload.sync.has_preserved_local_exclusion_covering(cc_lower)
        ev_rel, _ = m_reload.sync._get_local_changes_while_inactive()
        assert not any(Path(e.src_path) == cc_w555[0] for e in ev_rel)
    finally:
        m_reload.close()

    # 3. (#7) Destination file vanishing during source hashing retains relocation journal & blocks client.remove()!
    old_r = tmp_path / "dbx_fin7_old"
    new_r = tmp_path / "dbx_fin7_new"
    old_r.mkdir()
    doc_r = old_r / "doc.txt"
    doc_r.write_bytes(b"indexed-rel-doc")
    m.sync.dropbox_path = str(old_r)
    m.sync.excluded_items = set()
    m.sync._pending_excluded_deletions.clear()
    m.sync._refresh_pending_excluded_cache()
    with m.sync._database_access():
        m.sync._index_table.clear()
        m.sync._index_table.update(
            _make_index_entry(
                "/doc.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"indexed-rel-doc"),
            )
        )

    orig_stat = os.stat
    orig_chws = sync_mod.content_hash_with_stat

    def _fake_xdev_7(p: Any, *a: Any, **kw: Any) -> Any:
        r = orig_stat(p, *a, **kw)
        if Path(p) == new_r.parent:
            v = list(r)
            v[2] = r.st_dev + 9191
            return os.stat_result(v)
        return r

    def _vanish_new_during_src_prune(p: str, *a: Any, **kw: Any) -> Any:
        res = orig_chws(p, *a, **kw)
        if ".maestral_old_" in p and os.path.basename(p) == "doc.txt" and (new_r / "doc.txt").exists():
            (new_r / "doc.txt").unlink()
        return res

    with (
        patch("maestral.main.os.stat", side_effect=_fake_xdev_7),
        patch("maestral.sync.content_hash_with_stat", side_effect=_vanish_new_during_src_prune),
        pytest.raises(MaestralApiError, match="lost files|changed"),
    ):
        m.move_dropbox_directory(str(new_r))

    assert m.sync.has_unresolved_relocation_journal()
    # Cold restart MUST keep journal unresolved and block upload/client.remove('/doc.txt')!
    m_cold7 = Maestral(m.config_name)
    try:
        assert m_cold7.sync.has_unresolved_relocation_journal()
        with patch.object(m_cold7.sync.client, "remove") as mock_rm:
            with pytest.raises(NoDropboxDirError):
                m_cold7.sync.upload_local_changes_while_inactive()
            mock_rm.assert_not_called()
    finally:
        m_cold7.sync.clear_relocation_journal()
        m_cold7.close()

    # 4. Autorename (_handle_upload_conflict) & selective-sync conflict preserve excluded descendants!
    dbx4 = tmp_path / "dbx_autorename_excl"
    dbx4.mkdir()
    m.sync.dropbox_path = str(dbx4)
    m.sync.excluded_items = set()
    m.sync._pending_excluded_deletions.clear()
    m.sync._refresh_pending_excluded_cache()
    ar_dir = dbx4 / "Folder"
    ar_dir.mkdir()
    (ar_dir / "secret.txt").write_bytes(b"priv-autorename")
    m.sync.excluded_items = {"/folder/secret.txt"}
    m.sync.register_preserved_local_exclusions(["/folder/secret.txt"], {"/folder/secret.txt"})

    ev_ar = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.Folder,
        change_type=ChangeType.Added,
        dbx_path="/Folder",
        dbx_path_lower="/folder",
        local_path=str(ar_dir),
        status=SyncStatus.Queued,
        size=0,
        sync_time=0.0,
        completed=0,
    )
    md_ar = core.FolderMetadata(
        name="Folder (1)",
        path_lower="/folder (1)",
        path_display="/Folder (1)",
        id="id:ar1",
        shared=False,
    )
    assert m.sync._handle_upload_conflict(md_ar, ev_ar) is True
    assert (dbx4 / "Folder (1)" / "secret.txt").read_bytes() == b"priv-autorename"
    assert "/folder (1)/secret.txt" in m.sync.excluded_items
    assert m.sync.has_preserved_local_exclusion_covering("/folder (1)/secret.txt")
    ev_after_ar, _ = m.sync._get_local_changes_while_inactive()
    assert not any(Path(e.src_path) == (dbx4 / "Folder (1)" / "secret.txt") for e in ev_after_ar)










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
