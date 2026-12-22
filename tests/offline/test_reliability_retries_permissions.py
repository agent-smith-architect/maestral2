from __future__ import annotations

import os
from pathlib import Path
from unittest import mock

import pytest

from maestral.exceptions import (
    CancelledError,
    DropboxConnectionError,
    DropboxServerError,
    InsufficientPermissionsError,
)
from maestral.main import Maestral
from maestral.manager import _SYNC_ERROR_RETRY_INITIAL, _SYNC_ERROR_RETRY_MAX
from maestral.models import IndexEntry, ItemType, SyncDirection


def _seed_indexed_file(m: Maestral, dbx_path: str, rev: str = "0123456789abcdef") -> None:
    with m.sync._database_access():
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased=dbx_path,
                dbx_path_lower=dbx_path.lower(),
                dbx_id=f"id:{dbx_path.lower()}",
                item_type=ItemType.File,
                rev=rev,
                content_hash="a" * 64,
                last_sync=1.0,
            )
        )


def _seed_indexed_folder(m: Maestral, dbx_path: str) -> None:
    with m.sync._database_access():
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased=dbx_path,
                dbx_path_lower=dbx_path.lower(),
                dbx_id=f"id:{dbx_path.lower()}",
                item_type=ItemType.Folder,
                rev="folder",
                content_hash="folder",
                last_sync=1.0,
            )
        )


def test_upload_worker_periodically_retries_stored_upload_errors_while_busy(
    m: Maestral, tmp_path: Path
) -> None:
    """P1-1: failed uploads retry with exponential backoff even on a busy, healthy daemon."""
    m.sync.dropbox_path = str(tmp_path)
    failed_file = tmp_path / "retry_me.txt"
    failed_file.write_text("payload", encoding="utf-8")

    m.sync._handle_sync_error(
        DropboxServerError(
            "Server error",
            "503",
            dbx_path="/retry_me.txt",
            local_path=str(failed_file),
        ),
        direction=SyncDirection.Up,
    )
    assert len(m.sync.upload_errors) == 1

    mgr = m.manager
    mgr.running.set()
    mgr.startup_completed.set()

    # Simulate a busy daemon (wait_for_local_changes always returns True) across advancing time.
    cycle_times = [100.0, 159.0, 160.0, 279.0, 280.0]
    current_t = [cycle_times[0]]
    retried_at: list[float] = []
    cycles = 0

    def fake_monotonic() -> float:
        return current_t[0]

    def fake_wait() -> bool:
        nonlocal cycles
        cycles += 1
        if cycles >= len(cycle_times):
            mgr.running.clear()
        else:
            current_t[0] = cycle_times[cycles]
        return True

    def fake_queue_retries(*, include_quota_errors: bool = True) -> int:
        retried_at.append(current_t[0])
        return 1

    with (
        mock.patch("maestral.manager.time.monotonic", side_effect=fake_monotonic),
        mock.patch.object(m.sync, "wait_for_local_changes", side_effect=fake_wait),
        mock.patch.object(m.sync, "ensure_dropbox_folder_present"),
        mock.patch.object(m.sync, "upload_sync_cycle"),
        mock.patch.object(
            m.sync, "queue_upload_error_retries", side_effect=fake_queue_retries
        ),
    ):
        mgr.upload_worker(mgr.running, mgr.startup_completed, mgr.autostart)

    # Scheduled at t=100 (+60s -> 160), retried at 160 (backoff -> 120s -> 280), retried at 280.
    assert retried_at == [160.0, 280.0]


def test_upload_error_retry_backoff_caps_and_resets_when_errors_clear(
    m: Maestral, tmp_path: Path
) -> None:
    m.sync.dropbox_path = str(tmp_path)
    failed_file = tmp_path / "f.txt"
    failed_file.write_text("x", encoding="utf-8")
    m.sync._handle_sync_error(
        DropboxServerError("500", "err", dbx_path="/f.txt", local_path=str(failed_file)),
        direction=SyncDirection.Up,
    )

    mgr = m.manager
    next_at: float | None = None
    backoff = _SYNC_ERROR_RETRY_INITIAL
    now = 1000.0

    with (
        mock.patch("maestral.manager.time.monotonic", side_effect=lambda: now),
        mock.patch.object(m.sync, "queue_upload_error_retries") as retry_spy,
    ):
        next_at, backoff = mgr._maybe_retry_upload_errors(next_at, backoff)
        assert next_at == 1000.0 + _SYNC_ERROR_RETRY_INITIAL
        assert retry_spy.call_count == 0

        # Repeatedly hit deadline until backoff reaches cap.
        for expected_next_backoff in (120.0, 240.0, 480.0, 960.0, 1920.0, 3600.0, 3600.0):
            assert next_at is not None
            now = next_at
            next_at, backoff = mgr._maybe_retry_upload_errors(next_at, backoff)
            assert backoff == expected_next_backoff
        assert backoff == _SYNC_ERROR_RETRY_MAX

        # Once upload errors clear, schedule & backoff reset.
        m.sync.clear_sync_errors_for_path("/f.txt", direction=SyncDirection.Up)
        next_at, backoff = mgr._maybe_retry_upload_errors(next_at, backoff)
        assert next_at is None
        assert backoff == _SYNC_ERROR_RETRY_INITIAL


def test_queue_upload_error_retries_rescans_existing_and_prunes_stale(
    m: Maestral, tmp_path: Path
) -> None:
    m.sync.dropbox_path = str(tmp_path)
    existing = tmp_path / "still_here.txt"
    existing.write_text("hi", encoding="utf-8")
    vanished = tmp_path / "gone.txt"

    m.sync._handle_sync_error(
        DropboxServerError("503", "tmp", dbx_path="/still_here.txt", local_path=str(existing)),
        direction=SyncDirection.Up,
    )
    m.sync._handle_sync_error(
        DropboxServerError("503", "tmp", dbx_path="/gone.txt", local_path=str(vanished)),
        direction=SyncDirection.Up,
    )

    with mock.patch.object(m.sync, "rescan") as rescan_spy:
        count = m.sync.queue_upload_error_retries()

    assert count == 1
    rescan_spy.assert_called_once_with(str(existing))
    assert [e.dbx_path_lower for e in m.sync.upload_errors] == ["/still_here.txt"]


def test_download_worker_periodically_retries_stored_download_errors(
    m: Maestral, tmp_path: Path
) -> None:
    """P1-1: failed downloads are re-enqueued onto download_queue with backoff."""
    m.sync.dropbox_path = str(tmp_path)
    m.sync._handle_sync_error(
        DropboxServerError(
            "503", "tmp", dbx_path="/dl.txt", local_path=str(tmp_path / "dl.txt")
        ),
        direction=SyncDirection.Down,
    )

    mgr = m.manager
    mgr.running.set()
    now = 500.0
    next_at: float | None = None
    backoff = _SYNC_ERROR_RETRY_INITIAL

    with mock.patch("maestral.manager.time.monotonic", side_effect=lambda: now):
        next_at, backoff = mgr._maybe_retry_download_errors(
            mgr._generation, mgr.running, next_at, backoff
        )
        assert "/dl.txt" not in mgr.download_queue
        assert next_at == 560.0

        now = 560.0
        next_at, backoff = mgr._maybe_retry_download_errors(
            mgr._generation, mgr.running, next_at, backoff
        )
        assert "/dl.txt" in mgr.download_queue
        assert backoff == 120.0


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod 000 permissions")
def test_unreadable_subdir_during_scan_records_error_and_preserves_remote_subtree(
    m: Maestral, tmp_path: Path
) -> None:
    """P1-2: EACCES on a subdirectory does not stop sync or delete indexed children."""
    m.sync.dropbox_path = str(tmp_path)
    locked_dir = tmp_path / "locked"
    locked_dir.mkdir()
    secret_file = locked_dir / "keep.txt"
    secret_file.write_text("important", encoding="utf-8")

    sibling = tmp_path / "readable.txt"
    sibling.write_text("new", encoding="utf-8")

    _seed_indexed_folder(m, "/locked")
    _seed_indexed_file(m, "/locked/keep.txt")

    os.chmod(locked_dir, 0o000)
    try:
        unreadable: set[str] = set()
        events, _ = m.sync._get_local_changes_while_inactive(
            unreadable_dirs_lower=unreadable
        )
        assert "/locked" in unreadable
        # Readable sibling still detected; locked subtree MUST NOT emit deletions!
        src_paths = {ev.src_path for ev in events}
        assert str(sibling) in src_paths
        assert str(secret_file) not in src_paths
        assert str(locked_dir) not in src_paths

        assert any(
            e.dbx_path_lower == "/locked" and e.type == "InsufficientPermissionsError"
            for e in m.sync.upload_errors
        )

        # rescan() on locked_dir must also survive EACCES without emitting child deletions.
        m.sync.fs_events.enable()
        m.sync.rescan(str(locked_dir))
        queued = []
        while not m.sync.fs_events.local_file_event_queue.empty():
            queued.append(m.sync.fs_events.local_file_event_queue.get_nowait())
        assert queued == []
    finally:
        os.chmod(locked_dir, 0o700)

    # Once readable again, rescan() queues the child and clears the directory permission error.
    m.sync.rescan(str(locked_dir))
    queued_after = []
    while not m.sync.fs_events.local_file_event_queue.empty():
        queued_after.append(m.sync.fs_events.local_file_event_queue.get_nowait())
    assert any(ev.src_path == str(secret_file) for ev in queued_after)
    assert not any(
        e.dbx_path_lower == "/locked" and e.type == "InsufficientPermissionsError"
        for e in m.sync.upload_errors
    )


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod 000 permissions")
def test_unreadable_root_dropbox_folder_still_raises_permission_error(
    m: Maestral, tmp_path: Path
) -> None:
    """P1-2 boundary: root dropbox_path EACCES must still fail as fatal preflight."""
    root = tmp_path / "dropbox"
    root.mkdir()
    m.sync.dropbox_path = str(root)
    os.chmod(root, 0o000)
    try:
        with pytest.raises(InsufficientPermissionsError):
            m.sync.upload_local_changes_while_inactive()
    finally:
        os.chmod(root, 0o700)


@pytest.mark.parametrize("exc_cls", [DropboxConnectionError, CancelledError])
def test_interrupted_included_folder_download_is_requeued(
    m: Maestral, tmp_path: Path, exc_cls: type[Exception]
) -> None:
    """P2-2: disconnect/cancel mid get_remote_item puts path back on download_queue."""
    m.sync.dropbox_path = str(tmp_path)
    mgr = m.manager
    mgr.download_queue.put("/included_folder")
    mgr.running.set()
    mgr.startup_completed.set()

    def interrupt(_path: str) -> bool:
        mgr.running.clear()
        raise exc_cls("interrupted")

    with mock.patch.object(m.sync, "get_remote_item", side_effect=interrupt):
        mgr.download_worker_added_item(
            mgr.running, mgr.startup_completed, mgr.autostart
        )

    assert "/included_folder" in mgr.download_queue
    assert mgr.download_queue.has_pending()

    # Also verify startup_worker requeues on interruption.
    mgr.running.set()
    mgr.startup_completed.clear()
    mgr.startup_preflight_completed.clear()
    with (
        mock.patch.object(m.sync, "ensure_dropbox_folder_present"),
        mock.patch.object(m.sync, "load_mignore_file"),
        mock.patch.object(m.client, "get_space_usage"),
        mock.patch.object(mgr, "check_and_update_path_root", return_value=False),
        mock.patch.object(m.sync, "get_remote_item", side_effect=interrupt),
    ):
        mgr.startup_worker(mgr.running, mgr.startup_completed, mgr.autostart)

    assert "/included_folder" in mgr.download_queue
    assert mgr.download_queue.has_pending()


def test_new_transient_error_resets_backoff_behind_permanent_error(
    m: Maestral, tmp_path: Path
) -> None:
    """A permanent error backed off to 60 min must not delay a brand-new transient error."""
    m.sync.dropbox_path = str(tmp_path)
    f1 = tmp_path / "perm.txt"
    f2 = tmp_path / "fresh.txt"
    f1.write_text("a", encoding="utf-8")
    f2.write_text("b", encoding="utf-8")

    m.sync._handle_sync_error(
        DropboxServerError("500", "perm", dbx_path="/perm.txt", local_path=str(f1)),
        direction=SyncDirection.Up,
    )

    mgr = m.manager
    now = 1000.0
    next_at: float | None = None
    backoff = _SYNC_ERROR_RETRY_INITIAL

    with (
        mock.patch("maestral.manager.time.monotonic", side_effect=lambda: now),
        mock.patch.object(m.sync, "queue_upload_error_retries"),
    ):
        next_at, backoff = mgr._maybe_retry_upload_errors(next_at, backoff)
        for _ in range(7):
            assert next_at is not None
            now = next_at
            next_at, backoff = mgr._maybe_retry_upload_errors(next_at, backoff)
        assert backoff == _SYNC_ERROR_RETRY_MAX

        # Brand-new transient error arrives -> resets retry timer to 60s!
        m.sync._handle_sync_error(
            DropboxServerError("503", "fresh", dbx_path="/fresh.txt", local_path=str(f2)),
            direction=SyncDirection.Up,
        )
        next_at, backoff = mgr._maybe_retry_upload_errors(next_at, backoff)
        assert backoff == _SYNC_ERROR_RETRY_INITIAL
        assert next_at == now + _SYNC_ERROR_RETRY_INITIAL


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod permissions")
def test_permission_error_below_private_dir_and_r_only_dir_and_live_upload(
    m: Maestral, tmp_path: Path
) -> None:
    """Blocker 2: PermissionError never stops sync across private subdirs, 0o444 r--
    dirs, stored error retry/pruning, or live _create_remote_entry uploads."""
    from maestral.models import ChangeType, SyncEvent, SyncStatus

    m.sync.dropbox_path = str(tmp_path)

    # 1. Stored error sitting below a now-private (0o000) directory.
    priv = tmp_path / "priv"
    priv.mkdir()
    child = priv / "nested.txt"
    child.write_text("secret", encoding="utf-8")
    _seed_indexed_folder(m, "/priv")
    _seed_indexed_file(m, "/priv/nested.txt")
    m.sync._handle_sync_error(
        DropboxServerError("503", "err", dbx_path="/priv/nested.txt", local_path=str(child)),
        direction=SyncDirection.Up,
    )

    # 2. Listable-but-unsearchable (0o444, r--) directory with two indexed siblings.
    r_only = tmp_path / "ronly"
    r_only.mkdir()
    (r_only / "a.txt").write_text("aaa", encoding="utf-8")
    (r_only / "b.txt").write_text("bbb", encoding="utf-8")
    _seed_indexed_folder(m, "/ronly")
    _seed_indexed_file(m, "/ronly/a.txt")
    _seed_indexed_file(m, "/ronly/b.txt")

    os.chmod(priv, 0o000)
    os.chmod(r_only, 0o444)
    try:
        # Retry timer must not crash on /priv/nested.txt and must preserve the error.
        assert m.sync.queue_upload_error_retries() == 0
        assert any(e.dbx_path_lower == "/priv/nested.txt" for e in m.sync.upload_errors)

        # Startup/inactive scan must survive both 0o000 and 0o444 dirs, mark /ronly as
        # unreadable as a whole, and emit ZERO remote deletion events for their children.
        unreadable: set[str] = set()
        events, _ = m.sync._get_local_changes_while_inactive(
            unreadable_dirs_lower=unreadable
        )
        assert "/priv" in unreadable
        assert "/ronly" in unreadable
        deleted = [e.src_path for e in events if e.event_type == "deleted"]
        assert not any("/priv" in str(p) or "/ronly" in str(p) for p in deleted)

        # Full upload_local_changes_while_inactive pruning must not crash on /priv/nested.txt.
        with mock.patch.object(m.sync, "apply_local_changes"):
            m.sync.upload_local_changes_while_inactive()
        assert any(e.dbx_path_lower == "/priv/nested.txt" for e in m.sync.upload_errors)

        # Direct rescan of an inaccessible path records permission error without crashing.
        m.sync.rescan(str(child))
        m.sync.rescan(str(r_only))

        # Live _create_remote_entry hitting PermissionError (both on an unindexed
        # path during exists()/normalization check and on an indexed path during
        # upload) records SyncError cleanly instead of killing the upload worker.
        unindexed_child = priv / "new_unindexed.txt"
        live_ev_unindexed = SyncEvent(
            direction=SyncDirection.Up,
            item_type=ItemType.File,
            change_type=ChangeType.Added,
            status=SyncStatus.Queued,
            dbx_path="/priv/new_unindexed.txt",
            dbx_path_lower="/priv/new_unindexed.txt",
            local_path=str(unindexed_child),
            size=6,
            completed=0,
            sync_time=0.0,
        )
        res_unindexed = m.sync._create_remote_entry(live_ev_unindexed)
        assert res_unindexed.status is SyncStatus.Failed
        assert any(
            e.dbx_path_lower == "/priv/new_unindexed.txt"
            and e.type == "InsufficientPermissionsError"
            for e in m.sync.upload_errors
        )

        live_ev = SyncEvent(
            direction=SyncDirection.Up,
            item_type=ItemType.File,
            change_type=ChangeType.Added,
            status=SyncStatus.Queued,
            dbx_path="/priv/nested.txt",
            dbx_path_lower="/priv/nested.txt",
            local_path=str(child),
            size=6,
            completed=0,
            sync_time=0.0,
        )
        with (
            mock.patch.object(m.client, "get_metadata", return_value=None),
            mock.patch.object(
                m.client,
                "upload",
                side_effect=PermissionError(13, "Permission denied", str(child)),
            ),
        ):
            res = m.sync._create_remote_entry(live_ev)
        assert res.status is SyncStatus.Failed
        assert any(
            e.dbx_path_lower == "/priv/nested.txt"
            and e.type == "InsufficientPermissionsError"
            for e in m.sync.upload_errors
        )
    finally:
        os.chmod(priv, 0o700)
        os.chmod(r_only, 0o700)
