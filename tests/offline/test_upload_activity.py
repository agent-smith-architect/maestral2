from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from maestral.exceptions import CancelledError, DropboxConnectionError, PathError
from maestral.main import Maestral
from maestral.models import (
    ChangeType,
    IndexEntry,
    ItemType,
    SyncDirection,
    SyncEvent,
    SyncStatus,
)


def _upload_event(
    root: Path,
    dbx_path: str,
    *,
    change_type: ChangeType = ChangeType.Added,
    item_type: ItemType = ItemType.File,
    dbx_path_from: str | None = None,
    status: SyncStatus = SyncStatus.Queued,
) -> SyncEvent:
    local_path = str(root / dbx_path.lstrip("/"))
    local_path_from = str(root / dbx_path_from.lstrip("/")) if dbx_path_from else None
    return SyncEvent(
        direction=SyncDirection.Up,
        item_type=item_type,
        dbx_path=dbx_path,
        dbx_path_lower=dbx_path.lower(),
        local_path=local_path,
        dbx_path_from=dbx_path_from,
        dbx_path_from_lower=dbx_path_from.lower() if dbx_path_from else None,
        local_path_from=local_path_from,
        change_type=change_type,
        sync_time=1.0,
        status=status,
        size=10 if item_type is ItemType.File else 0,
        completed=0,
    )


def _index_file(m: Maestral, dbx_path: str) -> None:
    m.sync._index_table.save(
        IndexEntry(
            dbx_path_cased=dbx_path,
            dbx_path_lower=dbx_path.lower(),
            dbx_id=f"id:{dbx_path}",
            rev="rev1",
            item_type=ItemType.File,
            last_sync=1.0,
            content_hash="0" * 64,
        )
    )


@pytest.mark.parametrize(
    "exc_cls",
    [CancelledError, DropboxConnectionError],
)
def test_upload_abort_clears_inflight_and_queued_activity(
    m: Maestral,
    tmp_path: Path,
    exc_cls: type[Exception],
) -> None:
    """Aborted upload batches discard both in-flight Syncing and unstarted Queued events."""
    m.sync.dropbox_path = str(tmp_path)
    m.sync._max_parallel_uploads = 1
    m.manager.running.set()

    f1 = tmp_path / "a.txt"
    f2 = tmp_path / "b.txt"
    sub = tmp_path / "sub"
    sub.mkdir()
    f3 = sub / "c.txt"
    for f in (f1, f2, f3):
        f.write_text("data", encoding="utf-8")
    _index_file(m, "/a.txt")

    ev_inflight = _upload_event(tmp_path, "/a.txt")
    ev_same_level = _upload_event(tmp_path, "/b.txt")
    ev_deeper_level = _upload_event(tmp_path, "/sub/c.txt")

    def _fail_first(event: SyncEvent) -> SyncStatus:
        if event is ev_inflight:
            raise exc_cls("Upload interrupted", "Simulated disconnect or cancel")
        return SyncStatus.Done

    with (
        patch.object(m.sync, "_on_local_file_modified", side_effect=_fail_first),
        pytest.raises(exc_cls),
    ):
        m.sync.apply_local_changes([ev_inflight, ev_same_level, ev_deeper_level])

    assert m.sync.activity.sync_events == set()
    assert m.get_file_status(str(f1)) == "up to date"
    assert m.get_file_status(str(f2)) == "unwatched"


@pytest.mark.parametrize("fail_stage", ["deleted", "dir_moved"])
def test_upload_abort_in_deleted_and_dir_moved_stages_clears_later_stages(
    m: Maestral,
    tmp_path: Path,
    fail_stage: str,
) -> None:
    """Aborting during deleted or dir_moved discards all later queued upload stages."""
    m.sync.dropbox_path = str(tmp_path)
    m.sync._max_parallel_uploads = 1

    ev_del = _upload_event(tmp_path, "/gone.txt", change_type=ChangeType.Removed)
    ev_dir_move = _upload_event(
        tmp_path,
        "/new_dir",
        change_type=ChangeType.Moved,
        item_type=ItemType.Folder,
        dbx_path_from="/old_dir",
    )
    ev_file = _upload_event(tmp_path, "/sub/pending.txt")

    def _on_deleted(_event: SyncEvent) -> SyncStatus:
        if fail_stage == "deleted":
            raise DropboxConnectionError("Connection lost", "Offline during delete")
        return SyncStatus.Done

    def _on_moved(_event: SyncEvent) -> SyncStatus:
        if fail_stage == "dir_moved":
            raise DropboxConnectionError("Connection lost", "Offline during folder move")
        return SyncStatus.Done

    with (
        patch.object(m.sync, "_on_local_deleted", side_effect=_on_deleted),
        patch.object(m.sync, "_on_local_moved", side_effect=_on_moved),
        pytest.raises(DropboxConnectionError),
    ):
        m.sync.apply_local_changes([ev_del, ev_dir_move, ev_file])

    assert m.sync.activity.sync_events == set()


def test_upload_cancelled_before_worker_starts_clears_activity(
    m: Maestral,
    tmp_path: Path,
) -> None:
    """A pre-cancelled upload batch discards its queued events instead of stranding them."""
    m.sync.dropbox_path = str(tmp_path)
    m.sync._max_parallel_uploads = 1

    ev1 = _upload_event(tmp_path, "/cancel1.txt")
    ev2 = _upload_event(tmp_path, "/sub/cancel2.txt")

    m.sync._cancel_requested.set()
    try:
        with pytest.raises(CancelledError):
            m.sync.apply_local_changes([ev1, ev2])
    finally:
        m.sync._cancel_requested.clear()

    assert m.sync.activity.sync_events == set()


def test_upload_abort_preserves_real_failures_in_prior_and_same_batch(
    m: Maestral,
    tmp_path: Path,
) -> None:
    """Aborted batches keep genuine SyncStatus.Failed items from earlier or same batch."""
    m.sync.dropbox_path = str(tmp_path)
    m.sync._max_parallel_uploads = 1
    m.manager.running.set()

    prior_file = tmp_path / "prior-fail.txt"
    batch_fail_file = tmp_path / "batch-fail.txt"
    sub = tmp_path / "sub"
    sub.mkdir()
    abort_file = sub / "disconnect.txt"
    queued_file = sub / "queued.txt"
    for f in (prior_file, batch_fail_file, abort_file, queued_file):
        f.write_text("data", encoding="utf-8")

    # Prior batch failure stays in activity.
    ev_prior_fail = _upload_event(
        tmp_path, "/prior-fail.txt", status=SyncStatus.Failed
    )
    m.sync.activity.add(ev_prior_fail)

    ev_batch_fail = _upload_event(tmp_path, "/batch-fail.txt")
    ev_abort = _upload_event(tmp_path, "/sub/disconnect.txt")
    ev_queued = _upload_event(tmp_path, "/sub/queued.txt")

    def _handle_file(event: SyncEvent) -> SyncStatus:
        if event is ev_batch_fail:
            raise PathError(
                "Invalid path",
                "Rejected by Dropbox",
                dbx_path=event.dbx_path,
                local_path=event.local_path,
            )
        if event is ev_abort:
            raise DropboxConnectionError("Connection lost", "Disconnected at level 2")
        return SyncStatus.Done

    with (
        patch.object(m.sync, "_on_local_file_modified", side_effect=_handle_file),
        pytest.raises(DropboxConnectionError),
    ):
        m.sync.apply_local_changes([ev_batch_fail, ev_abort, ev_queued])

    assert m.sync.activity.sync_events == {ev_prior_fail, ev_batch_fail}
    assert ev_batch_fail.status is SyncStatus.Failed
    assert m.get_file_status(str(prior_file)) == "error"
    assert m.get_file_status(str(batch_fail_file)) == "error"
    assert m.get_file_status(str(abort_file)) == "unwatched"
    assert m.get_file_status(str(queued_file)) == "unwatched"


def test_upload_abort_preserves_other_running_batch_activity(
    m: Maestral,
    tmp_path: Path,
) -> None:
    """Cleanup only removes events owned by the aborted batch, not another active batch."""
    m.sync.dropbox_path = str(tmp_path)
    m.sync._max_parallel_uploads = 1

    ev_other_path = _upload_event(
        tmp_path, "/other-batch.txt", status=SyncStatus.Syncing
    )
    ev_same_path_other_batch = _upload_event(
        tmp_path, "/shared.txt", status=SyncStatus.Syncing
    )
    m.sync.activity.add(ev_other_path)
    m.sync.activity.add(ev_same_path_other_batch)

    ev_this_batch = _upload_event(tmp_path, "/shared.txt")
    ev_this_queued = _upload_event(tmp_path, "/queued-only.txt")

    with (
        patch.object(
            m.sync,
            "_on_local_file_modified",
            side_effect=DropboxConnectionError("Connection lost", "Interrupted"),
        ),
        pytest.raises(DropboxConnectionError),
    ):
        m.sync.apply_local_changes([ev_this_batch, ev_this_queued])

    assert m.sync.activity.sync_events == {ev_other_path, ev_same_path_other_batch}


def test_upload_reconnect_retry_leaves_no_duplicate_or_ghost_activity(
    m: Maestral,
    tmp_path: Path,
) -> None:
    """Disconnecting mid-batch and retrying in a new batch leaves activity empty."""
    m.sync.dropbox_path = str(tmp_path)
    m.sync._max_parallel_uploads = 1
    m.manager.running.set()

    f1 = tmp_path / "one.txt"
    f2 = tmp_path / "two.txt"
    f1.write_text("1", encoding="utf-8")
    f2.write_text("2", encoding="utf-8")

    # First attempt disconnects on item 1 while item 2 is queued.
    batch1 = [_upload_event(tmp_path, "/one.txt"), _upload_event(tmp_path, "/two.txt")]
    with (
        patch.object(
            m.sync,
            "_on_local_file_modified",
            side_effect=DropboxConnectionError("Connection lost", "Drop 1"),
        ),
        pytest.raises(DropboxConnectionError),
    ):
        m.sync.apply_local_changes(batch1)

    assert m.sync.activity.sync_events == set()

    # Reconnect retry creates fresh SyncEvent instances and succeeds.
    batch2 = [_upload_event(tmp_path, "/one.txt"), _upload_event(tmp_path, "/two.txt")]

    def _upload_ok(event: SyncEvent) -> SyncStatus:
        _index_file(m, event.dbx_path)
        return SyncStatus.Done

    with patch.object(m.sync, "_on_local_file_modified", side_effect=_upload_ok):
        results = m.sync.apply_local_changes(batch2)

    assert [e.status for e in results] == [SyncStatus.Done, SyncStatus.Done]
    assert m.sync.activity.sync_events == set()
    assert m.get_file_status(str(f1)) == "up to date"
    assert m.get_file_status(str(f2)) == "up to date"


def test_upload_retry_after_sync_error_keeps_persistent_error_on_disconnect_and_clears_on_success(
    m: Maestral,
    tmp_path: Path,
) -> None:
    """A disconnected retry clears stale activity while keeping sync_errors until retry succeeds."""
    m.sync.dropbox_path = str(tmp_path)
    m.sync._max_parallel_uploads = 1
    m.manager.running.set()

    target = tmp_path / "retry.txt"
    target.write_text("payload", encoding="utf-8")

    # 1. Real SyncError records persistent upload error and Failed activity.
    ev_fail = _upload_event(tmp_path, "/retry.txt")
    with patch.object(
        m.sync,
        "_on_local_file_modified",
        side_effect=PathError(
            "Invalid name",
            "Bad character",
            dbx_path="/retry.txt",
            local_path=str(target),
        ),
    ):
        m.sync.apply_local_changes([ev_fail])

    assert m.sync.activity.sync_events == {ev_fail}
    assert ev_fail.status is SyncStatus.Failed
    assert len(m.sync.upload_errors) == 1

    # 2. Retry disconnects before completion: no stuck Syncing/Queued activity, error retained.
    ev_retry_abort = _upload_event(tmp_path, "/retry.txt")
    with (
        patch.object(
            m.sync,
            "_on_local_file_modified",
            side_effect=DropboxConnectionError("Connection lost", "Dropped during retry"),
        ),
        pytest.raises(DropboxConnectionError),
    ):
        m.sync.apply_local_changes([ev_retry_abort])

    assert ev_retry_abort not in m.sync.activity.sync_events
    assert not any(
        e.status in (SyncStatus.Queued, SyncStatus.Syncing)
        for e in m.sync.activity.sync_events
    )
    assert len(m.sync.upload_errors) == 1

    # 3. Subsequent retry succeeds: both activity and persistent upload error clear.
    ev_retry_ok = _upload_event(tmp_path, "/retry.txt")

    def _upload_ok(event: SyncEvent) -> SyncStatus:
        _index_file(m, event.dbx_path)
        return SyncStatus.Done

    with patch.object(m.sync, "_on_local_file_modified", side_effect=_upload_ok):
        m.sync.apply_local_changes([ev_retry_ok])

    assert m.sync.activity.sync_events == set()
    assert m.sync.upload_errors == []
    assert m.get_file_status(str(target)) == "up to date"
