from pathlib import Path
from time import time
from unittest.mock import patch

import pytest

from maestral.exceptions import CancelledError, DropboxConnectionError, SyncError
from maestral.main import Maestral
from maestral.models import ChangeType, ItemType, SyncDirection, SyncEvent, SyncStatus


def download(root: Path, path: str, kind: ItemType = ItemType.File) -> SyncEvent:
    return SyncEvent(
        direction=SyncDirection.Down,
        change_type=ChangeType.Added,
        item_type=kind,
        status=SyncStatus.Queued,
        dbx_path=path,
        dbx_path_lower=path.lower(),
        local_path=str(root / path.lstrip("/")),
        size=0,
        completed=0,
        sync_time=time(),
    )


def test_remote_batch_only_saves_changed_exclusions(m: Maestral, tmp_path: Path) -> None:
    sync = m.sync
    sync.dropbox_path = str(tmp_path)
    sync.excluded_items = {"/skip", "/keep"}
    deleted = download(tmp_path, "/skip", ItemType.Folder)
    deleted.change_type = ChangeType.Removed

    with patch.object(sync._conf, "save", wraps=sync._conf.save) as save:
        sync.apply_remote_changes([download(tmp_path, "/skip/file")])
        save.assert_not_called()
        sync.apply_remote_changes([deleted])
        save.assert_called_once_with()

    assert sync.excluded_items == {"/keep"}
    assert sync._conf.get("sync", "excluded_items") == ["/keep"]


@pytest.mark.parametrize("error", [DropboxConnectionError, CancelledError])
def test_interrupted_download_releases_active_and_queued_items(
    m: Maestral, tmp_path: Path, error: type[Exception]
) -> None:
    sync = m.sync
    sync.dropbox_path = str(tmp_path)
    folder = download(tmp_path, "/dir", ItemType.Folder)
    queued = download(tmp_path, "/dir/file")
    other = download(tmp_path, "/other")
    sync.activity.add(other)

    def interrupt(event: SyncEvent) -> SyncStatus:
        assert event.status is SyncStatus.Syncing
        assert queued in sync.activity.sync_events
        raise error("interrupted")

    with patch.object(sync, "_on_remote_folder", side_effect=interrupt), pytest.raises(error):
        sync.apply_remote_changes([folder, queued])

    assert sync.activity.sync_events == {other}
    assert not sync.activity.has_path("/dir")
    assert sync.activity.has_path("/other")


def test_disconnect_preserves_failed_download_until_retry(m: Maestral, tmp_path: Path) -> None:
    sync = m.sync
    sync.dropbox_path = str(tmp_path)
    failed = download(tmp_path, "/failed", ItemType.Folder)
    interrupted = download(tmp_path, "/file")
    with (
        patch.object(sync, "_on_remote_folder", side_effect=SyncError("failed", dbx_path="/failed")),
        patch.object(sync, "_on_remote_file", side_effect=DropboxConnectionError("offline")),
        pytest.raises(DropboxConnectionError),
    ):
        sync.apply_remote_changes([failed, interrupted])

    assert sync.activity.sync_events == {failed}
    assert failed.status is SyncStatus.Failed
    assert sync.sync_error_count() == 1
    with patch.object(sync, "_on_remote_folder", return_value=SyncStatus.Done):
        sync.apply_remote_changes([download(tmp_path, "/failed", ItemType.Folder)])
    assert not sync.activity.sync_events
    assert not sync.activity.children
    assert sync.sync_error_count() == 0


def test_interrupted_single_download_keeps_other_activity_at_same_path(
    m: Maestral, tmp_path: Path
) -> None:
    sync = m.sync
    sync.dropbox_path = str(tmp_path)
    other = download(tmp_path, "/file")
    sync.activity.add(other)
    with (
        patch.object(sync.client, "get_metadata"),
        patch.object(SyncEvent, "from_metadata", return_value=download(tmp_path, "/file")),
        patch.object(sync, "_on_remote_file", side_effect=DropboxConnectionError("offline")),
        pytest.raises(DropboxConnectionError),
    ):
        sync.get_remote_item("/file")

    assert sync.activity.sync_events == {other}
    node = sync.activity.get_node("/file")
    assert node and node.sync_events == {other}
