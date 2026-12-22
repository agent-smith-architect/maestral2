from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from maestral.core import FileMetadata, FolderMetadata, ListFolderResult
from maestral.main import Maestral
from maestral.manager import _FALLBACK_RESCAN_INTERVAL
from maestral.models import ChangeType, IndexEntry, ItemType, SyncDirection, SyncEvent, SyncStatus
from maestral.utils.path import content_hash


def test_update_index_hashes_and_resolves_case_outside_db_lock(
    m: Maestral, tmp_path: Path
) -> None:
    """P2-5: update_index_from_dbx_metadata must not hold _db_lock during hashing or correct_case."""
    m.sync.dropbox_path = str(tmp_path)
    target = tmp_path / "large.bin"
    target.write_bytes(b"hello world" * 100)
    digest = content_hash(str(target))[0]
    assert digest is not None

    md = FileMetadata(
        name="large.bin",
        path_lower="/large.bin",
        path_display="/large.bin",
        id="id:large",
        client_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
        server_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
        rev="0123456789abcdef",
        size=target.stat().st_size,
        content_hash=digest,
        is_downloadable=True,
        symlink_target=None,
        shared=False,
        modified_by=None,
    )

    lock_held_during_hash: list[bool] = []
    lock_held_during_case: list[bool] = []

    orig_hash = m.sync.__class__.__module__
    _ = orig_hash
    from maestral import sync as sync_mod

    orig_cws = sync_mod.content_hash_with_stat

    def check_hash_lock(path: str, *a, **kw):
        # Acquire _db_lock non-blocking from another thread perspective via locked()
        lock_held_during_hash.append(m.sync._db_lock.locked())
        return orig_cws(path, *a, **kw)

    orig_correct_case = m.sync.correct_case

    def check_case_lock(p: str) -> str:
        lock_held_during_case.append(m.sync._db_lock.locked())
        return orig_correct_case(p)

    with (
        mock.patch.object(sync_mod, "content_hash_with_stat", side_effect=check_hash_lock),
        mock.patch.object(m.sync, "correct_case", side_effect=check_case_lock),
    ):
        m.sync.update_index_from_dbx_metadata(md)

    assert lock_held_during_hash == [False]
    assert lock_held_during_case == [False]
    entry = m.sync.get_index_entry("/large.bin")
    assert entry is not None
    assert entry.last_sync is not None


def test_folder_rename_reuses_hash_cache_for_children_outside_db_lock(
    m: Maestral, tmp_path: Path
) -> None:
    """P2-5: moving a folder reuses hash_cache for unchanged children without re-hashing."""
    m.sync.dropbox_path = str(tmp_path)
    src_dir = tmp_path / "OldDir"
    src_dir.mkdir()
    child = src_dir / "big.bin"
    child.write_bytes(b"payload-bytes-12345")

    # Populate hash_cache before rename.
    digest = m.sync.get_local_hash(str(child))
    assert digest is not None

    with m.sync._database_access():
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/OldDir",
                dbx_path_lower="/olddir",
                dbx_id="id:dir",
                item_type=ItemType.Folder,
                rev="folder",
                content_hash="folder",
                last_sync=1.0,
            )
        )
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/OldDir/big.bin",
                dbx_path_lower="/olddir/big.bin",
                dbx_id="id:child",
                item_type=ItemType.File,
                rev="0123456789abcdef",
                content_hash=digest,
                last_sync=1.0,
            )
        )

    dst_dir = tmp_path / "NewDir"
    src_dir.rename(dst_dir)
    moved_child = dst_dir / "big.bin"

    new_folder_md = FolderMetadata(
        name="NewDir",
        path_lower="/newdir",
        path_display="/NewDir",
        id="id:dir",
        shared=False,
    )
    new_child_md = FileMetadata(
        name="big.bin",
        path_lower="/newdir/big.bin",
        path_display="/NewDir/big.bin",
        id="id:child",
        client_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
        server_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
        rev="0123456789abcdef",
        size=moved_child.stat().st_size,
        content_hash=digest,
        is_downloadable=True,
        symlink_target=None,
        shared=False,
        modified_by=None,
    )

    move_ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.Folder,
        change_type=ChangeType.Moved,
        status=SyncStatus.Queued,
        dbx_path="/NewDir",
        dbx_path_lower="/newdir",
        dbx_path_from="/OldDir",
        dbx_path_from_lower="/olddir",
        local_path=str(dst_dir),
        local_path_from=str(src_dir),
        size=0,
        completed=0,
        sync_time=0.0,
    )

    from maestral import sync as sync_mod

    with (
        mock.patch.object(m.client, "move", return_value=new_folder_md),
        mock.patch.object(
            m.client,
            "list_folder",
            return_value=ListFolderResult(
                entries=[new_child_md], has_more=False, cursor="c1"
            ),
        ),
        mock.patch.object(
            sync_mod,
            "content_hash_with_stat",
            side_effect=AssertionError("Should reuse hash_cache instead of re-hashing!"),
        ),
    ):
        status = m.sync._on_local_moved(move_ev)

    assert status is SyncStatus.Done
    entry = m.sync.get_index_entry("/newdir/big.bin")
    assert entry is not None
    assert entry.dbx_path_cased == "/NewDir/big.bin"
    assert entry.last_sync is not None


def test_fallback_24h_rescan_triggers_only_after_interval(
    m: Maestral, tmp_path: Path
) -> None:
    """P2-3 local safety net: triggers a full local scan if 24h elapsed since last scan."""
    m.sync.dropbox_path = str(tmp_path)
    mgr = m.manager

    # Before first scan (0.0), fallback does not fire prematurely.
    assert mgr._maybe_run_fallback_rescan() is False

    m.sync._last_full_local_scan_mono = 1000.0
    now = [1000.0 + _FALLBACK_RESCAN_INTERVAL - 10.0]

    with (
        mock.patch("maestral.manager.time.monotonic", side_effect=lambda: now[0]),
        mock.patch.object(m.sync, "upload_local_changes_while_inactive") as scan_spy,
    ):
        assert mgr._maybe_run_fallback_rescan() is False
        assert scan_spy.call_count == 0

        now[0] = 1000.0 + _FALLBACK_RESCAN_INTERVAL + 1.0
        assert mgr._maybe_run_fallback_rescan() is True
        scan_spy.assert_called_once_with()
