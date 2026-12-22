"""Hardening tests for selective sync exclusions/inclusions and team namespace migration."""

from __future__ import annotations

import errno
import os
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest

from maestral import core
from maestral.config import (
    MaestralConfig,
)
from maestral.core import FileMetadata
from maestral.exceptions import (
    MaestralApiError,
    SyncError,
)
from maestral.main import Maestral
from maestral.models import (
    ChangeType,
    IndexEntry,
    ItemType,
    SyncDirection,
    SyncEvent,
    SyncStatus,
)
from maestral.sync import SyncEngine

from ._helpers import (
    _kernel_leases_available,
    _make_index_entry,
    _r10_hash_bytes,
    _require_kernel_leases,
)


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
