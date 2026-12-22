"""Integrated multi-subsystem safety hardening regression tests."""

from __future__ import annotations

import errno
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest

from maestral import core
from maestral.core import FileMetadata
from maestral.exceptions import (
    MaestralApiError,
    NoDropboxDirError,
)
from maestral.main import Maestral
from maestral.models import (
    ChangeType,
    ItemType,
    SyncDirection,
    SyncEvent,
    SyncStatus,
)

from ._helpers import (
    _make_index_entry,
    _r10_hash_bytes,
)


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

    with patch(
        "maestral.relocation.content_hash_with_stat",
        side_effect=_vanish_dst_on_src_hash,
    ):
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
        patch(
            "maestral.relocation.content_hash_with_stat",
            side_effect=_vanish_new_during_src_prune,
        ),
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
