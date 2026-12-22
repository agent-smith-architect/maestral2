"""Hardening tests for Dropbox folder relocation, cross-fs verification, and root safety."""

from __future__ import annotations

import errno
import os
import time
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from maestral.client import DropboxClient
from maestral.config import (
    remove_configuration,
)
from maestral.exceptions import (
    MaestralApiError,
    NoDropboxDirError,
)
from maestral.main import Maestral
from maestral.models import (
    IndexEntry,
    ItemType,
)
from maestral.sync import SyncEngine
from maestral.utils.appdirs import get_data_path
from maestral.utils.path import rename_noreplace

from ._helpers import (
    _make_index_entry,
    _r10_hash_bytes,
    _require_kernel_leases,
)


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
