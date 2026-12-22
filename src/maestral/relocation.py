"""Dropbox folder relocation journaling, verification, and crash recovery."""

from __future__ import annotations

import errno
import json
import os
import os.path as osp
import shutil
import time
from stat import S_ISDIR, S_ISLNK, S_ISREG
from typing import TYPE_CHECKING, Any

from .constants import FILE_CACHE, MIGNORE_FILE
from .exceptions import MaestralApiError, NoDropboxDirError
from .utils.appdirs import get_data_path
from .utils.path import (
    content_hash_with_stat,
    exists,
    get_inode_identity,
    inode_identity_matches,
    is_supported_item_mode,
    isdir,
    normalize,
    rename_noreplace,
    walk,
)

if TYPE_CHECKING:
    from .sync import SyncEngine

__all__ = ["RelocationManager"]


class RelocationManager:
    """Manages crash-safe journaling and verification when relocating the Dropbox root."""

    def __init__(self, sync: SyncEngine) -> None:
        self._sync = sync

    def journal_path(self) -> str:
        return get_data_path(
            "maestral", f"{self._sync.config_name}.relocation_journal.json"
        )

    @staticmethod
    def dir_matches_identity(
        path: str,
        expected_identity: Any,
        expected_mtime_ns: int | None = None,
    ) -> bool:
        try:
            st = os.lstat(path)
        except OSError:
            return False
        if not S_ISDIR(st.st_mode):
            return False
        if expected_identity is not None:
            actual_id = get_inode_identity(path, st)
            if not inode_identity_matches(expected_identity, actual_id):
                return False
        if expected_mtime_ns is not None and st.st_mtime_ns != expected_mtime_ns:
            return False
        return True

    def write_journal(
        self,
        old_path: str,
        new_path: str,
        *,
        phase: str,
        old_identity: Any,
        expected_new_identity: Any = None,
        tmp_dest: str | None = None,
        old_stage: str | None = None,
    ) -> None:
        payload: dict[str, Any] = {
            "old_path": old_path,
            "new_path": new_path,
            "phase": phase,
            "old_identity": list(old_identity) if old_identity is not None else None,
            "expected_new_identity": (
                list(expected_new_identity)
                if expected_new_identity is not None
                else None
            ),
            "tmp_dest": tmp_dest,
            "old_stage": old_stage,
        }
        self._sync._atomic_write_json(self.journal_path(), payload)

    def clear_journal(self) -> None:
        try:
            os.unlink(self.journal_path())
        except OSError:
            pass

    def has_unresolved_journal(self) -> bool:
        """Returns True if an interrupted Dropbox root relocation journal is still on disk."""
        return exists(self.journal_path())

    def ensure_reconciled(self) -> None:
        """
        Attempts to reconcile any persisted relocation journal and raises
        :exc:`NoDropboxDirError` if authoritative root ownership cannot be
        established.
        """
        if not self.has_unresolved_journal():
            return
        jpath = self.journal_path()
        with self._sync.sync_lock:
            try:
                self.reconcile_journal()
            except OSError as err:
                raise NoDropboxDirError(
                    "Interrupted Dropbox folder relocation",
                    "Could not finish recovering from an interrupted Dropbox folder "
                    f'move ({err}). Recovery journal: "{jpath}". '
                    "Sync is paused until recovery succeeds.",
                ) from err
            if self.has_unresolved_journal():
                raise NoDropboxDirError(
                    "Interrupted Dropbox folder relocation",
                    "An interrupted Dropbox folder move left ambiguous source and "
                    "destination directories. Sync is blocked to prevent unintended "
                    "remote deletions; verify which Dropbox directory is complete, "
                    f'remove the incomplete copy, and clear "{jpath}" before resuming.',
                )

    def _quarantine_malformed_journal(self, path: str, reason: str) -> None:
        quarantine = f"{path}.corrupt.{int(time.time())}"
        try:
            os.replace(path, quarantine)
            note = f'Quarantined to "{quarantine}".'
        except OSError:
            note = f'Journal left at "{path}".'
        raise OSError(
            errno.EIO, f"Malformed relocation journal ({reason}). {note}", path
        )

    def reconcile_journal(self) -> None:
        """
        Recovers from an interrupted Dropbox root relocation. Leaves the journal
        intact (blocking sync) whenever both roots exist or authoritative ownership
        cannot be proven.
        """
        path = self.journal_path()
        try:
            with open(path, encoding="utf-8") as fh:
                journal = json.load(fh)
        except FileNotFoundError:
            return
        except (ValueError, TypeError) as err:
            self._quarantine_malformed_journal(path, str(err))
            return

        if not isinstance(journal, dict):
            self._quarantine_malformed_journal(path, "expected JSON object")
            return

        old_path = str(journal.get("old_path", ""))
        new_path = str(journal.get("new_path", ""))
        phase = str(journal.get("phase", ""))
        old_identity = journal.get("old_identity")
        expected_new_identity = journal.get("expected_new_identity")
        tmp_dest = (
            str(journal["tmp_dest"])
            if isinstance(journal.get("tmp_dest"), str)
            else None
        )
        old_stage = (
            str(journal["old_stage"])
            if isinstance(journal.get("old_stage"), str)
            else None
        )
        if not old_path or not new_path:
            self.clear_journal()
            return

        old_exists = exists(old_path)
        new_exists = exists(new_path)
        new_is_dir = isdir(new_path)

        def _adopt_new_root() -> None:
            conf_path = str(self._sync._conf.get("sync", "path") or "")
            if (
                osp.normpath(self._sync._dropbox_path or "") != osp.normpath(new_path)
                or osp.normpath(conf_path) != osp.normpath(new_path)
            ):
                self._sync._conf.set("sync", "path", new_path)
                self._sync._dropbox_path = new_path
                self._sync._mignore_path = osp.join(new_path, MIGNORE_FILE)
                self._sync._file_cache_path = osp.join(new_path, FILE_CACHE)
                self._sync._is_fs_case_sensitive = self._sync._check_fs_case_sensitive()
            if old_stage and isdir(old_stage):
                if (
                    not self._sync._remove_verified_relocation_source(
                        old_stage, new_path
                    )
                    and not self._sync._relocation_dest_covers_indexed_stage(
                        old_stage, new_path
                    )
                ):
                    return
            if tmp_dest and exists(tmp_dest):
                shutil.rmtree(tmp_dest, ignore_errors=True)
            if expected_new_identity is not None and not self.dir_matches_identity(
                new_path, expected_new_identity
            ):
                return
            self.clear_journal()

        if phase == "renaming":
            if (
                not old_exists
                and new_is_dir
                and self.dir_matches_identity(new_path, expected_new_identity)
            ):
                _adopt_new_root()
            elif (
                not new_exists
                and isdir(old_path)
                and self.dir_matches_identity(old_path, old_identity)
            ):
                self.clear_journal()
            return

        if phase == "copying":
            if (
                not new_exists
                and isdir(old_path)
                and self.dir_matches_identity(old_path, old_identity)
            ):
                if tmp_dest and exists(tmp_dest):
                    shutil.rmtree(tmp_dest, ignore_errors=True)
                self.clear_journal()
            elif (
                not old_exists
                and not new_exists
                and old_stage
                and isdir(old_stage)
                and self.dir_matches_identity(old_stage, old_identity)
            ):
                try:
                    rename_noreplace(old_stage, old_path)
                except OSError:
                    return
                if tmp_dest and exists(tmp_dest):
                    shutil.rmtree(tmp_dest, ignore_errors=True)
                self.clear_journal()
            return

        if phase == "committed":
            stage_ok = True
            if (
                old_stage
                and isdir(old_stage)
                and self.dir_matches_identity(old_stage, old_identity)
            ):
                stage_ok = self._sync._relocation_dest_covers_indexed_stage(
                    old_stage, new_path
                )
            if (
                not old_exists
                and new_is_dir
                and stage_ok
                and self.dir_matches_identity(new_path, expected_new_identity)
            ):
                _adopt_new_root()
            return

    def dest_covers_indexed_stage(self, old_stage: str, new_root: str) -> bool:
        """
        Returns True ONLY if every indexed file, symlink, and directory still
        present in ``old_stage`` also exists with matching type in ``new_root``.
        """
        if not old_stage or not isdir(old_stage):
            return True
        stack = [(old_stage, "")]
        while stack:
            cur_abs, cur_rel = stack.pop()
            try:
                with os.scandir(cur_abs) as it:
                    entries = list(it)
            except OSError:
                return False
            for entry in entries:
                if entry.name == FILE_CACHE and not cur_rel:
                    continue
                child_rel = osp.join(cur_rel, entry.name) if cur_rel else entry.name
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    return False
                if not is_supported_item_mode(st.st_mode):
                    continue
                dbx_lower = normalize("/" + child_rel.replace(osp.sep, "/"))
                dst_abs = osp.join(new_root, child_rel)
                if S_ISDIR(st.st_mode):
                    if self._sync.get_index_entry(dbx_lower) is not None:
                        try:
                            if not S_ISDIR(os.lstat(dst_abs).st_mode):
                                return False
                        except OSError:
                            return False
                    stack.append((entry.path, child_rel))
                else:
                    if self._sync.get_index_entry(dbx_lower) is None:
                        continue
                    try:
                        dst_st = os.lstat(dst_abs)
                    except OSError:
                        return False
                    if S_ISLNK(st.st_mode) and not S_ISLNK(dst_st.st_mode):
                        return False
                    if S_ISREG(st.st_mode) and not S_ISREG(dst_st.st_mode):
                        return False
        return True

    def verify_cross_fs_copy(self, src_root: str, dst_root: str) -> None:
        """
        Verifies every supported regular file and symlink under ``src_root`` has
        an identical counterpart under ``dst_root`` and no active writer holds a
        source file open.
        """
        stack = [(src_root, "")]
        while stack:
            cur_src, cur_rel = stack.pop()
            with os.scandir(cur_src) as it:
                entries = list(it)
            for entry in entries:
                if entry.name == FILE_CACHE and not cur_rel:
                    excl_dir = osp.join(entry.path, "excluded_cleanup")
                    if isdir(excl_dir):
                        for excl_path, excl_st in walk(excl_dir):
                            if S_ISREG(
                                excl_st.st_mode
                            ) and self._sync._has_active_writer(excl_path):
                                raise MaestralApiError(
                                    "Cannot move Dropbox folder while files are open for writing",
                                    f'Pending excluded file "{osp.relpath(excl_path, src_root)}" '
                                    "is currently open for writing.",
                                )
                    continue
                child_rel = osp.join(cur_rel, entry.name) if cur_rel else entry.name
                src_abs = entry.path
                dst_abs = osp.join(dst_root, child_rel)
                st = entry.stat(follow_symlinks=False)
                if not is_supported_item_mode(st.st_mode):
                    continue
                if S_ISDIR(st.st_mode):
                    if not isdir(dst_abs):
                        raise MaestralApiError(
                            "Cross-filesystem copy incomplete",
                            f'Copied directory "{child_rel}" is missing in destination.',
                        )
                    stack.append((src_abs, child_rel))
                elif S_ISLNK(st.st_mode):
                    try:
                        dst_st = os.lstat(dst_abs)
                        if not S_ISLNK(dst_st.st_mode) or os.readlink(
                            src_abs
                        ) != os.readlink(dst_abs):
                            raise MaestralApiError(
                                "Cross-filesystem copy changed",
                                f'Symlink "{child_rel}" changed during move.',
                            )
                    except OSError as err:
                        raise MaestralApiError(
                            "Cross-filesystem copy incomplete",
                            f'Could not verify symlink "{child_rel}": {err}',
                        ) from err
                elif S_ISREG(st.st_mode):
                    if self._sync._has_active_writer(src_abs):
                        raise MaestralApiError(
                            "Cannot move Dropbox folder while files are open for writing",
                            f'File "{child_rel}" is currently open for writing.',
                        )
                    try:
                        dst_st = os.lstat(dst_abs)
                    except OSError as err:
                        raise MaestralApiError(
                            "Cross-filesystem copy incomplete",
                            f'Copied file "{child_rel}" is missing in destination.',
                        ) from err
                    if not S_ISREG(dst_st.st_mode) or dst_st.st_size != st.st_size:
                        raise MaestralApiError(
                            "Cross-filesystem copy changed",
                            f'File "{child_rel}" changed size during move.',
                        )
                    src_h, _ = content_hash_with_stat(src_abs)
                    dst_h, _ = content_hash_with_stat(dst_abs)
                    if src_h is None or dst_h is None or src_h != dst_h:
                        raise MaestralApiError(
                            "Cross-filesystem copy changed",
                            f'File "{child_rel}" content changed during move.',
                        )

    def remove_verified_source(self, old_stage: str, new_root: str) -> bool:
        """
        Post-order removes files from ``old_stage`` ONLY when a matching file exists
        in ``new_root`` and no active writer holds the source file open.
        Returns ``True`` if ``old_stage`` was completely removed, ``False`` if any
        file or directory had to be preserved.
        """
        if not exists(old_stage):
            return True

        def _prune(cur_abs: str, cur_rel: str) -> bool:
            preserved = False
            try:
                with os.scandir(cur_abs) as it:
                    entries = list(it)
            except FileNotFoundError:
                return True
            except OSError:
                return False
            for entry in entries:
                child_rel = osp.join(cur_rel, entry.name) if cur_rel else entry.name
                try:
                    st = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue
                except OSError:
                    preserved = True
                    continue
                if entry.name == FILE_CACHE and not cur_rel:
                    shutil.rmtree(entry.path, ignore_errors=True)
                    continue
                if S_ISDIR(st.st_mode):
                    if not _prune(entry.path, child_rel):
                        preserved = True
                elif not is_supported_item_mode(st.st_mode):
                    preserved = True
                elif S_ISLNK(st.st_mode):
                    dst_abs = osp.join(new_root, child_rel)
                    try:
                        if S_ISLNK(os.lstat(dst_abs).st_mode) and os.readlink(
                            entry.path
                        ) == os.readlink(dst_abs):
                            os.unlink(entry.path)
                        else:
                            preserved = True
                    except OSError:
                        preserved = True
                elif S_ISREG(st.st_mode):
                    dst_abs = osp.join(new_root, child_rel)
                    try:
                        dst_st = os.lstat(dst_abs)
                    except OSError:
                        preserved = True
                        continue
                    if not S_ISREG(dst_st.st_mode) or dst_st.st_size != st.st_size:
                        preserved = True
                        continue
                    try:
                        dst_h, dst_hashed_st = content_hash_with_stat(dst_abs)
                    except OSError:
                        preserved = True
                        continue
                    if dst_h is None or dst_hashed_st is None:
                        preserved = True
                        continue
                    try:
                        src_h, src_st = content_hash_with_stat(entry.path)
                    except FileNotFoundError:
                        continue
                    except OSError:
                        preserved = True
                        continue
                    if src_h is None or src_st is None or src_h != dst_h:
                        preserved = True
                        continue
                    flags = (
                        os.O_RDONLY
                        | getattr(os, "O_NOFOLLOW", 0)
                        | getattr(os, "O_NONBLOCK", 0)
                    )
                    try:
                        fd = os.open(entry.path, flags)
                    except FileNotFoundError:
                        continue
                    except OSError:
                        preserved = True
                        continue
                    try:
                        fd_st = os.fstat(fd)
                        if not S_ISREG(fd_st.st_mode) or (
                            fd_st.st_dev,
                            fd_st.st_ino,
                            fd_st.st_size,
                            fd_st.st_mtime_ns,
                            fd_st.st_ctime_ns,
                        ) != (
                            src_st.st_dev,
                            src_st.st_ino,
                            src_st.st_size,
                            src_st.st_mtime_ns,
                            src_st.st_ctime_ns,
                        ):
                            preserved = True
                            continue
                        with self._sync._best_effort_read_lease(fd) as active_writer:
                            if active_writer:
                                preserved = True
                                continue
                            try:
                                cur_dst_st = os.lstat(dst_abs)
                            except OSError:
                                preserved = True
                                continue
                            if not S_ISREG(cur_dst_st.st_mode) or (
                                cur_dst_st.st_dev,
                                cur_dst_st.st_ino,
                                cur_dst_st.st_size,
                                cur_dst_st.st_mtime_ns,
                                cur_dst_st.st_ctime_ns,
                            ) != (
                                dst_hashed_st.st_dev,
                                dst_hashed_st.st_ino,
                                dst_hashed_st.st_size,
                                dst_hashed_st.st_mtime_ns,
                                dst_hashed_st.st_ctime_ns,
                            ):
                                preserved = True
                                continue
                            cur_st = os.lstat(entry.path)
                            if (
                                cur_st.st_dev,
                                cur_st.st_ino,
                                cur_st.st_size,
                                cur_st.st_mtime_ns,
                                cur_st.st_ctime_ns,
                            ) != (
                                src_st.st_dev,
                                src_st.st_ino,
                                src_st.st_size,
                                src_st.st_mtime_ns,
                                src_st.st_ctime_ns,
                            ):
                                preserved = True
                                continue
                            os.unlink(entry.path)
                    except FileNotFoundError:
                        continue
                    except OSError:
                        preserved = True
                    finally:
                        try:
                            os.close(fd)
                        except OSError:
                            pass
            if preserved:
                return False
            try:
                os.rmdir(cur_abs)
                return True
            except FileNotFoundError:
                return True
            except OSError:
                return False

        return _prune(old_stage, "")
