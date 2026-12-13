from __future__ import annotations

import errno
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
import watchdog.events as watchdog_events
from watchdog.events import (
    DirCreatedEvent,
    DirDeletedEvent,
    DirMovedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
    FileSystemEvent,
)

from maestral.constants import IS_LINUX
from maestral.core import DeletedMetadata, FileMetadata, FolderMetadata
from maestral.exceptions import InotifyError
from maestral.main import Maestral
from maestral.models import ChangeType, HashCacheEntry, IndexEntry, ItemType, SyncStatus
from maestral.sync import FSEventHandler
from maestral.utils.path import content_hash_with_stat


def test_observer_event_filter_excludes_read_and_noise_events() -> None:
    handler = FSEventHandler()
    event_filter = handler.observer_event_filter()

    for expected in (
        FileCreatedEvent,
        FileDeletedEvent,
        FileModifiedEvent,
        FileMovedEvent,
        DirCreatedEvent,
        DirDeletedEvent,
        DirMovedEvent,
    ):
        assert expected in event_filter

    events_lost_cls = getattr(watchdog_events, "EventsLostEvent", None)
    if events_lost_cls is not None:
        assert events_lost_cls in event_filter

    for noisy_name in (
        "FileOpenedEvent",
        "FileClosedEvent",
        "FileClosedNoWriteEvent",
        "FileAttribEvent",
        "DirAttribEvent",
        "DirModifiedEvent",
    ):
        noisy_cls = getattr(watchdog_events, noisy_name, None)
        if noisy_cls is not None:
            assert noisy_cls not in event_filter


def test_create_observer_uses_event_filter_when_supported_and_falls_back_on_legacy_watchdog(
    m: Maestral, tmp_path: Path
) -> None:
    m.sync.dropbox_path = str(tmp_path)

    modern_calls: list[dict[str, Any]] = []

    class ModernMacLikeObserver:
        def __init__(self, timeout: float = 40) -> None:
            self.timeout = timeout
            self.name = ""
            self.emitters: list[Any] = []
            self.started = False

        def schedule(
            self,
            event_handler: Any,
            path: str | Path,
            *,
            recursive: bool = False,
            follow_symlink: bool = False,
            event_filter: list[type[FileSystemEvent]] | None = None,
        ) -> None:
            modern_calls.append(
                {
                    "handler": event_handler,
                    "path": path,
                    "recursive": recursive,
                    "event_filter": event_filter,
                }
            )

        def start(self) -> None:
            self.started = True

    with patch("maestral.manager.Observer", ModernMacLikeObserver):
        obs = m.manager._create_observer()

    assert isinstance(obs, ModernMacLikeObserver) and obs.started is True
    assert len(modern_calls) == 1
    assert modern_calls[0]["recursive"] is True
    assert modern_calls[0]["event_filter"] == m.sync.fs_events.observer_event_filter()

    legacy_calls: list[dict[str, Any]] = []

    class LegacyWatchdogObserver:
        def __init__(self, timeout: float = 40) -> None:
            self.timeout = timeout
            self.name = ""
            self.emitters: list[Any] = []
            self.started = False

        def schedule(
            self,
            event_handler: Any,
            path: str | Path,
            recursive: bool = False,
        ) -> None:
            legacy_calls.append(
                {
                    "handler": event_handler,
                    "path": path,
                    "recursive": recursive,
                }
            )

        def start(self) -> None:
            self.started = True

    with patch("maestral.manager.Observer", LegacyWatchdogObserver):
        legacy_obs = m.manager._create_observer()

    assert isinstance(legacy_obs, LegacyWatchdogObserver) and legacy_obs.started is True
    assert legacy_calls == [
        {
            "handler": m.sync.fs_events,
            "path": str(tmp_path),
            "recursive": True,
        }
    ]


def test_create_observer_translates_schedule_oserror_and_cleans_up(
    m: Maestral, tmp_path: Path
) -> None:
    m.sync.dropbox_path = str(tmp_path)
    stop_calls = 0

    class FailingScheduleObserver:
        def __init__(self, timeout: float = 40) -> None:
            self.name = ""
            self.emitters: list[Any] = []

        def schedule(
            self,
            event_handler: Any,
            path: str | Path,
            *,
            recursive: bool = False,
            event_filter: list[type[FileSystemEvent]] | None = None,
        ) -> None:
            raise OSError(errno.ENOSPC, "No space left on device")

        def is_alive(self) -> bool:
            return False

        def stop(self) -> None:
            nonlocal stop_calls
            stop_calls += 1

    with patch("maestral.manager.Observer", FailingScheduleObserver):
        with pytest.raises(InotifyError, match="Inotify limit reached"):
            m.manager._create_observer()

    assert stop_calls == 1


@pytest.mark.skipif(not IS_LINUX, reason="Linux inotify kernel mask and read-traffic test")
def test_linux_inotify_ignores_heavy_read_traffic_and_syncs_writes(
    m: Maestral, tmp_path: Path
) -> None:
    from watchdog.observers.inotify_c import InotifyConstants

    dbx = tmp_path / "Dropbox"
    dbx.mkdir()

    # Build a realistic nested tree before starting the observer.
    files: list[Path] = []
    for d in range(25):
        sub = dbx / f"dir_{d:02d}"
        sub.mkdir()
        for f in range(10):
            p = sub / f"file_{f:02d}.txt"
            p.write_text(f"initial-{d}-{f}\n", encoding="utf-8")
            files.append(p)

    m.sync.dropbox_path = str(dbx)
    m.sync.fs_events.enable()

    observer = m.manager._create_observer()
    try:
        emitters = list(observer.emitters)
        assert len(emitters) == 1
        emitter = emitters[0]

        mask = emitter.get_event_mask_from_filter()  # type: ignore[attr-defined]
        assert not (mask & InotifyConstants.IN_OPEN)
        assert not (mask & InotifyConstants.IN_CLOSE_NOWRITE)
        assert not (mask & InotifyConstants.IN_CLOSE_WRITE)
        assert mask & InotifyConstants.IN_CREATE
        assert mask & InotifyConstants.IN_MODIFY
        assert mask & InotifyConstants.IN_DELETE
        assert mask & InotifyConstants.IN_MOVE

        # Instrument both emitter queueing and handler dispatch during read load.
        emitted_during_reads: list[FileSystemEvent] = []
        dispatched_during_reads: list[FileSystemEvent] = []
        orig_queue_event = emitter.queue_event
        orig_on_any_event = m.sync.fs_events.on_any_event

        def spy_queue_event(event: FileSystemEvent) -> None:
            emitted_during_reads.append(event)
            orig_queue_event(event)

        def spy_on_any_event(event: FileSystemEvent) -> None:
            dispatched_during_reads.append(event)
            orig_on_any_event(event)

        emitter.queue_event = spy_queue_event  # type: ignore[method-assign]
        m.sync.fs_events.on_any_event = spy_on_any_event  # type: ignore[method-assign]

        # Generate heavy realistic read traffic: recursive walk, open/read/close,
        # and Dropbox content hashing across all 250 files (3 full passes).
        for _ in range(3):
            for dirpath, _, filenames in os.walk(dbx):
                with os.scandir(dirpath) as it:
                    for entry in it:
                        entry.stat(follow_symlinks=False)
                for name in filenames:
                    fpath = os.path.join(dirpath, name)
                    with open(fpath, "rb") as fh:
                        assert fh.read()
                    content_hash_with_stat(fpath)

        assert not m.sync.wait_for_local_changes(timeout=0.3)
        assert emitted_during_reads == []
        assert dispatched_during_reads == []

        # Restore direct handlers and verify real writes still trigger sync cleanly.
        emitter.queue_event = orig_queue_event  # type: ignore[method-assign]
        m.sync.fs_events.on_any_event = orig_on_any_event  # type: ignore[method-assign]

        new_dir = dbx / "new_subdir"
        new_dir.mkdir()
        created_file = new_dir / "created.txt"
        created_file.write_text("brand new\n", encoding="utf-8")

        modified_file = dbx / "dir_00" / "file_00.txt"
        modified_file.write_text("updated content\n", encoding="utf-8")

        moved_src = dbx / "dir_00" / "file_01.txt"
        moved_dst = dbx / "dir_00" / "renamed.txt"
        moved_src.rename(moved_dst)

        deleted_file = dbx / "dir_00" / "file_02.txt"
        deleted_file.unlink()

        assert m.sync.wait_for_local_changes(timeout=5.0)
        sync_events, _ = m.sync.list_local_changes(delay=0.2)

        by_path = {e.dbx_path_lower: e for e in sync_events}
        assert "/new_subdir" in by_path
        assert by_path["/new_subdir"].change_type is ChangeType.Added
        assert "/new_subdir/created.txt" in by_path
        assert by_path["/new_subdir/created.txt"].change_type is ChangeType.Added
        assert "/dir_00/file_00.txt" in by_path
        assert by_path["/dir_00/file_00.txt"].change_type in (
            ChangeType.Added,
            ChangeType.Modified,
        )
        assert "/dir_00/renamed.txt" in by_path
        assert by_path["/dir_00/renamed.txt"].change_type is ChangeType.Moved
        assert by_path["/dir_00/renamed.txt"].dbx_path_from_lower == "/dir_00/file_01.txt"
        assert "/dir_00/file_02.txt" in by_path
        assert by_path["/dir_00/file_02.txt"].change_type is ChangeType.Removed

        # Exercise upload application end-to-end with stubbed Dropbox client calls.
        uploaded_paths: list[str] = []
        created_dirs: list[str] = []
        moved_pairs: list[tuple[str, str]] = []
        removed_paths: list[str] = []

        now = datetime.now(timezone.utc)

        def _file_md(
            dbx_path: str, rev: str, size: int, content_hash: str
        ) -> FileMetadata:
            return FileMetadata(
                name=os.path.basename(dbx_path),
                path_lower=dbx_path.lower(),
                path_display=dbx_path,
                id=f"id:{dbx_path.lower()}",
                client_modified=now,
                server_modified=now,
                rev=rev,
                size=size,
                symlink_target=None,
                shared=False,
                modified_by=None,
                is_downloadable=True,
                content_hash=content_hash,
            )

        def fake_upload(local_path: str, dbx_path: str, **kwargs: Any) -> FileMetadata:
            uploaded_paths.append(dbx_path.lower())
            h, st = content_hash_with_stat(local_path)
            return _file_md(dbx_path, "rev_new", st.st_size if st else 0, h or "")

        def fake_make_dir(dbx_path: str, **kwargs: Any) -> FolderMetadata:
            created_dirs.append(dbx_path.lower())
            return FolderMetadata(
                name=os.path.basename(dbx_path),
                path_lower=dbx_path.lower(),
                path_display=dbx_path,
                id=f"id:{dbx_path.lower()}",
                shared=False,
            )

        def fake_move(src: str, dst: str, **kwargs: Any) -> FileMetadata:
            moved_pairs.append((src.lower(), dst.lower()))
            h, st = content_hash_with_stat(str(moved_dst))
            return _file_md(dst, "rev_moved", st.st_size if st else 0, h or "")

        def fake_remove(dbx_path: str, **kwargs: Any) -> DeletedMetadata:
            removed_paths.append(dbx_path.lower())
            return DeletedMetadata(
                name=os.path.basename(dbx_path),
                path_lower=dbx_path.lower(),
                path_display=dbx_path,
            )

        # Seed index entries for moved/deleted items so move/delete apply cleanly.
        m.sync.update_index_from_dbx_metadata(
            FolderMetadata(
                name="dir_00",
                path_lower="/dir_00",
                path_display="/dir_00",
                id="id:dir_00",
                shared=False,
            )
        )
        m.sync.update_index_from_dbx_metadata(
            _file_md("/dir_00/file_01.txt", "rev_01", 10, "old_hash_01")
        )
        file_02_md = _file_md("/dir_00/file_02.txt", "rev_02", 10, "old_hash_02")
        m.sync.update_index_from_dbx_metadata(file_02_md)

        def fake_get_metadata(dbx_path: str, **kwargs: Any) -> FileMetadata | None:
            if dbx_path.lower() == "/dir_00/file_02.txt":
                return file_02_md
            return None

        with (
            patch.object(m.client, "upload", side_effect=fake_upload),
            patch.object(m.client, "make_dir", side_effect=fake_make_dir),
            patch.object(m.client, "move", side_effect=fake_move),
            patch.object(m.client, "remove", side_effect=fake_remove),
            patch.object(m.client, "get_metadata", side_effect=fake_get_metadata),
        ):
            results = m.sync.apply_local_changes(sync_events)

        assert all(r.status is SyncStatus.Done for r in results)
        assert "/new_subdir" in created_dirs
        assert "/new_subdir/created.txt" in uploaded_paths
        assert "/dir_00/file_00.txt" in uploaded_paths
        assert ("/dir_00/file_01.txt", "/dir_00/renamed.txt") in moved_pairs
        assert "/dir_00/file_02.txt" in removed_paths
    finally:
        observer.stop()
        observer.join(timeout=5.0)


def _seed_indexed_file(m: Maestral, path: Path, dbx_path: str, rev: str, synced_at: float) -> None:
    os.utime(path, (synced_at, synced_at))
    content_hash, st = content_hash_with_stat(str(path))
    assert content_hash is not None and st is not None
    with m.sync._database_access():
        m.sync._index_table.save(
            IndexEntry(
                dbx_path_lower=dbx_path.lower(),
                dbx_path_cased=dbx_path,
                dbx_id=f"id:{rev}",
                item_type=ItemType.File,
                last_sync=synced_at,
                rev=rev,
                content_hash=content_hash,
            )
        )
        m.sync._hash_table.save(
            HashCacheEntry(
                inode=st.st_ino,
                local_path=str(path),
                hash_str=content_hash,
                mtime=st.st_mtime,
                device=st.st_dev,
                size=st.st_size,
                mtime_ns=st.st_mtime_ns,
                ctime_ns=st.st_ctime_ns,
            )
        )


def test_events_lost_triggers_safe_reconciliation_without_clearing_index(
    m: Maestral, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    dbx = tmp_path / "Dropbox"
    dbx.mkdir()
    m.sync.dropbox_path = str(dbx)

    old_ts = time.time() - 10.0
    unchanged = dbx / "unchanged.txt"
    modified = dbx / "modified.txt"
    deleted = dbx / "deleted.txt"
    unchanged.write_text("keep me\n", encoding="utf-8")
    modified.write_text("before overflow\n", encoding="utf-8")
    deleted.write_text("to be deleted\n", encoding="utf-8")

    _seed_indexed_file(m, unchanged, "/unchanged.txt", "rev_keep", old_ts)
    _seed_indexed_file(m, modified, "/modified.txt", "rev_mod", old_ts)
    _seed_indexed_file(m, deleted, "/deleted.txt", "rev_del", old_ts)
    m.sync.local_cursor = old_ts

    # Enable handler without running an observer so mutations below simulate lost events.
    m.sync.fs_events.enable()
    modified.write_text("after overflow\n", encoding="utf-8")
    deleted.unlink()
    created = dbx / "created.txt"
    created.write_text("created during overflow\n", encoding="utf-8")

    # Verify EventsLostEvent passes watchdog's EventEmitter filter and reaches on_any_event.
    events_lost_cls = getattr(watchdog_events, "EventsLostEvent", None)
    if events_lost_cls is not None:
        lost_event = events_lost_cls(str(dbx), is_directory=True)
        event_filter = m.sync.fs_events.observer_event_filter()
        assert any(isinstance(lost_event, cls) for cls in event_filter)
        m.sync.fs_events.dispatch(lost_event)
    else:
        m.sync.fs_events.mark_events_lost()

    assert m.sync.fs_events.events_lost is True
    assert m.sync.wait_for_local_changes(timeout=1.0) is True

    applied: list[Any] = []

    def capture_apply(events: Any) -> list[Any]:
        applied.extend(events)
        return []

    caplog.set_level(logging.WARNING)
    with patch.object(m.sync, "apply_local_changes", side_effect=capture_apply):
        m.sync.upload_sync_cycle()

    assert any("dropped events" in rec.getMessage() for rec in caplog.records)
    assert m.sync.fs_events.events_lost is False

    # Index must remain intact (unchanged entry preserved, never cleared).
    kept_entry = m.sync.get_index_entry("/unchanged.txt")
    assert kept_entry is not None
    assert kept_entry.rev == "rev_keep"

    applied_by_path = {e.dbx_path_lower: e.change_type for e in applied}
    assert applied_by_path == {
        "/created.txt": ChangeType.Added,
        "/modified.txt": ChangeType.Modified,
        "/deleted.txt": ChangeType.Removed,
    }


def test_events_lost_during_reconciliation_or_batch_preserves_cursor_for_followup(
    m: Maestral, tmp_path: Path
) -> None:
    dbx = tmp_path / "Dropbox"
    dbx.mkdir()
    m.sync.dropbox_path = str(dbx)
    m.sync.fs_events.enable()

    initial_cursor = time.time() - 20.0
    m.sync.local_cursor = initial_cursor

    # 1) Loss occurring DURING reconciliation must keep events_lost armed and not advance cursor.
    m.sync.fs_events.mark_events_lost()
    orig_scan = m.sync._get_local_changes_while_inactive

    def scan_with_mid_overflow(*args: Any, **kwargs: Any) -> Any:
        result = orig_scan(*args, **kwargs)
        m.sync.fs_events.mark_events_lost()
        return result

    with (
        patch.object(m.sync, "_get_local_changes_while_inactive", side_effect=scan_with_mid_overflow),
        patch.object(m.sync, "apply_local_changes", return_value=[]),
    ):
        m.sync.upload_sync_cycle()

    assert m.sync.fs_events.events_lost is True
    assert m.sync.local_cursor == initial_cursor
    assert m.sync.wait_for_local_changes(timeout=0.5) is True

    # Clear for part 2.
    assert m.sync.fs_events.consume_events_lost() is True

    # 2) Loss occurring DURING list_local_changes() must also keep local_cursor unadvanced.
    f = dbx / "edit.txt"
    f.write_text("v1\n", encoding="utf-8")
    m.sync.fs_events.queue_event(FileCreatedEvent(str(f)))

    orig_clean = m.sync._clean_local_events

    def clean_with_overflow(events: Any) -> Any:
        m.sync.fs_events.mark_events_lost()
        return orig_clean(events)

    with (
        patch.object(m.sync, "_clean_local_events", side_effect=clean_with_overflow),
        patch.object(m.sync, "apply_local_changes", return_value=[]),
    ):
        m.sync.upload_sync_cycle()

    assert m.sync.fs_events.events_lost is True
    assert m.sync.local_cursor == initial_cursor
    assert m.sync.wait_for_local_changes(timeout=0.5) is True
