from __future__ import annotations

import logging
import queue
from pathlib import Path
from unittest import mock

import pytest
from watchdog.events import FileCreatedEvent, FileModifiedEvent

from maestral.constants import IDLE, SYNCING
from maestral.main import Maestral
from maestral.models import IndexEntry, ItemType


def test_ignored_files_are_filtered_before_hashing_but_indexed_files_still_sync(
    m: Maestral, tmp_path: Path
) -> None:
    """P2-4: mignored/excluded files must not be hashed; indexed paths still convert."""
    m.sync.dropbox_path = str(tmp_path)
    (tmp_path / ".mignore").write_text("*.log\n", encoding="utf-8")
    m.sync.load_mignore_file()

    ignored_file = tmp_path / "busy.log"
    ignored_file.write_text("gigabytes of logs", encoding="utf-8")

    indexed_ignored = tmp_path / "tracked.log"
    indexed_ignored.write_text("already tracked", encoding="utf-8")
    with m.sync._database_access():
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/tracked.log",
                dbx_path_lower="/tracked.log",
                dbx_id="id:tracked",
                item_type=ItemType.File,
                rev="0123456789abcdef",
                content_hash="a" * 64,
                last_sync=1.0,
            )
        )

    with mock.patch.object(
        m.sync, "get_local_hash", wraps=m.sync.get_local_hash
    ) as hash_spy:
        events = m.sync._sync_events_from_fs_events(
            [
                FileModifiedEvent(str(ignored_file)),
                FileModifiedEvent(str(indexed_ignored)),
            ]
        )

    assert [e.dbx_path_lower for e in events] == ["/tracked.log"]
    hashed_paths = [str(call.args[0]) for call in hash_spy.call_args_list]
    assert str(ignored_file) not in hashed_paths
    assert str(indexed_ignored) in hashed_paths


def test_list_local_changes_honors_hard_wall_clock_batch_limit(
    m: Maestral, tmp_path: Path
) -> None:
    """P3: continuous events <1s apart stop batching at max_batch_wait."""
    m.sync.dropbox_path = str(tmp_path)
    f = tmp_path / "chatty.txt"
    f.write_text("x", encoding="utf-8")

    fake_now = [0.0]

    def fake_monotonic() -> float:
        return fake_now[0]

    def fake_get(timeout: float | None = None):
        # Advance clock by 0.5s (< 1s delay) on each event; without hard cap this would
        # loop until max_batch_size (1000).
        fake_now[0] += 0.5
        if fake_now[0] > 50.0:
            raise queue.Empty
        return FileModifiedEvent(str(f))

    with (
        mock.patch("maestral.sync.time.monotonic", side_effect=fake_monotonic),
        mock.patch.object(
            m.sync.fs_events.local_file_event_queue, "get", side_effect=fake_get
        ),
        mock.patch.object(
            m.sync.fs_events.local_file_event_queue, "empty", return_value=True
        ),
    ):
        sync_events, _ = m.sync.list_local_changes(
            delay=1.0, max_batch_size=1000, max_batch_wait=3.0
        )

    assert fake_now[0] <= 4.0
    assert len(sync_events) == 1


def test_quiet_empty_upload_cycles_skip_logs_gc_and_throttle_cursor_saves(
    m: Maestral, tmp_path: Path, caplog
) -> None:
    """Empty filtered cycles skip Syncing/Up to date logs, gc.collect, and frequent state saves."""
    import time

    m.sync.dropbox_path = str(tmp_path)
    (tmp_path / ".mignore").write_text("*.tmp\n", encoding="utf-8")
    m.sync.load_mignore_file()
    ignored = tmp_path / "scratch.tmp"
    ignored.write_text("noise", encoding="utf-8")

    # Prime recent cursor save timestamp.
    m.sync._last_cursor_save_mono = time.monotonic()

    m.sync.fs_events.enable()
    m.sync.fs_events.queue_event(FileCreatedEvent(str(ignored)))

    orig_list = m.sync.list_local_changes
    with (
        caplog.at_level(logging.INFO, logger=m.sync._logger.name),
        mock.patch.object(
            m.sync,
            "list_local_changes",
            side_effect=lambda: orig_list(delay=0.02, max_batch_wait=0.2),
        ),
        mock.patch("maestral.sync.gc.collect") as gc_spy,
        mock.patch.object(m.sync._state, "save", wraps=m.sync._state.save) as save_spy,
    ):
        did_work = m.sync.upload_sync_cycle()
        assert did_work is False
        assert gc_spy.call_count == 0
        assert save_spy.call_count == 0
        assert not any(
            r.getMessage() in (SYNCING, IDLE) for r in caplog.records
        )

        # Once >=60s elapsed, an empty cycle persists lastsync once.
        m.sync._last_cursor_save_mono = time.monotonic() - 65.0
        m.sync.fs_events.queue_event(FileCreatedEvent(str(ignored)))
        did_work2 = m.sync.upload_sync_cycle()
        assert did_work2 is False
        assert save_spy.call_count == 1
        assert gc_spy.call_count == 0


def test_download_sync_cycle_uses_single_state_save_outside_initial_indexing(
    m: Maestral, tmp_path: Path
) -> None:
    """Non-indexing single-page download cycle persists maestral.state once, not 4 times."""
    m.sync.dropbox_path = str(tmp_path)
    m.sync._state.set_many(
        [
            ("sync", "cursor", "cursor-1"),
            ("sync", "did_finish_indexing", True),
            ("sync", "indexing_counter", 0),
        ]
    )

    with (
        mock.patch.object(
            m.sync, "list_remote_changes_iterator", return_value=iter([([], "cursor-2")])
        ),
        mock.patch.object(m.sync, "apply_remote_changes", return_value=[]),
        mock.patch.object(m.sync._state, "save", wraps=m.sync._state.save) as save_spy,
        mock.patch("maestral.sync.gc.collect") as collect,
    ):
        m.sync.download_sync_cycle()

    collect.assert_not_called()
    assert save_spy.call_count == 1
    assert m.sync.remote_cursor == "cursor-2"


def test_connection_monitor_slows_to_60s_while_healthy_and_10s_when_disconnected(
    m: Maestral,
) -> None:
    mgr = m.manager
    waits: list[float] = []

    def fake_wait(timeout: float) -> bool:
        waits.append(timeout)
        if len(waits) >= 2:
            mgr._connection_helper_running = False
        return False

    mgr._connection_helper_running = True
    mgr.running.set()
    mgr.connected = True
    checks = iter([True, False])

    with (
        mock.patch("maestral.manager.check_connection", side_effect=lambda _: next(checks)),
        mock.patch.object(mgr._connection_helper_wake, "wait", side_effect=fake_wait),
    ):
        mgr.connection_monitor()

    assert waits == [60, 10]


def test_disconnect_wakes_connection_monitor_immediately_from_60s_wait(
    m: Maestral,
) -> None:
    """Blocker 3: _stop_internal(set_autostart=True) wakes connection_monitor immediately."""
    mgr = m.manager
    mgr.running.set()
    mgr.connected = True
    mgr._connection_helper_wake.clear()

    mgr._stop_internal(set_autostart=True, log_paused=False, always_cancel=False)

    assert mgr._connection_helper_wake.is_set()
    assert mgr.autostart.is_set()
    assert not mgr.running.is_set()

    # After waking early on disconnect, connection_monitor paces by connection_check_interval
    # via _connection_helper_stop.wait so 5xx failures cannot spin restart loops.
    stop_waits: list[float] = []

    def fake_wake_wait(timeout: float) -> bool:
        return True

    def fake_stop_wait(timeout: float) -> bool:
        stop_waits.append(timeout)
        mgr._connection_helper_running = False
        return False

    mgr._connection_helper_running = True
    mgr._connection_helper_stop.clear()
    with (
        mock.patch("maestral.manager.check_connection", return_value=True),
        mock.patch.object(mgr, "start"),
        mock.patch.object(mgr._connection_helper_wake, "wait", side_effect=fake_wake_wait),
        mock.patch.object(mgr._connection_helper_stop, "wait", side_effect=fake_stop_wait),
    ):
        mgr.connection_monitor()

    assert stop_waits == [mgr.connection_check_interval]


def test_empty_upload_sync_cycle_does_not_activate_sync_status(
    m: Maestral, tmp_path: Path
) -> None:
    """Opus r3 nit: empty upload cycles never invoke on_work_start / mark SYNCING."""
    m.sync.dropbox_path = str(tmp_path)
    activated = False

    from contextlib import contextmanager

    @contextmanager
    def mark_active():
        nonlocal activated
        activated = True
        yield

    with mock.patch.object(m.sync, "list_local_changes", return_value=([], 123.0)):
        did_work = m.sync.upload_sync_cycle(on_work_start=mark_active)

    assert did_work is False
    assert activated is False


@pytest.mark.parametrize("count", [1, 100])
def test_only_large_sync_batches_force_collection(
    m: Maestral, tmp_path: Path, count: int
) -> None:
    sync = m.sync
    sync.dropbox_path = str(tmp_path)
    sync._state.set_many(
        [("sync", "cursor", "current"), ("sync", "did_finish_indexing", True)]
    )
    sync.fs_events.enable()
    for i in range(count):
        path = tmp_path / f"sample{i}"
        path.write_text("contents")
        sync.fs_events.queue_event(FileModifiedEvent(str(path)))

    list_local = sync.list_local_changes
    with (
        mock.patch.object(
            sync, "list_local_changes", side_effect=lambda: list_local(max_batch_size=count)
        ),
        mock.patch.object(sync, "apply_local_changes") as upload,
        mock.patch.object(sync, "notify_user"),
        mock.patch("maestral.sync.gc.collect") as collect,
    ):
        assert sync.upload_sync_cycle()
        changes = upload.call_args.args[0]
        assert len(changes) == count
        assert collect.called == (count == 100)
        collect.reset_mock()

        with (
            mock.patch.object(
                sync, "list_remote_changes_iterator", return_value=iter([(changes, "next")])
            ),
            mock.patch.object(sync, "apply_remote_changes", return_value=[]),
        ):
            sync.download_sync_cycle()
        assert collect.called == (count == 100)
        assert sync.remote_cursor == "next"
