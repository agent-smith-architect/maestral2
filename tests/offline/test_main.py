from pathlib import Path
from unittest.mock import Mock, PropertyMock, patch

import pytest

import maestral.main
from maestral.exceptions import NotLinkedError
from maestral.main import Maestral


def _mock_response(status_code: int = 200, payload: list[dict[str, str]] | None = None) -> Mock:
    resp = Mock()
    resp.status_code = status_code
    resp.json.return_value = payload if payload is not None else []
    resp.raise_for_status.return_value = None
    return resp


def test_check_for_updates(m: Maestral, monkeypatch: pytest.MonkeyPatch) -> None:
    releases_payload = [
        {"tag_name": "v2.1.0", "body": "New features"},
        {"tag_name": "v2.0.0", "body": "Initial maestral2 release"},
    ]
    monkeypatch.setattr(
        maestral.main.requests,
        "get",
        Mock(return_value=_mock_response(200, releases_payload)),
    )

    # No update offered when already on latest release
    monkeypatch.setattr(maestral.main, "__version__", "2.1.0")
    update_res = m.check_for_updates()
    assert update_res.latest_release == "2.1.0"
    assert not update_res.update_available
    assert update_res.release_notes == ""

    # Update offered from previous release
    monkeypatch.setattr(maestral.main, "__version__", "2.0.0")
    update_res = m.check_for_updates()
    assert update_res.latest_release == "2.1.0"
    assert update_res.update_available
    assert "v2.1.0" in update_res.release_notes

    # Update offered when current version is older than all published releases
    monkeypatch.setattr(maestral.main, "__version__", "1.9.6")
    update_res = m.check_for_updates()
    assert update_res.latest_release == "2.1.0"
    assert update_res.update_available
    assert "v2.0.0" in update_res.release_notes


def test_check_for_updates_empty_or_404(m: Maestral, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(maestral.main, "__version__", "2.0.0")

    monkeypatch.setattr(
        maestral.main.requests,
        "get",
        Mock(return_value=_mock_response(200, [])),
    )
    update_res = m.check_for_updates()
    assert not update_res.update_available
    assert update_res.latest_release == "2.0.0"
    assert update_res.release_notes == ""

    monkeypatch.setattr(
        maestral.main.requests,
        "get",
        Mock(return_value=_mock_response(404)),
    )
    update_res = m.check_for_updates()
    assert not update_res.update_available
    assert update_res.latest_release == "2.0.0"
    assert update_res.release_notes == ""


def test_not_linked_error(m: Maestral) -> None:
    with pytest.raises(NotLinkedError):
        m.get_metadata("/test")


def test_status_summary_uses_cached_connection_and_counts(m: Maestral, tmp_path: Path) -> None:
    m.set_conf("auth", "account_id", "configured-account")
    m.sync.dropbox_path = str(tmp_path)
    with (
        patch.object(type(m), "paused", new_callable=PropertyMock, return_value=False) as paused,
        patch.object(
            type(m.client), "linked", new_callable=PropertyMock, side_effect=AssertionError("status read credentials")
        ),
        patch.object(
            type(m.sync),
            "sync_errors",
            new_callable=PropertyMock,
            side_effect=AssertionError("status loaded the error list"),
        ),
        patch.object(m.sync, "sync_error_count", return_value=3),
    ):
        for connected in (False, True):
            with patch.object(m.manager, "connected", connected):
                result = m.get_status_summary()
            assert result["connected"] is connected
            assert result["paused"] is False
            assert result["issue_count"] == 3
            assert result["can_toggle"] is True
            assert result["folder"] == str(tmp_path)
        with (
            patch.object(m.manager, "connected", True),
            patch.object(m._log_handler_info_cache, "get_last_message", return_value=maestral.main.PAUSED),
        ):
            assert m.get_status_summary()["status"] == maestral.main.SYNCING
        paused.return_value = True
        assert m.get_status_summary()["status"] == maestral.main.PAUSED


def test_activity_limit_keeps_active_transfers_visible(m: Maestral) -> None:
    from maestral.models import ChangeType, ItemType, SyncDirection, SyncEvent, SyncStatus

    for i in range(5):
        path = f"/file-{i}"
        m.sync.activity.add(
            SyncEvent(
                direction=SyncDirection.Up,
                item_type=ItemType.File,
                dbx_path=path,
                dbx_path_lower=path,
                local_path=path,
                change_type=ChangeType.Added,
                sync_time=1.0,
                status=SyncStatus.Queued,
                size=10,
                completed=0,
            )
        )

    # Simulate a worker picking an item outside the visible portion of the set.
    with patch.object(m, "_check_linked"):
        events = m.get_activity(limit=None)
        starting, active = events[-2:]
        starting.status = active.status = SyncStatus.Syncing
        active.completed = 5
        assert m.get_activity(limit=1) == [active]
        assert m.get_activity(limit=2) == [active, starting]
        assert set(m.get_activity(limit=None)) == set(events)
        assert m.get_activity(limit=0) == []


def test_history_uses_sync_time_for_order_display_and_expiry(m: Maestral, tmp_path: Path) -> None:
    from time import time

    from maestral.models import ChangeType, ItemType, SyncDirection, SyncEvent, SyncStatus

    m.set_conf("auth", "account_id", "configured")
    m.set_conf("sync", "keep_history", 7 * 86400)
    now = time()
    # The archive was queued before "previous" but completed last.
    for name, completed, modified in (
        ("expired", now - 10 * 86400, now + 86400),
        ("previous", now - 60, now - 120),
        ("archive", now, now - 365 * 86400),
    ):
        event = SyncEvent(
            direction=SyncDirection.Down,
            item_type=ItemType.File,
            dbx_path=f"/{name}",
            dbx_path_lower=f"/{name}",
            local_path=str(tmp_path / name),
            change_type=ChangeType.Added,
            sync_time=completed - (120 if name == "archive" else 1),
            change_time=modified,
            status=SyncStatus.Queued,
            size=1,
            completed=0,
        )
        with (
            patch.object(m.sync, "_on_remote_file", return_value=SyncStatus.Done),
            patch("maestral.sync.time.time", return_value=completed),
        ):
            m.sync._create_local_entry(event)

    assert [e.dbx_path for e in m.sync.get_history(limit=2)] == ["/previous", "/archive"]
    latest = m.get_status_summary(include_details=True)["recent"][0]
    assert latest["path"] == "/archive" and latest["time"] == now
    m.sync._clean_history()
    history = m.sync.get_history()
    assert [e.dbx_path for e in history] == ["/previous", "/archive"]
    assert history[-1].change_time == now - 365 * 86400


def test_recent_changes_and_issues_are_bounded_and_keyring_free(m: Maestral, tmp_path: Path) -> None:
    from maestral.models import ChangeType, ItemType, SyncDirection, SyncErrorEntry, SyncEvent, SyncStatus

    m.set_conf("auth", "account_id", "configured")
    m.sync.dropbox_path = str(tmp_path)
    m.set_state("account", "usage", "50% of 2 GB used")
    for i in range(7):
        path = f"/change-{i}"
        m.sync._history_table.save(
            SyncEvent(
                direction=SyncDirection.Down,
                item_type=ItemType.File,
                dbx_path=path,
                dbx_path_lower=path,
                local_path=str(tmp_path / path[1:]),
                change_type=ChangeType.Added,
                sync_time=1234.0,
                status=SyncStatus.Done,
                size=1,
                completed=1,
            )
        )
        m.sync._sync_errors_table.save(
            SyncErrorEntry(
                direction=SyncDirection.Up,
                dbx_path=path,
                dbx_path_lower=path,
                local_path=str(tmp_path / path[1:]),
                title="Could not upload",
                message="Try again.",
            )
        )

    with (
        patch.object(type(m.client), "linked", new_callable=PropertyMock, side_effect=AssertionError("keyring")),
        patch.object(m.sync._history_table, "select", side_effect=AssertionError("unbounded query")),
    ):
        assert "recent" not in m.get_status_summary()
        state = m.get_status_summary(include_details=True)
        assert state["usage"] == "50% of 2 GB used"
        assert state["issue_count"] == 7 and not state["idle"]
        assert len(state["issues"]) == 5
        assert [e["path"] for e in state["recent"]] == [f"/change-{i}" for i in range(6, 1, -1)]
        assert [e.dbx_path for e in m.sync.get_history(limit=2)] == ["/change-5", "/change-6"]
        assert [e.dbx_path for e in m.sync.get_history("/change-0", limit=1)] == ["/change-0"]
    assert len(m.sync.get_history()) == 7


def test_foreground_setup_is_not_a_user_pause(tmp_path: Path) -> None:
    m = Maestral("foreground-test", awaiting_startup=True)
    try:
        m.set_conf("auth", "account_id", "configured")
        m.sync.dropbox_path = str(tmp_path)
        with patch.object(type(m.client), "linked", new_callable=PropertyMock) as linked:
            state = m.get_status_summary(include_details=True)
            assert state["starting"] and not state["paused"] and not state["idle"]
            assert not state["can_toggle"]
            assert m.status == state["status"] == maestral.main.STARTING
            linked.assert_not_called()

            # Before setup, even a zero-timeout poll must not query a stopped
            # manager. After launch the manager owns the preflight result.
            linked.return_value = True
            with (
                patch.object(m.manager, "start"),
                patch.object(m.manager, "wait_for_startup_preflight", return_value=True) as preflight,
            ):
                assert not m.wait_for_startup_preflight(timeout=0)
                preflight.assert_not_called()
                m.start_sync()
                assert m.wait_for_startup_preflight(timeout=5)
                preflight.assert_called_once_with(timeout=5)

        m.stop_sync()
        state = m.get_status_summary()
        assert state["paused"] and not state["starting"]
        assert state["status"] == maestral.main.PAUSED
        assert state["can_toggle"]
    finally:
        m.close()


def test_failed_foreground_setup_releases_waiters() -> None:
    m = Maestral("failed-setup", awaiting_startup=True)
    try:
        with pytest.raises(NotLinkedError):
            m.start_sync()
        assert not m.get_status_summary()["starting"]
        assert not m.wait_for_startup_preflight(timeout=0)
    finally:
        m.close()


def test_complete_startup_sync_respects_early_pause(tmp_path: Path) -> None:
    m = Maestral("early-pause-test", awaiting_startup=True)
    try:
        m.set_conf("auth", "account_id", "configured")
        m.sync.dropbox_path = str(tmp_path)
        m.stop_sync()
        with (
            patch.object(type(m.client), "linked", new_callable=PropertyMock, return_value=True),
            patch.object(m.manager, "start") as start,
        ):
            assert m.complete_startup_sync() is False
            start.assert_not_called()
        summary = m.get_status_summary()
        assert summary["paused"] and not summary["starting"]
        assert summary["status"] == maestral.main.PAUSED
    finally:
        m.close()


def test_explicit_sync_status_prevents_idle_flicker_while_sibling_worker_active(
    m: Maestral, tmp_path: Path
) -> None:
    """Explicit worker status prevents one worker's IDLE log from masking another active worker."""
    m.set_conf("auth", "account_id", "configured")
    m.sync.dropbox_path = str(tmp_path)
    m.manager.running.set()
    m.manager.autostart.set()
    m._logger.info(maestral.main.IDLE)

    with (
        patch.object(m.manager, "connected", True),
        patch.object(type(m), "connected", new_callable=PropertyMock, return_value=True),
    ):
        assert m.status == maestral.main.IDLE
        assert m.get_status_summary()["idle"] is True

        with m.manager.sync_status.active("download"):
            # Even if the last INFO log line was IDLE from the upload thread,
            # status and summary must reflect active syncing.
            assert m.status == maestral.main.SYNCING
            summary = m.get_status_summary()
            assert summary["status"] == maestral.main.SYNCING
            assert summary["idle"] is False

        assert m.status == maestral.main.IDLE
        assert m.get_status_summary()["idle"] is True

        # A stray INFO/WARNING message (e.g. Dropbox wait) must NOT stick status
        # when startup completed and no worker or transfer is active.
        m.manager.startup_completed.set()
        m._logger.info("Dropbox requested a 1-second wait")
        assert m.status == maestral.main.IDLE
        assert m.get_status_summary()["idle"] is True
        assert m.get_status_summary()["status"] == maestral.main.IDLE


def test_pausing_status_while_sync_busy_does_not_report_syncing(
    m: Maestral, tmp_path: Path
) -> None:
    m.set_conf("auth", "account_id", "configured")
    m.sync.dropbox_path = str(tmp_path)
    with patch.object(m.manager, "stop"):
        m.stop_sync()
    m.manager.autostart.clear()
    with (
        patch.object(m.sync, "busy", return_value=True),
        patch.object(m.manager, "connected", True),
        patch.object(
            m._log_handler_info_cache,
            "get_last_message",
            return_value=maestral.main.PAUSED,
        ),
    ):
        assert m.pausing is True
        assert m.paused is False
        assert m.status == maestral.main.PAUSING
        summary = m.get_status_summary()
        assert summary["status"] == maestral.main.PAUSING
        assert summary["pausing"] is True
        assert summary["paused"] is False
        assert summary["can_toggle"] is False


def test_pausing_is_false_during_path_root_migration(
    m: Maestral, tmp_path: Path
) -> None:
    m.set_conf("auth", "account_id", "configured")
    m.sync.dropbox_path = str(tmp_path)
    m.manager.autostart.clear()
    m._logger.info("Migrating team folder...")

    # Migration clears autostart and holds sync_lock without a user pause.
    with (
        patch.object(m.sync, "busy", return_value=True),
        patch.object(m.manager, "connected", True),
    ):
        assert m.pausing is False
        summary = m.get_status_summary()
        assert summary["pausing"] is False
        assert summary["status"] == "Migrating team folder..."

        # Even if stop_sync() ran, an active migration still suppresses PAUSING.
        m.manager._migration_active = True
        try:
            with patch.object(m.manager, "stop"):
                m.stop_sync()
            assert m.pausing is False
            summary = m.get_status_summary()
            assert summary["pausing"] is False
            assert summary["status"] == "Migrating team folder..."
        finally:
            m.manager._migration_active = False


def test_pausing_is_false_during_move_dropbox_directory(
    m: Maestral, tmp_path: Path
) -> None:
    old_dir = tmp_path / "Dropbox"
    old_dir.mkdir()
    new_dir = tmp_path / "DropboxMoved"
    m.set_conf("auth", "account_id", "configured")
    m.sync.dropbox_path = str(old_dir)

    observed: list[tuple[bool, str]] = []
    orig_rename = maestral.main.rename_noreplace

    def _spy_rename(src: str, dst: str) -> None:
        # Probe from a second thread because RLock is re-entrant on the caller thread.
        import threading

        def _probe() -> None:
            summary = m.get_status_summary()
            observed.append((summary["pausing"], summary["status"]))

        t = threading.Thread(target=_probe)
        t.start()
        t.join(timeout=3)
        orig_rename(src, dst)

    with (
        patch.object(m, "_check_linked"),
        patch.object(m.manager, "connected", True),
        patch("maestral.main.rename_noreplace", side_effect=_spy_rename),
    ):
        m.move_dropbox_directory(str(new_dir))

    assert observed == [(False, "Moving Dropbox folder...")]
    assert m._moving_dropbox_dir is False


def test_unlinked_daemon_reports_actionable_status(m: Maestral) -> None:
    assert m.status == maestral.main.UNLINKED
    summary = m.get_status_summary()
    assert summary["configured"] is False
    assert summary["status"] == maestral.main.UNLINKED
    assert summary["paused"] is False
    assert summary["connected"] is False
    assert summary["can_toggle"] is False


def test_history_case_insensitive_and_subtree_matching(m: Maestral, tmp_path: Path) -> None:
    from maestral.models import ChangeType, ItemType, SyncDirection, SyncEvent, SyncStatus

    for idx, path in enumerate(
        (
            "/Projects",
            "/Projects/Report.txt",
            "/Projects/Sub/Notes.md",
            "/Projects2/Other.txt",
        )
    ):
        m.sync._history_table.save(
            SyncEvent(
                direction=SyncDirection.Up,
                item_type=ItemType.Folder if idx == 0 else ItemType.File,
                dbx_path=path,
                dbx_path_lower=path.lower(),
                local_path=str(tmp_path / path.lstrip("/")),
                change_type=ChangeType.Added,
                sync_time=100.0 + idx,
                status=SyncStatus.Done,
                size=1,
                completed=1,
            )
        )

    assert [e.dbx_path for e in m.sync.get_history("/projects/report.txt")] == [
        "/Projects/Report.txt"
    ]
    assert [e.dbx_path for e in m.sync.get_history("/PROJECTS/")] == [
        "/Projects",
        "/Projects/Report.txt",
        "/Projects/Sub/Notes.md",
    ]
    assert [e.dbx_path for e in m.sync.get_history("projects/sub")] == [
        "/Projects/Sub/Notes.md"
    ]
    assert len(m.sync.get_history("/")) == 4


def test_parallel_worker_counts_clamped_to_at_least_one(m: Maestral) -> None:
    from maestral.sync import SyncEngine, do_parallel

    m.set_conf("app", "max_parallel_uploads", 0)
    m.set_conf("app", "max_parallel_downloads", -3)
    engine = SyncEngine(m.client)
    try:
        assert engine._max_parallel_uploads == 1
        assert engine._parallel_up_semaphore._value == 1
        assert engine._parallel_down_semaphore._value == 1
    finally:
        engine.close()

    assert sorted(do_parallel(lambda x: x * 2, [1, 2, 3], max_workers=0)) == [2, 4, 6]
    assert sorted(do_parallel(lambda x: x * 2, [1, 2], max_workers=-2)) == [2, 4]
