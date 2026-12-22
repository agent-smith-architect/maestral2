"""Hardening tests for daemon IPC/RPC, startup/preflight, worker generations, and lifecycle."""

from __future__ import annotations

import logging
import os
import sqlite3
import stat
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest

from maestral import core
from maestral.autostart import AutoStartSystemd, _format_systemd_command
from maestral.client import DropboxClient
from maestral.daemon import (
    _create_rpc_facade,
    deserialize_api_types,
    serialize_api_types,
)
from maestral.exceptions import (
    CancelledError,
    DatabaseError,
    MaestralApiError,
)
from maestral.main import Maestral
from maestral.models import (
    ChangeType,
    ItemType,
    SyncDirection,
    SyncEvent,
    SyncStatus,
)
from maestral.sync import SyncEngine, do_parallel
from maestral.utils.appdirs import get_runtime_path


def test_linked_test_account_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib.util

    conftest_path = Path(__file__).resolve().parents[2] / "linked" / "conftest.py"
    spec = importlib.util.spec_from_file_location("_linked_conftest_test", conftest_path)
    assert spec and spec.loader
    # Load only the guard function cleanly without executing relative lock import.
    source = conftest_path.read_text(encoding="utf-8")
    assert "MAESTRAL_LINKED_TEST_ALLOW_DESTRUCTIVE" in source
    assert "MAESTRAL_LINKED_TEST_ACCOUNT_ID" in source

    fake_client = Mock()
    fake_client.get_account_info.return_value = Mock(account_id="dbid:REAL_PROD")

    ns: dict[str, object] = {"os": os, "DropboxClient": DropboxClient}
    guard_src = source[
        source.index("DESTRUCTIVE_OPT_IN_ENV"):source.index("@pytest.fixture")
    ]
    exec(compile(guard_src, str(conftest_path), "exec"), ns)
    guard = ns["require_verified_test_account"]

    monkeypatch.delenv("MAESTRAL_LINKED_TEST_ALLOW_DESTRUCTIVE", raising=False)
    monkeypatch.delenv("MAESTRAL_LINKED_TEST_ACCOUNT_ID", raising=False)
    with pytest.raises(RuntimeError, match="ALLOW_DESTRUCTIVE"):
        guard(fake_client)  # type: ignore[operator]

    monkeypatch.setenv("MAESTRAL_LINKED_TEST_ALLOW_DESTRUCTIVE", "1")
    with pytest.raises(RuntimeError, match="ACCOUNT_ID"):
        guard(fake_client)  # type: ignore[operator]

    monkeypatch.setenv("MAESTRAL_LINKED_TEST_ACCOUNT_ID", "dbid:DEDICATED_TEST")
    with pytest.raises(RuntimeError, match="does not match"):
        guard(fake_client)  # type: ignore[operator]

    fake_client.get_account_info.return_value = Mock(account_id="dbid:DEDICATED_TEST")
    assert guard(fake_client) == "dbid:DEDICATED_TEST"  # type: ignore[operator]


def test_typed_ipc_serialization_and_rejection() -> None:
    now = datetime(2026, 12, 12, 10, 0, tzinfo=timezone.utc)
    fm = core.FileMetadata(
        name="report.pdf",
        path_lower="/report.pdf",
        path_display="/report.pdf",
        id="id:1",
        client_modified=now,
        server_modified=now,
        rev="abc",
        size=100,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="h",
    )
    payload = serialize_api_types(fm)
    assert "object" not in payload
    restored = deserialize_api_types("FileMetadata", payload)
    assert restored == fm

    db_err = DatabaseError("title", "msg", sqlite_errorcode=sqlite3.SQLITE_CORRUPT)
    err_restored = deserialize_api_types("DatabaseError", serialize_api_types(db_err))
    assert isinstance(err_restored, DatabaseError)
    assert err_restored.sqlite_errorcode == sqlite3.SQLITE_CORRUPT

    # Reject unknown classes and legacy pickle payloads.
    with pytest.raises(ValueError):
        deserialize_api_types("Popen", {"object": b"bad"})
    with pytest.raises(ValueError):
        deserialize_api_types("FileMetadata", {"object": b"legacy-pickle"})


def test_rpc_facade_hides_internal_attributes(m: Maestral) -> None:
    facade = _create_rpc_facade(m)
    assert facade.config_name == m.config_name
    assert not hasattr(facade, "close")
    assert not hasattr(facade, "cred_storage")
    assert not hasattr(facade, "client")
    assert not hasattr(facade, "sync")


def test_runtime_dir_enforces_private_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform != "linux":
        pytest.skip("XDG_RUNTIME_DIR mode check targets Linux")
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    runtime_dir = Path(get_runtime_path("maestral"))
    assert stat.S_IMODE(runtime_dir.stat().st_mode) == 0o700


def test_obsolete_worker_error_does_not_stop_replacement_session(m: Maestral) -> None:
    m.manager._generation = 2
    m.manager.running.set()
    old_running = threading.Event()
    old_autostart = threading.Event()

    with patch.object(m.manager, "stop") as mock_stop:
        with m.manager._handle_sync_thread_errors(
            old_running, old_autostart, generation=1
        ):
            raise RuntimeError("stale worker failure")
        mock_stop.assert_not_called()

    assert m.manager.running.is_set()


def test_clean_cache_dir_does_not_deadlock_from_worker_thread(
    sync: SyncEngine,
) -> None:
    # Place a regular file at file_cache_path to force clean_cache_dir() from worker.
    Path(sync.file_cache_path).write_text("collision", encoding="utf-8")
    done = threading.Event()
    err: list[BaseException] = []

    def worker() -> None:
        try:
            sync.ensure_cache_dir_present()
        except BaseException as exc:
            err.append(exc)
        finally:
            done.set()

    with sync.sync_lock:
        t = threading.Thread(target=worker)
        t.start()
        assert done.wait(timeout=3.0), "ensure_cache_dir_present deadlocked on sync_lock"
        t.join(timeout=1.0)

    assert not err
    assert Path(sync.file_cache_path).is_dir()


def test_do_parallel_bounds_in_flight_futures() -> None:
    results = sorted(do_parallel(lambda x: x * 2, list(range(100))))
    assert results == [x * 2 for x in range(100)]


def test_systemd_command_quoting_and_reload_failure(tmp_path: Path) -> None:
    formatted = _format_systemd_command(
        ["/opt/my dir/maestral%2", "start", "--config-name", "%i"],
        specifier_indices={3},
    )
    assert formatted == '"/opt/my dir/maestral%%2" start --config-name %i'

    with patch("maestral.autostart.get_data_path", return_value=str(tmp_path / "u.service")):
        backend = AutoStartSystemd("maestral-daemon@test.service", "/usr/bin/maestral")
        fail_res = Mock(returncode=1, stderr="bus error", stdout="")
        with (
            patch("maestral.autostart.subprocess.run", return_value=fail_res),
            pytest.raises(MaestralApiError, match="reload systemd"),
        ):
            backend.enable()


def test_do_parallel_cancels_remaining_work_on_error() -> None:
    from maestral.sync import do_parallel

    started: list[int] = []

    def worker(x: int) -> int:
        started.append(x)
        if x == 0:
            raise ValueError("stop now")
        time.sleep(0.05)
        return x

    with pytest.raises(ValueError, match="stop now"):
        list(do_parallel(worker, list(range(200))))

    assert len(started) < 200


def test_offline_storage_dirs_are_fully_isolated() -> None:
    from maestral.utils.appdirs import (
        get_cache_path,
        get_conf_path,
        get_data_path,
        get_home_dir,
        get_runtime_path,
    )

    isolated_root = Path(os.environ["HOME"]).parent.resolve()
    assert "maestral-env" in isolated_root.name
    for fn in (get_home_dir, get_conf_path, get_data_path, get_cache_path, get_runtime_path):
        resolved = Path(fn()).resolve()
        assert str(resolved).startswith(str(isolated_root))


def test_worker_generation_isolation_and_migration_error_reporting(
    sync: SyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    from maestral.manager import SyncManager

    mgr = SyncManager(sync.client)
    try:
        mgr.sync = sync
        # 1. Obsolete startup worker resuming after get_space_usage must NOT touch new gen.
        mgr._generation = 2
        old_running = threading.Event()
        old_running.set()
        old_startup = threading.Event()
        old_autostart = threading.Event()
        old_cancel = threading.Event()
        mgr.running = threading.Event()
        mgr.running.set()
        check_mock = Mock(return_value=True)
        mgr.check_and_update_path_root = check_mock  # type: ignore[method-assign]
        sync.client.get_space_usage = Mock()  # type: ignore[method-assign]

        mgr.startup_worker(
            old_running, old_startup, old_autostart, generation=1, cancel_event=old_cancel
        )
        check_mock.assert_not_called()
        assert mgr.running.is_set()

        # 2. Migration failure triggered by active generation IS logged at ERROR level.
        mgr.check_and_update_path_root = SyncManager.check_and_update_path_root.__get__(  # type: ignore[method-assign]
            mgr, SyncManager
        )
        mgr._needs_path_root_update = Mock(return_value=True)  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=RuntimeError("migration disk error"))  # type: ignore[method-assign]
        with caplog.at_level(logging.ERROR):
            with pytest.raises(RuntimeError, match="migration disk error"):
                mgr.check_and_update_path_root(expected_generation=mgr._generation)
        assert any(rec.levelno >= logging.ERROR for rec in caplog.records)
    finally:
        mgr.close()


def test_pyro5_shared_link_rpc_arguments_round_trip() -> None:
    from Pyro5.api import Daemon, Proxy

    captured: dict[str, Any] = {}
    exp = datetime(2027, 1, 2, 3, 4, tzinfo=timezone.utc)

    class _FakeMaestral:
        def create_shared_link(
            self,
            dbx_path: str,
            visibility: core.LinkAudience = core.LinkAudience.Public,
            access_level: core.LinkAccessLevel = core.LinkAccessLevel.Viewer,
            allow_download: bool | None = None,
            password: str | None = None,
            expires: datetime | None = None,
        ) -> core.SharedLinkMetadata:
            captured.update(
                dbx_path=dbx_path,
                visibility=visibility,
                access_level=access_level,
                expires=expires,
            )
            return core.SharedLinkMetadata(
                url="https://dropbox.com/s/test",
                name="a.txt",
                path_lower=dbx_path,
                expires=expires,
                link_permissions=core.LinkPermissions(
                    can_revoke=True,
                    allow_download=True,
                    effective_audience=visibility,
                    link_access_level=access_level,
                    require_password=False,
                ),
            )

    facade = _create_rpc_facade(_FakeMaestral())  # type: ignore[arg-type]
    # The offline fixture gives each test a private working directory.
    # A relative address fits even under a long runner temporary path.
    with Daemon(unixsocket="rpc.sock") as d:
        uri = d.register(facade, "maestral.test")
        t = threading.Thread(target=d.requestLoop, daemon=True)
        t.start()
        try:
            with Proxy(uri) as p:
                res = p.create_shared_link(
                    "/a.txt",
                    visibility=core.LinkAudience.Team,
                    access_level=core.LinkAccessLevel.Editor,
                    expires=exp,
                )
            assert isinstance(captured["visibility"], core.LinkAudience)
            assert captured["visibility"] is core.LinkAudience.Team
            assert isinstance(captured["access_level"], core.LinkAccessLevel)
            assert captured["access_level"] is core.LinkAccessLevel.Editor
            assert isinstance(captured["expires"], datetime)
            assert captured["expires"] == exp
            assert isinstance(res, core.SharedLinkMetadata)
            assert res.expires == exp
        finally:
            d.shutdown()
            t.join(timeout=2)


def test_lazy_notifier_initializes_on_event_loop_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    import maestral.notify as notify_mod

    monkeypatch.setattr(notify_mod, "_desktop_notifier", None)
    created_thread_ids: list[int] = []

    class _FakeDN:
        def __init__(self, **kwargs: Any) -> None:
            created_thread_ids.append(threading.get_ident())

        async def send(self, **kwargs: Any) -> None:
            return None

    monkeypatch.setattr(notify_mod, "DesktopNotifier", _FakeDN)

    loop = asyncio.new_event_loop()
    loop_thread_id: list[int] = []
    ready = threading.Event()

    def _run_loop() -> None:
        loop_thread_id.append(threading.get_ident())
        asyncio.set_event_loop(loop)
        ready.set()
        loop.run_forever()

    t = threading.Thread(target=_run_loop, daemon=True)
    t.start()
    ready.wait(timeout=2)
    try:
        notifier = notify_mod.MaestralDesktopNotifier("test-config", loop)
        notifier.notify("Title", "Msg", level=notify_mod.ERROR)
        # Wait for scheduled coroutine on loop thread.
        fut = asyncio.run_coroutine_threadsafe(asyncio.sleep(0.05), loop)
        fut.result(timeout=2)
        assert created_thread_ids == loop_thread_id
        assert created_thread_ids[0] != threading.get_ident()
    finally:
        loop.call_soon_threadsafe(loop.stop)
        t.join(timeout=2)
        loop.close()
        monkeypatch.setattr(notify_mod, "_desktop_notifier", None)


def test_do_parallel_bounds_peak_inflight_futures() -> None:
    from maestral.sync import NUM_THREADS, do_parallel

    max_allowed = max(NUM_THREADS * 4, 16)
    lock = threading.Lock()
    active = 0
    peak = 0

    def worker(x: int) -> int:
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.005)
        with lock:
            active -= 1
        return x * 2

    results = list(do_parallel(worker, list(range(120))))
    assert sorted(results) == [i * 2 for i in range(120)]
    assert peak <= max_allowed


def test_foreground_start_fails_on_fatal_observer_error_without_ready(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from click.testing import CliRunner

    from maestral.cli import main as cli_main
    from maestral.exceptions import InotifyError

    ready_calls: list[str] = []

    class _FakeSD:
        def notify(self, msg: str) -> None:
            ready_calls.append(msg)

    class _FakeProxy:
        pending_link = False
        pending_dropbox_folder = False

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.fatal_errors = [
                InotifyError("Inotify limit reached", "Increase watches")
            ]

        def __enter__(self) -> _FakeProxy:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def start_sync(self) -> None:
            pass

        def shutdown_daemon(self) -> None:
            shutdown_called.set()

    shutdown_called = threading.Event()

    def _fake_start_daemon(*args: Any, **kwargs: Any) -> None:
        assert kwargs.get("defer_ready") is True
        assert shutdown_called.wait(timeout=3)

    import maestral.daemon as daemon_mod

    monkeypatch.setattr(daemon_mod, "is_running", lambda _c: False)
    monkeypatch.setattr(daemon_mod, "wait_for_startup", lambda _c: None)
    monkeypatch.setattr(daemon_mod, "MaestralProxy", _FakeProxy)
    monkeypatch.setattr(daemon_mod, "SystemdNotifier", _FakeSD)
    monkeypatch.setattr(daemon_mod, "start_maestral_daemon", _fake_start_daemon)

    res = CliRunner().invoke(cli_main, ["start", "-f"])
    assert res.exit_code != 0
    assert "Inotify limit reached" in res.output
    assert "READY=1" not in ready_calls


def test_pool_workers_inherit_generation_cancel_event(sync: SyncEngine) -> None:
    gen_cancel = threading.Event()
    gen_cancel.set()
    sync.client.remove = Mock()  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/victim.txt",
        dbx_path_lower="/victim.txt",
        local_path=os.path.join(sync.dropbox_path, "victim.txt"),
        size=0,
        completed=0,
    )
    with sync.bind_cancel_event(gen_cancel):
        with pytest.raises(CancelledError):
            sync.apply_local_changes([ev])
    sync.client.remove.assert_not_called()


def test_stop_during_migration_prevents_restart_after_migration(
    sync: SyncEngine,
) -> None:
    from maestral.manager import SyncManager

    mgr = SyncManager(sync.client)
    try:
        mgr.sync = sync
        mgr.running.set()
        mgr._needs_path_root_update = Mock(return_value=True)  # type: ignore[method-assign]
        start_mock = Mock()
        mgr.start = start_mock  # type: ignore[method-assign]

        def _migrate_while_user_stops() -> None:
            # Simulate user calling stop() while migration is running.
            mgr.stop()

        mgr._update_path_root = Mock(side_effect=_migrate_while_user_stops)  # type: ignore[method-assign]
        mgr.check_and_update_path_root()
        start_mock.assert_not_called()
    finally:
        mgr.close()


def test_foreground_start_survives_non_fatal_preflight_and_fails_on_fatal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from click.testing import CliRunner

    from maestral.cli import main as cli_main
    from maestral.exceptions import NoDropboxDirError

    # Case 1: Non-fatal preflight False (e.g. user pause or transient 5xx/offline
    # timeout with empty fatal_errors) sends READY=1 and keeps the daemon running.
    ready_calls: list[str] = []
    ready_seen = threading.Event()
    shutdown_called = threading.Event()

    class _FakeSD:
        def notify(self, msg: str) -> None:
            ready_calls.append(msg)
            if msg == "READY=1":
                ready_seen.set()

    class _FakeProxyTimeout:
        pending_link = False
        pending_dropbox_folder = False

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.fatal_errors: list[Any] = []

        def __enter__(self) -> _FakeProxyTimeout:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def start_sync(self) -> None:
            pass

        def wait_for_startup_preflight(self, timeout: float = 30.0) -> bool:
            return False

        def shutdown_daemon(self) -> None:
            shutdown_called.set()

    def _fake_start_daemon_ok(*args: Any, **kwargs: Any) -> None:
        assert kwargs.get("defer_ready") is True
        assert ready_seen.wait(timeout=3)

    import maestral.daemon as daemon_mod

    monkeypatch.setattr(daemon_mod, "is_running", lambda _c: False)
    monkeypatch.setattr(daemon_mod, "wait_for_startup", lambda _c: None)
    monkeypatch.setattr(daemon_mod, "MaestralProxy", _FakeProxyTimeout)
    monkeypatch.setattr(daemon_mod, "SystemdNotifier", _FakeSD)
    monkeypatch.setattr(daemon_mod, "start_maestral_daemon", _fake_start_daemon_ok)

    res = CliRunner().invoke(cli_main, ["start", "-f"])
    assert res.exit_code == 0, res.output
    assert "READY=1" in ready_calls
    assert not shutdown_called.is_set()

    # Case 2: Fatal error during preflight shuts down daemon without READY=1.
    ready_calls.clear()
    shutdown_called.clear()

    class _FakeProxyFatal(_FakeProxyTimeout):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.fatal_errors = [NoDropboxDirError("Missing folder", "Recreate folder")]

    def _fake_start_daemon_fail(*args: Any, **kwargs: Any) -> None:
        assert kwargs.get("defer_ready") is True
        assert shutdown_called.wait(timeout=3)

    monkeypatch.setattr(daemon_mod, "MaestralProxy", _FakeProxyFatal)
    monkeypatch.setattr(daemon_mod, "start_maestral_daemon", _fake_start_daemon_fail)

    res_fatal = CliRunner().invoke(cli_main, ["start", "-f"])
    assert res_fatal.exit_code != 0
    assert "Missing folder" in res_fatal.output
    assert "READY=1" not in ready_calls


def test_wait_for_startup_preflight_wakes_immediately_on_failed_migration(
    sync: SyncEngine,
) -> None:
    """Failed path-root migration wakes wait_for_startup_preflight() with False right away."""
    from maestral.manager import SyncManager

    mgr = SyncManager(sync)
    try:
        mgr.sync.client.get_space_usage = Mock()  # type: ignore[method-assign]
        mgr._needs_path_root_update = Mock(return_value=True)  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=OSError("disk error"))  # type: ignore[method-assign]
        with patch("maestral.manager.check_connection", return_value=True):
            mgr.start()
            t0 = time.monotonic()
            ok = mgr.wait_for_startup_preflight(timeout=10.0)
            elapsed = time.monotonic() - t0
        assert ok is False
        assert elapsed < 3.0
    finally:
        mgr.close()


def test_obsolete_generation_cannot_migrate_after_replacement_generation(
    sync: SyncEngine,
) -> None:
    """An obsolete worker stalled in _stop_internal cannot run _update_path_root after replacement."""
    from maestral.manager import SyncManager

    mgr = SyncManager(sync)
    try:
        entered_join = threading.Event()
        release_join = threading.Event()
        migrate_calls: list[int] = []

        orig_join = mgr._join_workers

        def _gated_join(workers: list[threading.Thread], timeout: float = 2.0) -> None:
            if not entered_join.is_set():
                entered_join.set()
                release_join.wait(timeout=5.0)
            orig_join(workers, timeout=timeout)

        mgr._join_workers = _gated_join  # type: ignore[method-assign]
        mgr._needs_path_root_update = Mock(return_value=True)  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=lambda: migrate_calls.append(mgr._generation))  # type: ignore[method-assign]

        mgr._generation = 1
        mgr.running.set()

        obsolete_result: list[bool] = []

        def _obsolete_migrator() -> None:
            obsolete_result.append(mgr.check_and_update_path_root(expected_generation=1))

        t1 = threading.Thread(target=_obsolete_migrator)
        t1.start()
        assert entered_join.wait(timeout=3.0)

        # Simulate a replacement generation starting while gen 1 is joining workers.
        with mgr._lock:
            mgr._generation += 1
            mgr.running.set()

        release_join.set()
        t1.join(timeout=5.0)

        assert obsolete_result == [False]
        assert migrate_calls == []
    finally:
        mgr.close()


def test_wait_for_startup_preflight_returns_immediately_on_fatal_error_and_pause(
    sync: SyncEngine,
) -> None:
    """Fatal startup errors and explicit pause resolve wait_for_startup_preflight immediately."""
    from maestral.exceptions import NoDropboxDirError
    from maestral.manager import SyncManager

    # Case 1: Fatal startup error (missing Dropbox directory).
    mgr1 = SyncManager(sync)
    try:
        mgr1.sync.ensure_dropbox_folder_present = Mock(  # type: ignore[method-assign]
            side_effect=NoDropboxDirError("Missing", "Missing Dropbox folder")
        )
        with patch("maestral.manager.check_connection", return_value=True):
            mgr1.start()
            t0 = time.monotonic()
            ok = mgr1.wait_for_startup_preflight(timeout=10.0)
            elapsed = time.monotonic() - t0
        assert ok is False
        assert elapsed < 2.0
    finally:
        mgr1.close()

    # Case 2: Explicit pause while startup_worker is blocked in preflight.
    mgr2 = SyncManager(sync)
    entered = threading.Event()
    release = threading.Event()
    try:
        mgr2.sync.ensure_dropbox_folder_present = Mock()  # type: ignore[method-assign]

        def _slow_space() -> None:
            entered.set()
            release.wait(timeout=5.0)

        mgr2.sync.client.get_space_usage = Mock(side_effect=_slow_space)  # type: ignore[method-assign]
        with patch("maestral.manager.check_connection", return_value=True):
            mgr2.start()
            assert entered.wait(timeout=3.0)

            def _pause_soon() -> None:
                time.sleep(0.05)
                mgr2.stop()

            pauser = threading.Thread(target=_pause_soon)
            pauser.start()
            t0 = time.monotonic()
            ok = mgr2.wait_for_startup_preflight(timeout=10.0)
            elapsed = time.monotonic() - t0
            release.set()
            pauser.join(timeout=3.0)
        assert ok is False
        assert elapsed < 2.0
    finally:
        release.set()
        mgr2.close()


def test_wait_for_startup_preflight_survives_migration_worker_joining(
    sync: SyncEngine,
) -> None:
    """Preflight waiter does not falsely return False while migration joins old workers."""
    from maestral.manager import SyncManager

    mgr = SyncManager(sync)
    entered_join = threading.Event()
    release_join = threading.Event()
    migrated = {"done": False}
    try:
        orig_join = mgr._join_workers

        def _gated_join(workers: list[threading.Thread], timeout: float = 2.0) -> None:
            if not entered_join.is_set() and not migrated["done"]:
                entered_join.set()
                release_join.wait(timeout=5.0)
            orig_join(workers, timeout=timeout)

        def _do_migrate() -> None:
            migrated["done"] = True

        mgr._join_workers = _gated_join  # type: ignore[method-assign]
        mgr.sync.client.get_space_usage = Mock()  # type: ignore[method-assign]
        mgr._needs_path_root_update = Mock(side_effect=lambda: not migrated["done"])  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=_do_migrate)  # type: ignore[method-assign]
        mgr.sync.download_sync_cycle = Mock()  # type: ignore[method-assign]
        mgr.sync.upload_local_changes_while_inactive = Mock()  # type: ignore[method-assign]

        with patch("maestral.manager.check_connection", return_value=True):
            mgr.start()
            result_box: list[bool] = []

            def _waiter() -> None:
                result_box.append(mgr.wait_for_startup_preflight(timeout=10.0))

            wt = threading.Thread(target=_waiter)
            wt.start()
            assert entered_join.wait(timeout=3.0)
            # Wait briefly while gated in _join_workers; waiter must NOT have returned False.
            time.sleep(0.25)
            assert wt.is_alive()
            release_join.set()
            wt.join(timeout=5.0)

        assert result_box == [True]
    finally:
        release_join.set()
        mgr.close()


def test_offline_startup_still_runs_local_preflight_checks(
    sync: SyncEngine, tmp_path: Path
) -> None:
    """Offline start() validates missing Dropbox folder and interrupted migration journal."""
    from maestral.manager import SyncManager

    # Case 1: Missing Dropbox folder while offline.
    missing = tmp_path / "does_not_exist"
    sync.dropbox_path = str(missing)
    mgr = SyncManager(sync)
    try:
        with patch("maestral.manager.check_connection", return_value=False):
            mgr.start()
            assert mgr.wait_for_startup_preflight(timeout=2.0) is False
    finally:
        mgr.close()

    # Case 2: Existing Dropbox folder with interrupted migration journal while offline.
    existing = tmp_path / "exists_with_journal"
    existing.mkdir()
    sync.dropbox_path = str(existing)
    mgr2 = SyncManager(sync)
    try:
        journal = Path(mgr2._migration_journal_path)
        journal.write_text('{"from_root_type": "user", "to_root_type": "team"}', encoding="utf-8")
        with patch("maestral.manager.check_connection", return_value=False):
            mgr2.start()
            assert mgr2.wait_for_startup_preflight(timeout=2.0) is False
    finally:
        mgr2.close()


def test_pause_and_restart_during_active_migration_never_starts_observer_mid_migration(
    sync: SyncEngine,
) -> None:
    """Pause + restart while _update_path_root() runs never spawns an observer mid-migration."""
    from maestral.manager import SyncManager

    mgr = SyncManager(sync)
    entered_migrate = threading.Event()
    release_migrate = threading.Event()
    migrated = {"done": False}
    try:
        def _blocked_migrate() -> None:
            entered_migrate.set()
            release_migrate.wait(timeout=5.0)
            migrated["done"] = True

        mgr.sync.client.get_space_usage = Mock()  # type: ignore[method-assign]
        mgr._needs_path_root_update = Mock(side_effect=lambda: not migrated["done"])  # type: ignore[method-assign]
        mgr._update_path_root = Mock(side_effect=_blocked_migrate)  # type: ignore[method-assign]
        mgr.sync.download_sync_cycle = Mock()  # type: ignore[method-assign]
        mgr.sync.upload_local_changes_while_inactive = Mock()  # type: ignore[method-assign]

        with patch("maestral.manager.check_connection", return_value=True):
            mgr.start()
            assert entered_migrate.wait(timeout=3.0)

            # Pause and restart WHILE _update_path_root() owns filesystem mutation.
            mgr.stop()
            mgr.start()

            assert mgr.local_observer_thread is None
            assert not mgr.running.is_set()

            release_migrate.set()
            assert mgr.wait_for_startup_preflight(timeout=5.0) is True
            assert mgr.running.is_set()
    finally:
        release_migrate.set()
        mgr.close()
