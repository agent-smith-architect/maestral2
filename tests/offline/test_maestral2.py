import errno
import os
import socket
import sys
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from click.testing import CliRunner
from dropbox import files
from watchdog.events import (
    DirCreatedEvent,
    FileCreatedEvent,
    FileModifiedEvent,
    FileMovedEvent,
)

from maestral.cli import main as cli_main
from maestral.cli.core import OrderedGroup
from maestral.client import DropboxClient, _DropboxSDK
from maestral.daemon import Start
from maestral.errorhandling import get_session_lookup_error_msg
from maestral.exceptions import DataCorruptionError, FileSizeError, SyncError
from maestral.main import Maestral
from maestral.models import (
    ChangeType,
    ItemType,
    SyncDirection,
    SyncErrorEntry,
    SyncEvent,
    SyncStatus,
)
from maestral.sync import SyncEngine
from maestral.utils import get_newer_version
from maestral.utils.integration import check_connection
from maestral.utils.path import content_hash, delete, is_supported_item_mode, walk


def test_dropbox_sdk_upload_extra_headers() -> None:
    sdk = _DropboxSDK("test-token")
    fake_resp = Mock()
    fake_resp.status_code = 200
    fake_resp.content = b'{"ok": true}'
    fake_resp.headers = {"content-type": "application/json"}

    with (
        patch.object(sdk._session, "post", return_value=fake_resp) as post_mock,
        patch.object(sdk, "raise_dropbox_error_for_resp"),
    ):
        res = sdk.request_json_string(
            host="content",
            func_name="files/upload",
            route_style=sdk._ROUTE_STYLE_UPLOAD,
            request_json_arg=b'{"path": "/test.txt"}',
            auth_type="user",
            request_binary=b"hello",
            timeout=30,
            extra_headers={
                "X-Custom-Header": "123",
                "Authorization": "Bearer spoofed",
            },
        )

    assert res.obj_result == '{"ok": true}'
    post_mock.assert_called_once()
    sent_headers = post_mock.call_args.kwargs["headers"]
    assert sent_headers["X-Custom-Header"] == "123"
    # Managed auth header must not be overwritten by extra_headers.
    assert sent_headers["Authorization"] == "Bearer test-token"
    assert sent_headers["Content-Type"] == "application/octet-stream"


def test_dropbox_sdk_non_upload_forwards_extra_headers() -> None:
    sdk = _DropboxSDK("test-token")
    with patch("dropbox.Dropbox.request_json_string", return_value="ok") as super_mock:
        res = sdk.request_json_string(
            host="api",
            func_name="users/get_current_account",
            route_style=sdk._ROUTE_STYLE_RPC,
            request_json_arg=b"null",
            auth_type="user",
            request_binary=None,
            timeout=15,
            extra_headers={"X-Test": "value"},
        )

    assert res == "ok"
    super_mock.assert_called_once_with(
        "api",
        "users/get_current_account",
        sdk._ROUTE_STYLE_RPC,
        b"null",
        "user",
        None,
        timeout=15,
        extra_headers={"X-Test": "value"},
    )


@pytest.mark.parametrize(
    "error,expected_cls",
    [
        (files.UploadSessionAppendError.content_hash_mismatch, DataCorruptionError),
        (files.UploadSessionAppendError.closed, SyncError),
        (files.UploadSessionAppendError.not_found, SyncError),
        (files.UploadSessionAppendError.too_large, FileSizeError),
        (files.UploadSessionAppendError.other, SyncError),
    ],
)
def test_upload_session_append_error_variants(
    error: files.UploadSessionAppendError, expected_cls: type[SyncError]
) -> None:
    _, err_cls = get_session_lookup_error_msg(error)
    assert err_cls is expected_cls


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX sockets/FIFOs only")
def test_special_files_skipped_in_scan_hash_and_events(
    sync: SyncEngine, tmp_path: Path
) -> None:
    dbx_dir = Path(sync.dropbox_path)
    regular = dbx_dir / "regular.txt"
    regular.write_text("hello", encoding="utf-8")

    fifo_path = dbx_dir / "pipe.fifo"
    os.mkfifo(fifo_path)

    sock_path = tmp_path / "test.ipc"
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        # Place socket inside Dropbox root using a short relative path if needed.
        dbx_sock_path = dbx_dir / "zmq.ipc"
        try:
            sock.bind(str(dbx_sock_path))
            active_sock_path = dbx_sock_path
        except OSError:
            sock.bind(str(sock_path))
            active_sock_path = sock_path

        # Mode helper rejects sockets and FIFOs, accepts regular files and dirs.
        assert is_supported_item_mode(os.lstat(regular).st_mode)
        assert is_supported_item_mode(os.lstat(dbx_dir).st_mode)
        assert not is_supported_item_mode(os.lstat(fifo_path).st_mode)
        assert not is_supported_item_mode(os.lstat(active_sock_path).st_mode)

        # content_hash and get_local_hash must return None without error or blocking.
        assert content_hash(str(fifo_path)) == (None, None)
        assert content_hash(str(active_sock_path)) == (None, None)
        assert sync.get_local_hash(str(fifo_path)) is None
        assert sync.get_local_hash(str(active_sock_path)) is None

        # _scandir_with_ignore yields regular file, skips FIFO and socket.
        scanned_names = {entry.name for entry in sync._scandir_with_ignore(dbx_dir)}
        assert "regular.txt" in scanned_names
        assert "pipe.fifo" not in scanned_names
        assert "zmq.ipc" not in scanned_names

        # FSEventHandler drops real-time events for sockets and FIFOs.
        sync.fs_events.disable()
        sync.fs_events.enable()
        sync.fs_events.on_any_event(FileCreatedEvent(str(fifo_path)))
        sync.fs_events.on_any_event(FileCreatedEvent(str(active_sock_path)))
        assert sync.fs_events.local_file_event_queue.empty()
    finally:
        sock.close()


def test_walk_continues_past_vanished_entry(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("a", encoding="utf-8")
    (tmp_path / "b.txt").write_text("b", encoding="utf-8")

    class _VanishingEntry:
        path = str(tmp_path / "vanished.txt")

        def stat(self, *, follow_symlinks: bool = False) -> os.stat_result:
            raise FileNotFoundError(errno.ENOENT, "No such file", self.path)

    def _listdir(root: str) -> list[object]:
        entries = list(os.scandir(root))
        return [_VanishingEntry(), *entries]

    walked = {Path(p).name for p, _ in walk(str(tmp_path), _listdir)}  # type: ignore[arg-type]
    assert walked == {"a.txt", "b.txt"}


def test_delete_force_case_sensitive_missing_respects_raise_error(tmp_path: Path) -> None:
    missing = str(tmp_path / "does_not_exist.txt")
    err = delete(missing, force_case_sensitive=True, raise_error=False)
    assert isinstance(err, FileNotFoundError)

    with pytest.raises(FileNotFoundError):
        delete(missing, force_case_sensitive=True, raise_error=True)


def test_recursive_dir_created_ignore_includes_child_modified(sync: SyncEngine) -> None:
    parent = str(Path(sync.dropbox_path) / "new_folder")
    child = str(Path(parent) / "file.txt")

    with sync.fs_events.ignore(DirCreatedEvent(parent), recursive=True):
        assert sync.fs_events._is_ignored(FileCreatedEvent(child))
        assert sync.fs_events._is_ignored(FileModifiedEvent(child))


def test_get_newer_version_empty_releases() -> None:
    assert get_newer_version("2.0.0", []) is None
    assert get_newer_version("2.0.0", ["2.1.0a1"]) is None


def test_max_parallel_downloads_uses_own_config_key(client: DropboxClient) -> None:
    from maestral.config import MaestralConfig

    conf = MaestralConfig(client.config_name)
    conf.set("app", "max_parallel_uploads", 2)
    conf.set("app", "max_parallel_downloads", 9)

    engine = SyncEngine(client)
    try:
        assert engine._parallel_up_semaphore._value == 2
        assert engine._parallel_down_semaphore._value == 9
    finally:
        engine._connection.close()


def test_sqlite_wal_mode_and_corrupt_db_recovery(client: DropboxClient) -> None:
    engine = SyncEngine(client)
    db_path = engine.database_path
    journal_mode = engine._connection.execute("PRAGMA journal_mode").fetchone()[0]
    assert journal_mode.lower() == "wal"
    engine._connection.close()

    # Overwrite DB with corrupt bytes and verify SyncEngine recovers cleanly.
    Path(db_path).write_bytes(b"not a valid sqlite database header" * 16)
    recovered = SyncEngine(client)
    try:
        assert recovered._connection.execute("SELECT 1").fetchone()[0] == 1
    finally:
        recovered._connection.close()


def test_batch_polling_never_sleeps_zero_and_guards_batch_size_one(
    client: DropboxClient,
) -> None:
    async_job = Mock()
    async_job.is_complete.return_value = False
    async_job.is_async_job_id.return_value = True
    async_job.get_async_job_id.return_value = "job-1"

    in_progress = Mock()
    in_progress.is_in_progress.return_value = True
    in_progress.is_complete.return_value = False
    in_progress.is_failed.return_value = False

    failed = Mock()
    failed.is_in_progress.return_value = False
    failed.is_complete.return_value = False
    failed.is_failed.return_value = True
    failed_err = Mock()
    failed_err.is_too_many_files.return_value = True
    failed.get_failed.return_value = failed_err

    fake_dbx = Mock()
    fake_dbx.files_create_folder_batch.return_value = async_job
    fake_dbx.files_create_folder_batch_check.side_effect = [in_progress, failed]
    client._dbx = fake_dbx

    sleep_calls: list[float] = []
    with patch("maestral.client.time.sleep", side_effect=sleep_calls.append):
        res = client.make_dir_batch(["/one"], batch_size=1)

    assert res == []
    assert all(interval >= 0.5 for interval in sleep_calls)


def test_notify_user_conflict_callbacks_and_names(sync: SyncEngine) -> None:
    notifier = Mock()
    sync.desktop_notifier = notifier
    sync.client._cached_account_info = Mock(account_id="dbid:1")

    ev1 = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        status=SyncStatus.Conflict,
        size=10,
        completed=10,
        sync_time=0.0,
        dbx_path="/a.txt",
        dbx_path_lower="/a.txt",
        local_path="/tmp/a.txt",
        change_dbid="dbid:1",
    )
    ev2 = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        status=SyncStatus.Conflict,
        size=10,
        completed=10,
        sync_time=0.0,
        dbx_path="/b.txt",
        dbx_path_lower="/b.txt",
        local_path="/tmp/b.txt",
        change_dbid="dbid:1",
    )

    sync.notify_user([ev1, ev2])

    conflict_calls = [
        call for call in notifier.notify.call_args_list if call.args[0] == "Sync conflict"
    ]
    assert len(conflict_calls) == 2
    assert conflict_calls[0].args[1] == "Conflicting copy for a.txt"
    assert conflict_calls[1].args[1] == "Conflicting copy for b.txt"

    launched: list[str] = []
    with patch("maestral.sync.click.launch", side_effect=lambda p, locate=False: launched.append(p)):
        conflict_calls[0].kwargs["on_click"]()
        conflict_calls[1].kwargs["on_click"]()

    assert launched == ["/tmp/a.txt", "/tmp/b.txt"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX symlinks only")
def test_moved_symlink_reads_dest_path_target(sync: SyncEngine) -> None:
    dbx_dir = Path(sync.dropbox_path)
    target = dbx_dir / "target.txt"
    target.write_text("hi", encoding="utf-8")
    old_link = dbx_dir / "old_link"
    new_link = dbx_dir / "new_link"
    os.symlink(str(target), new_link)

    ev = SyncEvent.from_file_system_event(
        FileMovedEvent(str(old_link), str(new_link)), sync
    )
    assert ev.symlink_target == str(target)


def test_check_connection_defaults_to_https() -> None:
    with patch("maestral.utils.integration.requests.head") as head_mock:
        assert check_connection("api.dropboxapi.com", timeout=3)
    head_mock.assert_called_once_with("https://api.dropboxapi.com", timeout=3)


def test_start_enum_has_uninitialized_and_ordered_group_isolated() -> None:
    assert Start.Uninitialized.value == 3
    g1 = OrderedGroup()
    g2 = OrderedGroup()
    assert g1.sections is not g2.sections


def test_live_mignore_reload_and_error_pruning(sync: SyncEngine) -> None:
    dbx_dir = Path(sync.dropbox_path)
    mignore = dbx_dir / ".mignore"
    mignore.write_text("ignored_dir/\n", encoding="utf-8")

    # Seed an existing upload sync error for a path that the updated .mignore ignores.
    with sync._database_access():
        sync._sync_errors_table.save(
            SyncErrorEntry(
                dbx_path="/ignored_dir/file.txt",
                dbx_path_lower="/ignored_dir/file.txt",
                local_path=str(dbx_dir / "ignored_dir" / "file.txt"),
                direction=SyncDirection.Up,
                title="Err",
                message="Err",
                type="SyncError",
            )
        )

    mignore_event = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        status=SyncStatus.Queued,
        size=12,
        completed=0,
        sync_time=0.0,
        dbx_path="/.mignore",
        dbx_path_lower="/.mignore",
        local_path=str(mignore),
    )
    ignored_event = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        status=SyncStatus.Queued,
        size=12,
        completed=0,
        sync_time=0.0,
        dbx_path="/ignored_dir/new.txt",
        dbx_path_lower="/ignored_dir/new.txt",
        local_path=str(dbx_dir / "ignored_dir" / "new.txt"),
    )

    with patch.object(sync, "_create_remote_entry", return_value=mignore_event) as up_mock:
        sync.apply_local_changes([mignore_event, ignored_event])

    # Only /.mignore should be uploaded; /ignored_dir/new.txt is filtered by freshly reloaded rules.
    assert up_mock.call_count == 1
    assert up_mock.call_args.args[0].dbx_path_lower == "/.mignore"
    assert sync._is_mignore_path("/ignored_dir/new.txt")
    # Previously stored upload error under /ignored_dir/ was pruned automatically.
    assert len(sync.upload_errors) == 0


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX symlinks only")
def test_ignore_symlinks_setting_and_cli_bool_parsing(
    m: Maestral, sync: SyncEngine
) -> None:
    dbx_dir = Path(sync.dropbox_path)
    target = dbx_dir / "real.txt"
    target.write_text("data", encoding="utf-8")
    link = dbx_dir / "my_link"
    os.symlink(str(target), link)

    # Default is False: symlink is still seen in scan.
    assert not sync.ignore_symlinks
    assert "my_link" in {e.name for e in sync._scandir_with_ignore(dbx_dir)}

    # Seed a SymlinkError in sync_errors table.
    with sync._database_access():
        sync._sync_errors_table.save(
            SyncErrorEntry(
                dbx_path="/my_link",
                dbx_path_lower="/my_link",
                local_path=str(link),
                direction=SyncDirection.Up,
                title="Cannot upload symlink",
                message="Symlinks unsupported",
                type="SymlinkError",
            )
        )

    # Enabling ignore_symlinks skips symlinks in scan & events and prunes SymlinkError entries.
    sync.ignore_symlinks = True
    assert "my_link" not in {e.name for e in sync._scandir_with_ignore(dbx_dir)}
    assert "real.txt" in {e.name for e in sync._scandir_with_ignore(dbx_dir)}
    assert len(sync.upload_errors) == 0

    sync.fs_events.disable()
    sync.fs_events.enable()
    sync.fs_events.on_any_event(FileCreatedEvent(str(link)))
    assert sync.fs_events.local_file_event_queue.empty()

    # CLI accepts lowercase boolean strings like "true"/"false".
    runner = CliRunner()
    res = runner.invoke(cli_main, ["config", "set", "ignore_symlinks", "true", "-c", m.config_name])
    assert res.exit_code == 0, res.output
    assert m.get_conf("sync", "ignore_symlinks") is True

    res = runner.invoke(cli_main, ["config", "set", "ignore_symlinks", "false", "-c", m.config_name])
    assert res.exit_code == 0, res.output
    assert m.get_conf("sync", "ignore_symlinks") is False


def test_macos_get_canonically_cased_path_and_norm_func_forwarding(tmp_path: Path) -> None:
    from maestral.utils.path import (
        _macos_get_canonically_cased_path,
        to_existing_unnormalized_path,
    )

    folder = tmp_path / "MixedCase"
    folder.mkdir()

    # Verify custom norm_func is forwarded by to_existing_unnormalized_path.
    matched = to_existing_unnormalized_path(
        "MIXEDCASE", root=str(tmp_path), norm_func=str.lower
    )
    assert matched == str(folder)

    # Verify _macos_get_canonically_cased_path opens with O_RDONLY|O_NOFOLLOW and closes fd.
    with (
        patch("maestral.utils.path.os.open", return_value=42) as open_mock,
        patch("maestral.utils.path.fcntl.fcntl", return_value=b"/Users/Test/Dir\x00\x00"),
        patch("maestral.utils.path.os.close") as close_mock,
    ):
        resolved = _macos_get_canonically_cased_path("/Users/test/dir")

    assert resolved == "/Users/Test/Dir"
    open_mock.assert_called_once_with("/Users/test/dir", os.O_RDONLY | os.O_NOFOLLOW)
    close_mock.assert_called_once_with(42)


def test_credential_storage_logger_name(config_name: str) -> None:
    from maestral.keyring import CredentialStorage

    storage = CredentialStorage(config_name)
    assert storage._logger.name == f"{config_name}-maestral.keyring"


def test_sync_engine_and_maestral_close_idempotent(client: DropboxClient) -> None:
    engine = SyncEngine(client)
    engine.close()
    # Calling close() twice must remain safe and idempotent.
    engine.close()

    m = Maestral(client.config_name)
    m.close()
    assert len(m._root_logger.handlers) == 0


def test_daemon_spawn_preserves_close_fds_and_detaches_session(
    config_name: str, tmp_path: Path
) -> None:
    import selectors
    import time

    from maestral.daemon import _spawn_detached_process, start_maestral_daemon_process

    with (
        patch("maestral.daemon.is_running", return_value=False),
        patch(
            "maestral.daemon._spawn_detached_process", return_value=12345
        ) as spawn_mock,
        patch("maestral.daemon.wait_for_startup"),
    ):
        res = start_maestral_daemon_process(config_name, timeout=1)

    assert res is Start.Ok
    spawn_mock.assert_called_once()

    # Verify a real detached spawn:
    # 1. succeeds cleanly even when a selector fd (kqueue on macOS, epoll on Linux) is open,
    # 2. closes an explicitly inheritable fd >= 3 before exec (close_fds=True semantics),
    # 3. detaches the grandchild into a new session and returns its exact PID.
    parent_sid = os.getsid(0)
    result_file = tmp_path / "spawn_probe.txt"
    selector = selectors.DefaultSelector()
    r_fd, w_fd = os.pipe()
    try:
        os.set_inheritable(r_fd, True)
        probe = (
            "import os\n"
            f"sid_ok = os.getsid(0) != {parent_sid}\n"
            "try:\n"
            f"    os.fstat({r_fd})\n"
            "    fd_closed = False\n"
            "except OSError:\n"
            "    fd_closed = True\n"
            f"with open({str(result_file)!r}, 'w', encoding='utf-8') as fh:\n"
            "    fh.write(f'{os.getpid()}:{sid_ok}:{fd_closed}')\n"
        )
        child_pid = _spawn_detached_process(
            [sys.executable, "-c", probe],
            os.environ.copy(),
        )
        assert child_pid > 0

        deadline = time.monotonic() + 10.0
        content = ""
        while time.monotonic() < deadline:
            if result_file.is_file():
                content = result_file.read_text(encoding="utf-8")
                if content:
                    break
            time.sleep(0.02)

        assert content == f"{child_pid}:True:True"
    finally:
        selector.close()
        os.close(r_fd)
        os.close(w_fd)


def test_launchd_autostart_supervises_abnormal_exits_only(tmp_path: Path) -> None:
    import plistlib

    from maestral.autostart import AutoStart, SupportedImplementations

    with (
        patch(
            "maestral.autostart.get_available_implementation",
            return_value=SupportedImplementations.launchd,
        ),
        patch("maestral.autostart.get_home_dir", return_value=str(tmp_path)),
    ):
        autostart = AutoStart("maestral")
        autostart.enable()
        plist_path = (
            tmp_path
            / "Library"
            / "LaunchAgents"
            / "com.samschott.maestral-daemon.maestral.plist"
        )
        assert plist_path.is_file()
        with open(plist_path, "rb") as fh:
            plist = plistlib.load(fh)

    assert plist["RunAtLoad"] is True
    assert plist["KeepAlive"] == {"SuccessfulExit": False}
    assert plist["ThrottleInterval"] == 10


def test_start_maestral_daemon_preserves_original_exception_and_nonzero_exit(
    config_name: str,
) -> None:
    from maestral.daemon import maestral_lock, start_maestral_daemon

    # Empty-args exception must NOT be replaced by IndexError; original instance must propagate.
    empty_err = ValueError()

    class FailingMaestral:
        def __init__(self, *args: object, **kwargs: object) -> None:
            raise empty_err

    with patch("maestral.main.Maestral", FailingMaestral):
        with pytest.raises(ValueError) as exc_info:
            start_maestral_daemon(config_name)
    assert exc_info.value is empty_err
    assert not maestral_lock(config_name).locked()

    # Foreground CLI must exit nonzero on fatal startup exception.
    from maestral.daemon import CommunicationError

    runner = CliRunner()
    with (
        patch(
            "maestral.daemon.start_maestral_daemon", side_effect=RuntimeError("boom")
        ),
        patch(
            "maestral.daemon.wait_for_startup",
            side_effect=CommunicationError("daemon failed to start"),
        ),
    ):
        result = runner.invoke(cli_main, ["start", "-f", "-c", config_name])
    assert result.exit_code != 0
    assert isinstance(result.exception, RuntimeError)
    assert str(result.exception) == "boom"


def test_shutdown_daemon_is_idempotent_on_duplicate_signal(m: Maestral) -> None:
    import asyncio

    loop = asyncio.new_event_loop()
    try:
        future: asyncio.Future[bool] = loop.create_future()
        m._loop = loop
        m.shutdown_future = future

        async def _trigger_twice() -> None:
            m.shutdown_daemon()
            m.shutdown_daemon()
            await asyncio.sleep(0)

        loop.run_until_complete(_trigger_twice())
        assert future.done() and future.result() is True
    finally:
        loop.close()


def test_migrate_path_root_preserves_untransferred_files_on_mid_move_failure(
    m: Maestral, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    from maestral.core import AccountType, FullAccount, TeamRootInfo, UserRootInfo
    from maestral.utils.path import move as real_move

    # --- Direction 1: team -> user ---
    dbx_dir = tmp_path / "dbx_team_to_user"
    home_dir = dbx_dir / "Alice"
    home_dir.mkdir(parents=True)
    (home_dir / "keep_a.txt").write_text("alpha", encoding="utf-8")
    (home_dir / "keep_b.txt").write_text("beta", encoding="utf-8")
    (home_dir / "keep_c.txt").write_text("gamma", encoding="utf-8")

    m.sync.dropbox_path = str(dbx_dir)
    m.set_state("account", "path_root_type", "team")
    m.set_state("account", "path_root_nsid", "2")
    m.set_state("account", "home_path", "/Alice")
    m.cred_storage.save_creds("account_id", "token")
    m.client.get_account_info = Mock(  # type: ignore[method-assign]
        return_value=FullAccount(
            account_id="",
            display_name="",
            email="",
            profile_photo_url="",
            email_verified=False,
            disabled=False,
            country=None,
            locale="",
            team=None,
            team_member_id=None,
            account_type=AccountType.Business,
            root_info=UserRootInfo("1", "1"),
        )
    )

    move_calls = 0

    def fail_on_second_move(src: str, dst: str, **kwargs: object) -> object:
        nonlocal move_calls
        move_calls += 1
        if move_calls == 2:
            raise OSError("simulated mid-move failure")
        return real_move(src, dst, **kwargs)  # type: ignore[arg-type]

    with (
        caplog.at_level("ERROR"),
        patch("maestral.manager.move", side_effect=fail_on_second_move),
        pytest.raises(OSError, match="simulated mid-move failure"),
    ):
        m.manager.check_and_update_path_root()

    # All 3 user files must still exist somewhere under dbx_dir (1 moved + 2 preserved in tmpdir).
    surviving = {p.name: p.read_text(encoding="utf-8") for p in dbx_dir.rglob("keep_*.txt")}
    assert surviving == {"keep_a.txt": "alpha", "keep_b.txt": "beta", "keep_c.txt": "gamma"}
    assert "preserved untransferred files" in caplog.text

    # --- Direction 2: user -> team ---
    dbx_dir2 = tmp_path / "dbx_user_to_team"
    dbx_dir2.mkdir()
    (dbx_dir2 / "doc_1.txt").write_text("one", encoding="utf-8")
    (dbx_dir2 / "doc_2.txt").write_text("two", encoding="utf-8")

    m.sync.dropbox_path = str(dbx_dir2)
    m.set_state("account", "path_root_type", "user")
    m.set_state("account", "path_root_nsid", "1")
    m.set_state("account", "home_path", "")
    m.client.get_account_info = Mock(  # type: ignore[method-assign]
        return_value=FullAccount(
            account_id="",
            display_name="",
            email="",
            profile_photo_url="",
            email_verified=False,
            disabled=False,
            country=None,
            locale="",
            team=None,
            team_member_id=None,
            account_type=AccountType.Business,
            root_info=TeamRootInfo("2", "1", "/Alice"),
        )
    )

    move_calls = 0
    caplog.clear()
    with (
        caplog.at_level("ERROR"),
        patch("maestral.manager.move", side_effect=fail_on_second_move),
        pytest.raises(OSError, match="simulated mid-move failure"),
    ):
        m.manager.check_and_update_path_root()

    surviving2 = {p.name: p.read_text(encoding="utf-8") for p in dbx_dir2.rglob("doc_*.txt")}
    assert surviving2 == {"doc_1.txt": "one", "doc_2.txt": "two"}
    assert "preserved untransferred files" in caplog.text
