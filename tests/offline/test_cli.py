import logging
from pathlib import Path

import pytest
from click.testing import CliRunner

from maestral.autostart import AutoStart
from maestral.cli import main
from maestral.daemon import MaestralProxy, Start, start_maestral_daemon_process
from maestral.logging import scoped_logger
from maestral.main import Maestral
from maestral.notify import level_name_to_number, level_number_to_name
from maestral.utils.appdirs import get_log_path

TEST_TIMEOUT = 60


def test_help() -> None:
    """Test help output without args and with --help arg."""
    runner = CliRunner()

    result_no_arg = runner.invoke(main)
    result_help_arg = runner.invoke(main, ["--help"])

    assert result_no_arg.exit_code == 2, result_no_arg.output
    assert result_help_arg.exit_code == 0, result_no_arg.output
    assert result_no_arg.output.startswith("Usage: main [OPTIONS] COMMAND [ARGS]")

    assert result_no_arg.output == result_help_arg.output


def test_invalid_config() -> None:
    """Test failure of commands that require an existing config file"""

    for command in [
        ("stop",),
        ("pause",),
        ("resume",),
        ("auth", "status"),
        ("auth", "unlink"),
        ("sharelink", "create"),
        ("sharelink", "list"),
        ("sharelink", "revoke"),
        ("status",),
        ("filestatus",),
        ("activity",),
        ("history",),
        ("ls",),
        ("autostart",),
        ("excluded", "add"),
        ("excluded", "list"),
        ("excluded", "remove"),
        ("notify", "level"),
        ("notify", "snooze"),
        ("move-dir",),
        ("rebuild-index",),
        ("revs",),
        ("diff",),
        ("restore",),
        ("log", "level"),
        ("log", "clear"),
        ("log", "show"),
        ("config", "get", "path"),
        ("config", "set", "path"),
        ("config", "show"),
    ]:
        runner = CliRunner()
        result = runner.invoke(main, [*command, "-c", "non-existent-config"])

        assert result.exit_code == 1, command
        assert (
            result.output == "! Configuration 'non-existent-config' does not exist. "
            "Use 'maestral config-files' to list all configurations.\n"
        )


def test_start_already_running(config_name: str) -> None:
    res = start_maestral_daemon_process(config_name, timeout=TEST_TIMEOUT)

    assert res is Start.Ok

    runner = CliRunner()
    result = runner.invoke(main, ["start", "-c", config_name])

    assert result.exit_code == 0, result.output
    assert "already running" in result.output


def test_stop(config_name: str) -> None:
    res = start_maestral_daemon_process(config_name, timeout=TEST_TIMEOUT)
    assert res is Start.Ok

    runner = CliRunner()
    result = runner.invoke(main, ["stop", "-c", config_name])

    assert result.exit_code == 0, result.output


def test_filestatus(m: Maestral) -> None:
    runner = CliRunner()
    result = runner.invoke(main, ["filestatus", "/usr", "-c", m.config_name])

    assert result.exit_code == 0, result.output
    assert result.output == "unwatched\n"

    result = runner.invoke(main, ["filestatus", "/invalid-dir", "-c", m.config_name])

    # the exception will be already raised by click's argument check
    assert result.exit_code == 2
    assert isinstance(result.exception, SystemExit)
    assert "'/invalid-dir' does not exist" in result.output


def test_autostart(m: Maestral, tmp_path: Path) -> None:
    autostart = AutoStart(m.config_name)
    autostart.disable()

    runner = CliRunner()
    result = runner.invoke(main, ["autostart", "-c", m.config_name])

    assert result.exit_code == 0, result.output
    assert "disabled" in result.output

    # Unlinked profile cannot enable autostart.
    result = runner.invoke(main, ["autostart", "-Y", "-c", m.config_name])
    if autostart.implementation:
        assert result.exit_code == 1
        assert "maestral auth link" in result.output
        assert not autostart.enabled

        # Linked profile without Dropbox folder cannot enable autostart.
        m.set_conf("auth", "account_id", "test-account")
        result = runner.invoke(main, ["autostart", "-Y", "-c", m.config_name])
        assert result.exit_code == 1
        assert "maestral start" in result.output
        assert not autostart.enabled

        # Linked and configured profile can enable autostart.
        m.sync.dropbox_path = str(tmp_path)
        result = runner.invoke(main, ["autostart", "-Y", "-c", m.config_name])
        if result.exit_code == 0:
            assert "Enabled" in result.output
            assert autostart.enabled
        else:
            # e.g. systemd user session unavailable in headless test container
            assert result.exception is not None
    else:
        assert "not supported" in result.output
        assert not autostart.enabled

    result = runner.invoke(main, ["autostart", "-N", "-c", m.config_name])

    assert result.exit_code == 0, result.output
    assert "Disabled" in result.output
    assert not autostart.enabled


def test_excluded_list(m: Maestral) -> None:
    runner = CliRunner()
    result = runner.invoke(main, ["excluded", "list", "-c", m.config_name])

    assert result.exit_code == 0, result.output
    assert result.output == "No excluded files or folders.\n"


def test_excluded_add_raises_not_linked_error(m: Maestral) -> None:
    runner = CliRunner()
    result = runner.invoke(main, ["excluded", "add", "test", "-c", m.config_name])

    assert result.exit_code == 1
    assert "No Dropbox account linked" in result.output


def test_excluded_remove_raises_not_running_error(m: Maestral) -> None:
    runner = CliRunner()
    result = runner.invoke(main, ["excluded", "remove", "test", "-c", m.config_name])

    assert result.exit_code == 1
    assert "Maestral daemon is not running" in result.output


def test_notify_level(config_name: str) -> None:
    start_maestral_daemon_process(config_name, timeout=TEST_TIMEOUT)
    m = MaestralProxy(config_name)

    runner = CliRunner()
    result = runner.invoke(main, ["notify", "level", "-c", m.config_name])

    level_name = level_number_to_name(m.notification_level)

    assert result.exit_code == 0, result.output
    assert level_name in result.output

    level_name = "SYNCISSUE"
    level_number = level_name_to_number(level_name)
    result = runner.invoke(main, ["notify", "level", level_name, "-c", m.config_name])

    assert result.exit_code == 0, result.output
    assert level_name in result.output
    assert m.notification_level == level_number

    result = runner.invoke(main, ["notify", "level", "INVALID", "-c", m.config_name])

    assert result.exit_code == 2
    assert isinstance(result.exception, SystemExit)


def test_notify_snooze(config_name: str) -> None:
    start_maestral_daemon_process(config_name, timeout=TEST_TIMEOUT)
    m = MaestralProxy(config_name)

    runner = CliRunner()
    result = runner.invoke(main, ["notify", "snooze", "20", "-c", m.config_name])

    assert result.exit_code == 0, result.output
    assert 0 < m.notification_snooze <= 20

    result = runner.invoke(main, ["notify", "snooze", "0", "-c", m.config_name])

    assert result.exit_code == 0, result.output
    assert m.notification_snooze == 0


def test_log_level(m: Maestral) -> None:
    runner = CliRunner()
    result = runner.invoke(main, ["log", "level", "-c", m.config_name])

    level_name = logging.getLevelName(m.log_level)

    assert result.exit_code == 0, result.output
    assert level_name in result.output

    result = runner.invoke(main, ["log", "level", "DEBUG", "-c", m.config_name])
    assert result.exit_code == 0, result.output
    assert "DEBUG" in result.output

    result = runner.invoke(main, ["notify", "level", "INVALID", "-c", m.config_name])
    assert result.exit_code == 2
    assert isinstance(result.exception, SystemExit)


def test_log_show(m: Maestral) -> None:
    # log a message
    logger = scoped_logger("maestral", m.config_name)
    logger.info("Hello from pytest!")
    runner = CliRunner()
    result = runner.invoke(main, ["log", "show", "-c", m.config_name])

    assert result.exit_code == 0, result.output
    assert "Hello from pytest!" in result.output


def test_log_clear(m: Maestral) -> None:
    # log a message
    logger = scoped_logger("maestral", m.config_name)
    logger.info("Hello from pytest!")
    runner = CliRunner()
    result = runner.invoke(main, ["log", "show", "-c", m.config_name])

    assert result.exit_code == 0, result.output
    assert "Hello from pytest!" in result.output

    # Stop connection helper to prevent spurious log messages.
    m.manager.close()

    # clear the logs
    result = runner.invoke(main, ["log", "clear", "-c", m.config_name])
    assert result.exit_code == 0, result.output

    logfile = get_log_path("maestral", f"{m.config_name}.log")
    with open(logfile) as f:
        log_content = f.read()

    assert log_content == ""


def test_history_limit(m: Maestral) -> None:
    from unittest.mock import patch

    runner = CliRunner()
    with patch("maestral.daemon.MaestralProxy") as proxy:
        history = proxy.return_value.__enter__.return_value.get_history
        result = runner.invoke(main, ["history", "-c", m.config_name, "-n", "3"])
        assert result.exit_code == 0, result.output
        history.assert_called_once_with(None, limit=3)
        result = runner.invoke(main, ["history", "-c", m.config_name, "--limit", "0"])
        assert result.exit_code == 2


def test_ls_piped_and_empty(m: Maestral) -> None:
    from unittest.mock import patch
    from maestral.core import Metadata

    runner = CliRunner()
    with patch("maestral.daemon.MaestralProxy") as proxy:
        pages = proxy.return_value.__enter__.return_value.list_folder_iterator
        names = ["zeta", "[red]draft[/red]", "a" * 120]
        pages.return_value = iter([[Metadata(name, "/" + name.lower(), "/" + name)] for name in names])
        result = runner.invoke(main, ["ls", "-c", m.config_name])
        assert result.exit_code == 0, result.output
        assert result.output.splitlines() == sorted(names)
        pages.return_value = iter([[]])
        with patch("maestral.cli.cli_info.sys") as mock_sys:
            mock_sys.stdout.isatty.return_value = True
            result = runner.invoke(main, ["ls", "-c", m.config_name])
        assert result.exit_code == 0, result.output


def test_stopped_daemon_notification_settings(m: Maestral) -> None:
    runner = CliRunner()
    args = ["notify", "level", "-c", m.config_name]
    assert runner.invoke(main, [*args, "none"]).exit_code == 0
    assert "NONE" in runner.invoke(main, args).output
    result = runner.invoke(main, ["notify", "snooze", "20", "-c", m.config_name])
    assert result.exit_code == 1
    assert "daemon is not running" in result.output


@pytest.mark.parametrize(
    ("pending_link", "pending_folder", "expected_msg"),
    [
        (True, False, "maestral auth link"),
        (False, True, "maestral start"),
    ],
)
def test_foreground_start_unlinked_non_tty_exits_cleanly(
    pending_link: bool, pending_folder: bool, expected_msg: str
) -> None:
    import threading
    from unittest.mock import patch

    import maestral.daemon as daemon_mod

    ready_calls: list[str] = []
    shutdown_called = threading.Event()

    class _FakeSD:
        def notify(self, msg: str) -> None:
            ready_calls.append(msg)

    class _FakeProxy:
        def __init__(self, *args: object, **kwargs: object) -> None:
            self.pending_link = pending_link
            self.pending_dropbox_folder = pending_folder
            self.fatal_errors: list[object] = []

        def __enter__(self) -> _FakeProxy:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def shutdown_daemon(self) -> None:
            shutdown_called.set()

    def _fake_start_daemon(*args: object, **kwargs: object) -> None:
        assert kwargs.get("defer_ready") is True
        assert shutdown_called.wait(timeout=3)

    with (
        patch.object(daemon_mod, "is_running", return_value=False),
        patch.object(daemon_mod, "wait_for_startup"),
        patch.object(daemon_mod, "MaestralProxy", _FakeProxy),
        patch.object(daemon_mod, "SystemdNotifier", _FakeSD),
        patch.object(daemon_mod, "start_maestral_daemon", _fake_start_daemon),
        patch("maestral.cli.cli_core.link_dialog", side_effect=AssertionError("TTY dialog")),
        patch(
            "maestral.cli.cli_core.select_dbx_path_dialog",
            side_effect=AssertionError("TTY dialog"),
        ),
    ):
        res = CliRunner().invoke(main, ["start", "-f"])

    assert res.exit_code == 0, res.output
    assert expected_msg in res.output
    assert "READY=1" in ready_calls
    assert shutdown_called.is_set()


@pytest.mark.parametrize(
    ("start_res", "should_stop"),
    [
        (Start.Ok, True),
        (Start.AlreadyRunning, False),
    ],
)
def test_background_start_unlinked_non_tty_stops_new_daemon_only(
    start_res: Start, should_stop: bool
) -> None:
    from unittest.mock import patch

    import maestral.daemon as daemon_mod

    class _FakeProxy:
        pending_link = True
        pending_dropbox_folder = False

        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def __enter__(self) -> _FakeProxy:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    with (
        patch.object(daemon_mod, "is_running", return_value=False),
        patch.object(daemon_mod, "start_maestral_daemon_process", return_value=start_res),
        patch.object(daemon_mod, "wait_for_startup"),
        patch.object(daemon_mod, "MaestralProxy", _FakeProxy),
        patch.object(daemon_mod, "stop_maestral_daemon_process") as stop_daemon,
    ):
        res = CliRunner().invoke(main, ["start"])

    assert res.exit_code == 1
    assert "maestral auth link" in res.output
    if should_stop:
        stop_daemon.assert_called_once_with("maestral")
    else:
        stop_daemon.assert_not_called()


def test_foreground_start_clean_shutdown_vs_transport_error() -> None:
    import threading
    from unittest.mock import patch

    from Pyro5.errors import ConnectionClosedError

    import maestral.daemon as daemon_mod

    # Case 1: Clean external shutdown sets shutdown_event before Pyro closes.
    ready_calls: list[str] = []
    daemon_stopping_box: list[threading.Event] = []
    proxy_entered = threading.Event()
    shutdown_signalled = threading.Event()

    class _FakeSD:
        def notify(self, msg: str) -> None:
            ready_calls.append(msg)

    class _FakeProxyClosedOnStop:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def __enter__(self) -> _FakeProxyClosedOnStop:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        @property
        def pending_link(self) -> bool:
            proxy_entered.set()
            assert shutdown_signalled.wait(timeout=3)
            raise ConnectionClosedError("daemon closed cleanly")

    def _fake_start_daemon_clean(*args: object, **kwargs: object) -> None:
        ev = kwargs.get("shutdown_event")
        assert isinstance(ev, threading.Event)
        daemon_stopping_box.append(ev)
        assert proxy_entered.wait(timeout=3)
        ev.set()
        shutdown_signalled.set()

    with (
        patch.object(daemon_mod, "is_running", return_value=False),
        patch.object(daemon_mod, "wait_for_startup"),
        patch.object(daemon_mod, "MaestralProxy", _FakeProxyClosedOnStop),
        patch.object(daemon_mod, "SystemdNotifier", _FakeSD),
        patch.object(daemon_mod, "start_maestral_daemon", _fake_start_daemon_clean),
    ):
        res_clean = CliRunner().invoke(main, ["start", "-f"])

    assert res_clean.exit_code == 0, res_clean.output
    assert "READY=1" not in ready_calls

    # Case 2: Genuine transport error while daemon is still running fails cleanly.
    ready_calls.clear()
    shutdown_called = threading.Event()

    class _FakeProxyTransportError:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def __enter__(self) -> _FakeProxyTransportError:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        @property
        def pending_link(self) -> bool:
            raise ConnectionClosedError("unexpected transport failure")

        def shutdown_daemon(self) -> None:
            shutdown_called.set()

    def _fake_start_daemon_running(*args: object, **kwargs: object) -> None:
        assert shutdown_called.wait(timeout=3)

    with (
        patch.object(daemon_mod, "is_running", return_value=False),
        patch.object(daemon_mod, "wait_for_startup"),
        patch.object(daemon_mod, "MaestralProxy", _FakeProxyTransportError),
        patch.object(daemon_mod, "SystemdNotifier", _FakeSD),
        patch.object(daemon_mod, "start_maestral_daemon", _fake_start_daemon_running),
    ):
        res_err = CliRunner().invoke(main, ["start", "-f"])

    assert res_err.exit_code != 0
    assert shutdown_called.is_set()
    assert "READY=1" not in ready_calls


def test_auth_unlink_disables_autostart(m: Maestral) -> None:
    from unittest.mock import Mock, patch

    fake_autostart = Mock()
    fake_autostart.implementation = "launchd"

    with (
        patch("maestral.cli.cli_core.stop_daemon_with_cli_feedback"),
        patch("maestral.main.Maestral") as mock_maestral,
        patch("maestral.autostart.AutoStart", return_value=fake_autostart),
    ):
        result = CliRunner().invoke(main, ["auth", "unlink", "-Y", "-c", m.config_name])

    assert result.exit_code == 0, result.output
    mock_maestral.return_value.unlink.assert_called_once_with()
    fake_autostart.disable.assert_called_once_with()


def test_gui_missing_message_omits_upstream_pypi_extra() -> None:
    from unittest.mock import patch

    with (
        patch("importlib.metadata.entry_points", return_value=[]),
        patch("maestral.cli.cli_core.sys.platform", "linux"),
    ):
        result = CliRunner().invoke(main, ["gui"])

    assert result.exit_code == 1
    assert "maestral[gui]" not in result.output
    assert "CLI on Linux" in result.output


def test_piped_history_ls_long_and_config_files_preserve_long_paths(
    m: Maestral, tmp_path: Path
) -> None:
    from datetime import datetime, timezone
    from unittest.mock import patch

    from maestral.core import FileMetadata
    from maestral.models import ChangeType, ItemType, SyncDirection, SyncEvent, SyncStatus

    long_name = "very-long-client-folder-" + ("x" * 110) + ".pdf"
    long_dbx_path = f"/Projects/2026/{long_name}"
    runner = CliRunner()

    with patch("maestral.daemon.MaestralProxy") as proxy:
        p = proxy.return_value.__enter__.return_value
        p.get_history.return_value = [
            SyncEvent(
                direction=SyncDirection.Up,
                item_type=ItemType.File,
                dbx_path=long_dbx_path,
                dbx_path_lower=long_dbx_path.lower(),
                local_path=str(tmp_path / long_name),
                change_type=ChangeType.Added,
                sync_time=1_700_000_000.0,
                status=SyncStatus.Done,
                size=10,
                completed=10,
            )
        ]
        res_hist = runner.invoke(main, ["history", "-c", m.config_name])
        assert res_hist.exit_code == 0, res_hist.output
        assert long_dbx_path in res_hist.output
        assert "…" not in res_hist.output

        p.list_folder_iterator.return_value = iter(
            [
                [
                    FileMetadata(
                        name=long_name,
                        path_lower=long_dbx_path.lower(),
                        path_display=long_dbx_path,
                        id="id:1",
                        client_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
                        server_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
                        rev="rev1",
                        size=1024,
                        symlink_target=None,
                        shared=False,
                        modified_by=None,
                        is_downloadable=True,
                        content_hash="0" * 64,
                    )
                ]
            ]
        )
        p.excluded_status.return_value = "included"
        res_ls = runner.invoke(main, ["ls", "-l", "-c", m.config_name])
        assert res_ls.exit_code == 0, res_ls.output
        assert long_name in res_ls.output
        assert "…" not in res_ls.output

    long_conf_path = str(tmp_path / ("nested_" * 20) / "maestral.ini")
    with (
        patch("maestral.config.list_configs", return_value=["maestral"]),
        patch("maestral.config.MaestralConfig") as mock_conf,
        patch("maestral.config.MaestralState") as mock_state,
    ):
        mock_conf.return_value.config_path = long_conf_path
        mock_state.return_value.get.return_value = "user@example.com"
        res_cf = runner.invoke(main, ["config-files"])
    assert res_cf.exit_code == 0, res_cf.output
    assert long_conf_path in res_cf.output
    assert "…" not in res_cf.output


def test_status_stopped_daemon(m: Maestral) -> None:
    import json

    runner = CliRunner()
    args = ["status", "-c", m.config_name]
    plain = runner.invoke(main, args)
    assert plain.exit_code == 1
    assert plain.output == "Maestral daemon is not running.\n"
    result = runner.invoke(main, [*args, "--json"])
    assert result.exit_code == 1
    data = json.loads(result.output)
    assert data["status"] == plain.output.strip()
    assert data["error"] == "daemon_unavailable"
    assert not data["connected"] and not data["idle"]


def test_status_json_and_fatal_exit_code(m: Maestral, tmp_path: Path) -> None:
    import json
    from unittest.mock import patch

    from maestral.exceptions import TokenRevokedError
    from maestral.models import SyncDirection, SyncErrorEntry

    runner = CliRunner()
    with patch("maestral.daemon.MaestralProxy") as proxy:
        p = proxy.return_value.__enter__.return_value
        p.get_state.side_effect = lambda sec, key: {
            ("account", "email"): "alice@example.com",
            ("account", "type"): "basic",
            ("account", "usage"): "10% of 2 GB used",
        }[(sec, key)]
        p.get_status_summary.return_value = {
            "status": "Up to date",
            "usage": "10% of 2 GB used",
            "configured": True,
            "starting": False,
            "paused": False,
            "pausing": False,
            "connected": True,
            "idle": True,
            "folder": str(tmp_path),
            "issue_count": 0,
            "can_toggle": True,
        }
        p.sync_errors = []
        p.fatal_errors = []

        res_ok = runner.invoke(main, ["status", "--json", "-c", m.config_name])
        assert res_ok.exit_code == 0, res_ok.output
        data = json.loads(res_ok.output)
        assert data["status"] == "Up to date"
        assert data["account"]["email"] == "alice@example.com"
        assert data["idle"] is True
        assert data["fatal_errors"] == []

        # Fatal error exits non-zero in both JSON and human modes.
        p.fatal_errors = [TokenRevokedError("Token revoked", "Please relink.")]
        p.sync_errors = [
            SyncErrorEntry(
                direction=SyncDirection.Up,
                dbx_path="/bad.txt",
                dbx_path_lower="/bad.txt",
                local_path=str(tmp_path / "bad.txt"),
                title="Sync error",
                message="Failed",
            )
        ]
        res_fatal_json = runner.invoke(main, ["status", "--json", "-c", m.config_name])
        assert res_fatal_json.exit_code == 1
        fatal_data = json.loads(res_fatal_json.output)
        assert fatal_data["fatal_errors"][0]["title"] == "Token revoked"
        assert fatal_data["sync_errors"][0]["dbx_path"] == "/bad.txt"

        res_fatal_text = runner.invoke(main, ["status", "-c", m.config_name])
        assert res_fatal_text.exit_code == 1
        assert "Token revoked" in res_fatal_text.output


def test_activity_reorders_active_first_and_uses_status_summary(m: Maestral) -> None:
    from unittest.mock import PropertyMock, patch

    from Pyro5.errors import ConnectionClosedError
    from rich.progress import Progress

    from maestral.models import ChangeType, ItemType, SyncDirection, SyncEvent, SyncStatus

    def _ev(name: str, status: SyncStatus, completed: int = 0) -> SyncEvent:
        return SyncEvent(
            direction=SyncDirection.Up,
            item_type=ItemType.File,
            dbx_path=f"/{name}",
            dbx_path_lower=f"/{name.lower()}",
            local_path=f"/{name}",
            change_type=ChangeType.Added,
            sync_time=1.0,
            status=status,
            size=100,
            completed=completed,
        )

    frame1 = [
        _ev("a.bin", SyncStatus.Syncing, 50),
        _ev("b.bin", SyncStatus.Queued),
        _ev("c.bin", SyncStatus.Queued),
    ]
    frame2 = [
        _ev("a.bin", SyncStatus.Syncing, 80),
        _ev("c.bin", SyncStatus.Syncing, 20),
        _ev("b.bin", SyncStatus.Queued),
    ]
    observed_orders: list[list[str]] = []
    capture_next = False

    orig_refresh = Progress.refresh

    def _record_refresh(self: Progress) -> None:
        nonlocal capture_next
        if capture_next:
            observed_orders.append([str(t.fields["filename"]) for t in self.tasks])
            capture_next = False
        orig_refresh(self)

    def _mark_frame(_interval: float) -> None:
        nonlocal capture_next
        capture_next = True

    with patch("maestral.daemon.MaestralProxy") as proxy:
        p = proxy.return_value.__enter__.return_value
        p.fatal_errors = []
        type(p).status = PropertyMock(side_effect=AssertionError("activity read m.status"))
        type(p).sync_errors = PropertyMock(side_effect=AssertionError("activity loaded full sync_errors"))
        p.get_status_summary.return_value = {"status": "Syncing...", "issue_count": 2}
        p.get_activity.side_effect = [frame1, frame2, ConnectionClosedError("done")]

        with (
            patch("maestral.cli.cli_info.time.sleep", side_effect=_mark_frame),
            patch.object(Progress, "refresh", _record_refresh),
        ):
            res = CliRunner().invoke(main, ["activity", "-c", m.config_name])

    assert res.exit_code == 0, res.output
    assert observed_orders == [
        ["a.bin", "b.bin", "c.bin"],
        ["a.bin", "c.bin", "b.bin"],
    ]


def test_log_show_follow_streams_and_rejects_external(
    m: Maestral, tmp_path: Path
) -> None:
    from unittest.mock import patch

    logfile = tmp_path / "follow.log"
    rotated = tmp_path / "follow.log.1"
    logfile.write_text("line-1 café\n", encoding="utf-8")

    runner = CliRunner()
    res_conflict = runner.invoke(main, ["log", "show", "-e", "-f", "-c", m.config_name])
    assert res_conflict.exit_code == 1
    assert "Cannot combine" in res_conflict.output

    sleep_calls = 0

    def _sleep_and_append(_interval: float) -> None:
        nonlocal sleep_calls
        sleep_calls += 1
        if sleep_calls == 1:
            # Write first half of a multi-byte UTF-8 character across polls.
            with open(logfile, "ab") as f:
                f.write("line-2 ".encode("utf-8") + "🚀".encode("utf-8")[:2])
        elif sleep_calls == 2:
            with open(logfile, "ab") as f:
                f.write("🚀".encode("utf-8")[2:] + b"\n")
        elif sleep_calls == 3:
            # Simulate log clear + new entry after truncation.
            logfile.write_text("line-3\n", encoding="utf-8")
        elif sleep_calls == 4:
            # Simulate log rotation with a final line on the old inode and a new file.
            with open(logfile, "a", encoding="utf-8") as f:
                f.write("line-4-rotated\n")
            logfile.replace(rotated)
            logfile.write_text("line-5-new\n", encoding="utf-8")
        else:
            raise KeyboardInterrupt

    with (
        patch("maestral.utils.appdirs.get_log_path", return_value=str(logfile)),
        patch("maestral.cli.cli_maintenance.time.sleep", side_effect=_sleep_and_append),
    ):
        res_follow = runner.invoke(main, ["log", "show", "-f", "-c", m.config_name])

    assert res_follow.exit_code == 0, res_follow.output
    assert res_follow.output == (
        "line-1 café\nline-2 🚀\nline-3\nline-4-rotated\nline-5-new\n"
    )


def test_log_follow_exits_cleanly_after_reader_closes(tmp_path: Path) -> None:
    import os
    import subprocess
    import sys

    log = tmp_path / "follow.log"
    log.write_text("a short buffered write\n")
    # Model a downstream command such as head exiting before the next write.
    # Only a real interpreter shutdown exercises the final stdout flush.
    reader, writer = os.pipe()
    os.close(reader)
    with os.fdopen(writer, "wb") as pipe:
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys; from maestral.cli.cli_maintenance import _follow_log; _follow_log(sys.argv[1])",
                str(log),
            ],
            stdout=pipe,
            stderr=subprocess.PIPE,
            timeout=15,
            check=False,
        )
    assert result.returncode == 0, result.stderr
    assert b"BrokenPipeError" not in result.stderr
