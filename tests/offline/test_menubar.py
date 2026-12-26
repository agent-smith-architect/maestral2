import json
import plistlib
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from macos.menubar import bridge, install


def test_menu_startup_skips_package_metadata_and_icon() -> None:
    # Exercise a fresh process. Other tests have already imported the full daemon.
    probe = """
import sys
from macos.menubar import bridge
assert "maestral.constants" not in sys.modules
from maestral import constants
assert bridge.BUNDLE_ID == constants.BUNDLE_ID
assert constants.APP_ICON_PATH.is_file()
"""
    subprocess.run(
        [sys.executable, "-c", probe],
        cwd=Path(__file__).resolve().parents[2],
        check=True,
        timeout=20,
    )


def test_menu_waits_for_a_running_service(capsys: pytest.CaptureFixture[str]) -> None:
    with (
        patch.object(bridge, "MaestralProxy", side_effect=bridge.CommunicationError),
        patch.object(bridge, "is_running", return_value=True),
    ):
        bridge.main("details")
    state = json.loads(capsys.readouterr().out)
    assert state["starting"] and not state.get("canStart")


def test_menu_offline_unlinked_profile(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    config = tmp_path / "profile.ini"
    saved = f"[auth]\naccount_id =\n[sync]\npath = {tmp_path}\n"
    config.write_text(saved)
    with (
        patch.object(bridge, "get_conf_path", return_value=str(config)),
        patch.object(bridge, "get_autostart_path", return_value=str(config)),
        patch.object(bridge, "MaestralProxy", side_effect=bridge.CommunicationError),
        patch.object(bridge, "is_running", return_value=False),
        patch.object(bridge, "_launchctl") as launch,
    ):
        bridge.main("status")
    state = json.loads(capsys.readouterr().out)
    assert "maestral auth link" in state["status"]
    assert not state["canStart"]
    assert state["folder"] == str(tmp_path)
    assert config.read_text() == saved
    launch.assert_not_called()


@pytest.mark.parametrize(
    ("settings", "message", "can_start"),
    [
        (None, "maestral auth link", False),
        ("[auth]\naccount_id = linked\n[sync]\npath = \n", "maestral start", False),
        ("[auth]\naccount_id = linked\n[sync]\npath = /unmounted\n", "offline", True),
        ("invalid config", "Couldn’t read", False),
    ],
)
def test_offline_menu_requires_complete_setup(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], settings: str | None, message: str, can_start: bool
) -> None:
    login = tmp_path / "login.plist"
    login.touch()
    config = tmp_path / "profile.ini"
    if settings is not None:
        config.write_text(settings)
    with (
        patch.object(bridge, "get_conf_path", return_value=str(config)),
        patch.object(bridge, "get_autostart_path", return_value=str(login)),
        patch.object(bridge, "MaestralProxy", side_effect=bridge.CommunicationError),
        patch.object(bridge, "is_running", return_value=False),
    ):
        bridge.main("status")
    state = json.loads(capsys.readouterr().out)
    assert message in state["status"]
    assert state["canStart"] is can_start
    assert config.exists() is (settings is not None)


def test_menu_reports_pending_pause_and_unlink(capsys: pytest.CaptureFixture[str]) -> None:
    summary = {
        "status": "Pausing...", "starting": False, "configured": True,
        "paused": False, "pausing": True, "folder": "", "connected": True,
        "can_toggle": False, "issue_count": 0,
    }
    with patch.object(bridge, "MaestralProxy") as proxy:
        proxy.return_value.__enter__.return_value.get_status_summary.return_value = summary
        bridge.main("status")
        state = json.loads(capsys.readouterr().out)
        assert state["pausing"] and not state["canToggle"]

        summary.update(configured=False, pausing=False, connected=False, usage="old")
        bridge.main("status")
        state = json.loads(capsys.readouterr().out)
        assert "maestral auth link" in state["status"]
        assert not state["usage"] and state["recent"] == []


def test_menu_action_error_includes_detail_and_log(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    log_file = tmp_path / "sync.log"
    log_file.touch()
    with (
        patch.object(bridge, "get_log_path", return_value=str(log_file)),
        patch.object(bridge, "MaestralProxy") as proxy,
    ):
        proxy.return_value.__enter__.return_value.stop_sync.side_effect = RuntimeError("Busy")
        bridge.main("pause")
    state = json.loads(capsys.readouterr().out)
    assert "pause" in state["status"]
    assert state["errorDetail"] == "Busy" and state["log"] == str(log_file)
    assert not state.get("canToggle")


@pytest.mark.parametrize("action", ["start", "pause", "resume", "status", "details"])
def test_menu_lost_reply_only_alerts_for_actions(
    action: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    login = tmp_path / "login.plist"
    login.touch()
    config = tmp_path / "profile.ini"
    config.write_text(f"[auth]\naccount_id = linked\n[sync]\npath = {tmp_path}\n")
    with (
        patch.object(bridge, "get_conf_path", return_value=str(config)),
        patch.object(bridge, "get_autostart_path", return_value=str(login)),
        patch.object(bridge, "_launchctl") as launch,
        patch.object(bridge, "wait_for_startup"),
        patch.object(bridge, "is_running", return_value=True),
        patch.object(bridge, "MaestralProxy") as proxy,
    ):
        launch.return_value.returncode = 0
        daemon = proxy.return_value.__enter__.return_value
        daemon.fatal_errors = []
        # The command may already have succeeded when its status reply is lost.
        daemon.get_status_summary.side_effect = bridge.CommunicationError("lost connection")
        bridge.main(action)
    state = json.loads(capsys.readouterr().out)
    assert state["starting"] and not state["canStart"]
    assert state["folder"] == str(tmp_path)
    if action in ("status", "details"):
        assert "errorDetail" not in state
    else:
        assert action in state["errorDetail"].lower()


def test_login_item_identifies_menu_app(tmp_path: Path) -> None:
    with (
        patch.object(Path, "home", return_value=tmp_path),
        patch.object(sys, "platform", "darwin"),
        patch.object(sys, "argv", ["install.py", "--login"]),
        patch.object(install.subprocess, "run"),
    ):
        install.main()
    name = "org.maestral2.menubar"
    agent = tmp_path / "Library" / "LaunchAgents" / f"{name}.plist"
    settings = plistlib.loads(agent.read_bytes())
    assert settings["AssociatedBundleIdentifiers"] == [name]
    assert settings["RunAtLoad"]
