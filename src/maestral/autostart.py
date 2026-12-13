"""
This module handles starting the maestral daemon on user login and supports multiple
platform specific backends such as launchd or systemd.

Note that launchd agents will not show as "login items" in macOS system preferences. As
a result, the user does not have a convenient UI to remove Maestral autostart entries
manually outside Maestral itself. Login items however only support app bundles and
provide no option to pass command line arguments to the app. They would therefore
neither support pip installed packages nor multiple configurations.
"""

from __future__ import annotations

import configparser

# system imports
import os
import os.path as osp
import plistlib
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from enum import Enum
from pathlib import Path
from typing import Any

from importlib.metadata import PackageNotFoundError, files

from .constants import BUNDLE_ID, ENV, FROZEN, IS_LINUX, IS_MACOS
from .exceptions import MaestralApiError

# local imports
from .utils.appdirs import get_conf_path, get_data_path, get_home_dir
from .utils.integration import cat


class SupportedImplementations(Enum):
    """Enumeration of supported implementations"""

    systemd = "systemd"
    launchd = "launchd"
    xdg_desktop = "xdg_desktop"


def _systemd_quote_arg(arg: str, *, allow_specifiers: bool = False) -> str:
    """Quotes an argument for systemd ExecStart/ExecStop directives."""
    escaped = arg if allow_specifiers else arg.replace("%", "%%")
    if not escaped or any(ch.isspace() or ch in "\"'\\;" for ch in escaped):
        escaped = escaped.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    return escaped


def _format_systemd_command(args: list[str], *, specifier_indices: set[int] | None = None) -> str:
    spec_idx = specifier_indices or set()
    return " ".join(
        _systemd_quote_arg(arg, allow_specifiers=(i in spec_idx))
        for i, arg in enumerate(args)
    )


def _write_file_atomic(destination: str, data: bytes) -> None:
    """Atomically writes ``data`` to ``destination`` via a sibling temp file."""
    parent = osp.dirname(destination) or "."
    os.makedirs(parent, exist_ok=True)
    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(dir=parent, delete=False) as tmp:
            tmp_path = tmp.name
            tmp.write(data)
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(tmp_path, destination)
        tmp_path = None
    finally:
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


class AutoStartBase:
    """Base class for autostart backends"""

    def enable(self) -> None:
        """Enable autostart. Must be implemented in subclass."""
        raise NotImplementedError("No supported implementation")

    def disable(self) -> None:
        """Disable autostart. Must be implemented in subclass."""
        raise NotImplementedError("No supported implementation")

    @property
    def enabled(self) -> bool:
        """Returns the enabled status as bool. Must be implemented in subclass."""
        return False


class AutoStartSystemd(AutoStartBase):
    """Autostart backend for systemd

    :param service_name: Name of systemd service.
    :param start_cmd: Absolute path to executable and optional program arguments.
    :param unit_dict: Dictionary of additional keys and values for the Unit section.
    :param service_dict: Dictionary of additional keys and values for the Service
        section.
    :param install_dict: Dictionary of additional keys and values for the "Install"
        section.
    """

    def __init__(
        self,
        service_name: str,
        start_cmd: str,
        unit_dict: dict[str, str] | None = None,
        service_dict: dict[str, str] | None = None,
        install_dict: dict[str, str] | None = None,
    ) -> None:
        super().__init__()

        # strip any instance specifiers from template service name
        filename = re.sub(r'@[^"]*\.service', "@.service", service_name)

        self.service_name = service_name
        self.destination = get_data_path(osp.join("systemd", "user"), filename)

        self.service_config = configparser.ConfigParser(interpolation=None)
        # set to preserve key casing
        self.service_config.optionxform = str  # type: ignore

        self.service_config.add_section("Unit")
        self.service_config.add_section("Service")
        self.service_config.add_section("Install")

        # fill out some default values for a minimum systemd unit
        self.service_config["Service"]["Type"] = "exec"
        self.service_config["Service"]["ExecStart"] = start_cmd
        self.service_config["Install"]["WantedBy"] = "default.target"

        # update with user-specified dicts
        if unit_dict:
            self.service_config["Unit"].update(unit_dict)
        if service_dict:
            self.service_config["Service"].update(service_dict)
        if install_dict:
            self.service_config["Install"].update(install_dict)

    def _write_unit_file(self) -> None:
        import io

        buf = io.StringIO()
        self.service_config.write(buf)
        _write_file_atomic(self.destination, buf.getvalue().encode("utf-8"))

    def enable(self) -> None:
        self._write_unit_file()
        reload_res = subprocess.run(
            ["systemctl", "--user", "daemon-reload"],
            check=False,
            capture_output=True,
            text=True,
        )
        if reload_res.returncode != 0:
            detail = (
                (reload_res.stderr or reload_res.stdout or "").strip()
                or f"exit {reload_res.returncode}"
            )
            raise MaestralApiError("Could not reload systemd user daemon", detail)

        res = subprocess.run(
            ["systemctl", "--user", "enable", self.service_name],
            check=False,
            capture_output=True,
            text=True,
        )

        if res.returncode != 0:
            detail = (res.stderr or res.stdout or "").strip() or f"exit {res.returncode}"
            raise MaestralApiError("Could not enable autostart", detail)

    def disable(self) -> None:
        res = subprocess.run(
            ["systemctl", "--user", "disable", self.service_name],
            check=False,
            capture_output=True,
            text=True,
        )

        if res.returncode != 0:
            detail = (res.stderr or res.stdout or "").strip() or f"exit {res.returncode}"
            raise MaestralApiError("Could not disable autostart", detail)

    @property
    def enabled(self) -> bool:
        """Checks if the systemd service is enabled."""
        res = subprocess.call(
            ["systemctl", "--user", "--quiet", "is-enabled", self.service_name]
        )
        return res == 0


class AutoStartLaunchd(AutoStartBase):
    """Autostart backend for launchd

    :param launchd_id: Identifier for the launchd job, e.g., "com.google.calendar".
    :param start_cmd: Absolute path to executable and optional program arguments.
    :param kwargs: Additional key, value pairs to add to plist. Values may be strings,
        booleans, lists or dictionaries.
    """

    def __init__(self, launchd_id: str, start_cmd: list[str], **kwargs: Any) -> None:
        super().__init__()
        filename = launchd_id + ".plist"

        self.path = osp.join(get_home_dir(), "Library", "LaunchAgents")
        self.destination = osp.join(self.path, filename)

        self.plist_dict: dict[str, Any] = {
            "Label": launchd_id,
            "ProcessType": "Interactive",
            "RunAtLoad": True,
            "ProgramArguments": start_cmd,
        }

        self.plist_dict.update(kwargs)

    def enable(self) -> None:
        try:
            with open(self.destination, "rb") as f:
                previous = plistlib.load(f)
        except FileNotFoundError:
            previous = {}
        except plistlib.InvalidFileException as exc:
            raise MaestralApiError("Could not refresh autostart", "Unreadable launchd settings.") from exc
        if not isinstance(previous, dict) or (
            previous and previous.get("Label") != self.plist_dict["Label"]
        ):
            raise MaestralApiError("Could not refresh autostart", "Unexpected launchd job label.")

        # Refresh the executable and supervision policy. Retain local log paths,
        # environment additions and the chosen restart interval.
        previous.pop("Program", None)
        previous.pop("Disabled", None)
        config = {**previous, **self.plist_dict}
        if "EnvironmentVariables" in previous:
            config["EnvironmentVariables"] = {
                **previous["EnvironmentVariables"],
                **self.plist_dict.get("EnvironmentVariables", {}),
            }
        if "ThrottleInterval" in previous:
            config["ThrottleInterval"] = previous["ThrottleInterval"]
        _write_file_atomic(self.destination, plistlib.dumps(config, sort_keys=False))

    def disable(self) -> None:
        try:
            os.unlink(self.destination)
        except FileNotFoundError:
            pass

    @property
    def enabled(self) -> bool:
        """Checks if the launchd plist exists in ~/Library/LaunchAgents."""
        return os.path.isfile(self.destination)


class AutoStartXDGDesktop(AutoStartBase):
    """Autostart backend for XDG desktop entries

    Used to start a GUI on user login for most Linux desktops. For a full
    specifications, please see:

    https://specifications.freedesktop.org/desktop-entry-spec/desktop-entry-spec-latest.html

    :param app_name: Name of application.
    :param start_cmd: Executable on $PATH or absolute path to executable and optional
        program arguments.
    :param filename: Name of desktop entry file. If not given, the application name will
        be used.
    :param kwargs: Additional key, value pairs to be used in the desktop entries. Values
        must be strings and may not contain "=", otherwise no additional validation will
        be performed.
    """

    def __init__(
        self, app_name: str, start_cmd: str, filename: str | None, **kwargs: str
    ) -> None:
        super().__init__()

        # create desktop file content
        self.config = configparser.ConfigParser(interpolation=None)
        # set to preserve key casing
        self.config.optionxform = str  # type: ignore

        self.config["Desktop Entry"] = {
            "Version": "1.0",
            "Type": "Application",
            "Name": app_name,
            "Exec": start_cmd,
        }
        self.config["Desktop Entry"].update(kwargs)

        filename = filename or f"{app_name}.desktop"
        self.destination = get_conf_path("autostart", filename)

    def enable(self) -> None:
        try:
            with open(self.destination, "w") as f:
                self.config.write(f, space_around_delimiters=False)

            st = os.stat(self.destination)
            os.chmod(self.destination, st.st_mode | stat.S_IEXEC)

        except Exception as exc:
            raise MaestralApiError(
                "Could not enable autostart", str(exc) or type(exc).__name__
            )

    def disable(self) -> None:
        try:
            os.unlink(self.destination)
        except (FileNotFoundError, NotADirectoryError):
            pass
        except Exception as exc:
            raise MaestralApiError(
                "Could not disable autostart", str(exc) or type(exc).__name__
            )

    @property
    def enabled(self) -> bool:
        """Checks if the XDG desktop entry exists in ~/.config/autostart."""
        return os.path.isfile(self.destination)


def get_available_implementation() -> SupportedImplementations | None:
    """Returns the supported implementation depending on the platform."""
    if IS_MACOS:
        return SupportedImplementations.launchd
    if IS_LINUX:
        if osp.isdir("/run/systemd/system"):
            return SupportedImplementations.systemd
        init_command = cat(Path("/proc/1/comm"))
        if init_command is not None and b"systemd" in init_command:
            return SupportedImplementations.systemd
    return None


def get_command_path(dist: str, command: str) -> str:
    """
    Returns the path to a command line script. Tries to check dist_files first, falls
    back to :meth:`shutil.which` otherwise.

    :param dist: The distribution which installed the command line script.
    :param command: The command.
    """
    try:
        dist_files = files(dist)
    except PackageNotFoundError:
        # we may have had installation issues
        dist_files = []

    path: os.PathLike[str] | None

    if dist_files:
        try:
            rel_path = next(p for p in dist_files if p.match(f"**/bin/{command}"))
            path = rel_path.locate()
        except StopIteration:
            path = None
    else:
        path = None

    if isinstance(path, Path):
        # resolve any symlinks and “..” components
        path = path.resolve()

    if path and osp.isfile(path):
        return str(path)
    else:
        return shutil.which(command) or ""


class AutoStart:
    """Starts Maestral on user log-in

    Creates auto-start files in the appropriate system location to automatically start
    Maestral when the user logs in. Different backends are used depending on the
    platform.

    :param config_name: Name of Maestral config.
    """

    _impl: AutoStartBase

    def __init__(self, config_name: str) -> None:
        self.implementation = get_available_implementation()
        orig_config_name = config_name

        # When using systemd, infer the config name from service name.
        if self.implementation == SupportedImplementations.systemd:
            config_name = "%i"

        if FROZEN:
            start_cmd = [
                sys.executable,
                "--cli",
                "start",
                "--foreground",
                "--config-name",
                config_name,
            ]
            stop_cmd = [sys.executable, "--cli", "stop", "--config-name", config_name]
        else:
            command_location = get_command_path("maestral", "maestral")
            start_cmd = [
                command_location,
                "start",
                "--foreground",
                "--config-name",
                config_name,
            ]
            stop_cmd = [command_location, "stop", "--config-name", config_name]

        if self.implementation == SupportedImplementations.launchd:
            self._impl = AutoStartLaunchd(
                f"{BUNDLE_ID}-daemon.{config_name}",
                start_cmd,
                KeepAlive={"SuccessfulExit": False},
                ThrottleInterval=10,
                EnvironmentVariables=ENV,
                AssociatedBundleIdentifiers=[BUNDLE_ID if FROZEN else "org.maestral2.menubar"],
            )

        elif self.implementation == SupportedImplementations.systemd:
            notify_failure = (
                "if [ ${SERVICE_RESULT} != success ]; "
                "then notify-send Maestral 'Daemon failed: ${SERVICE_RESULT}'; "
                "fi"
            )

            self._impl = AutoStartSystemd(
                service_name=f"maestral-daemon@{orig_config_name}.service",
                start_cmd=_format_systemd_command(
                    start_cmd, specifier_indices={len(start_cmd) - 1}
                ),
                unit_dict={"Description": "Maestral daemon for the config %i"},
                service_dict={
                    "Type": "notify",
                    "WatchdogSec": "30",
                    "Restart": "on-failure",
                    "RestartSec": "10",
                    "ExecStop": _format_systemd_command(
                        stop_cmd, specifier_indices={len(stop_cmd) - 1}
                    ),
                    "ExecStopPost": f'/usr/bin/env bash -c "{notify_failure}"',
                    "Environment": " ".join(
                        _systemd_quote_arg(f"{k}={v}") for k, v in ENV.items()
                    ),
                },
            )

        else:
            self._impl = AutoStartBase()

    @property
    def enabled(self) -> bool:
        """True if autostart is enabled, False otherwise."""
        return self._impl.enabled

    @enabled.setter
    def enabled(self, value: bool) -> None:
        """Setter: enabled."""
        if value:
            self.enable()
        else:
            self.disable()

    def toggle(self) -> None:
        """Toggles autostart on or off."""
        self.enabled = not self.enabled

    def enable(self) -> None:
        """Enable or refresh autostart configuration."""
        self._impl.enable()

    def disable(self) -> None:
        """Disable autostart."""
        if not self.enabled:
            return
        self._impl.disable()
