"""Read status and operate the existing sync daemon for the native menu."""

import configparser
import json
import os
import subprocess
import sys

from Pyro5 import config as pyro_config

from maestral.constants import BUNDLE_ID
from maestral.daemon import CommunicationError, MaestralProxy, is_running, wait_for_startup
from maestral.utils.appdirs import get_autostart_path, get_conf_path, get_log_path


def main(action: str) -> None:
    pyro_config.COMMTIMEOUT = 20
    profile = "maestral"
    label = f"{BUNDLE_ID}-daemon.{profile}"
    job = f"gui/{os.getuid()}/{label}"
    has_login_agent = os.path.isfile(get_autostart_path(f"{label}.plist", create=False))
    log_path = get_log_path("maestral", f"{profile}.log", create=False)
    result = {
        "status": "Sync service offline",
        "folder": "",
        "log": log_path if os.path.isfile(log_path) else "",
    }
    try:
        if action == "start":
            if not has_login_agent:
                raise RuntimeError("Enable daemon start on login for this profile first.")
            # A service the user stopped remains stopped until they select Start.
            subprocess.run(["/bin/launchctl", "kickstart", job], check=True, capture_output=True, timeout=10)
            wait_for_startup(profile, timeout=10)
            action = "status"
        with MaestralProxy(profile, fallback=False) as daemon:
            if action == "pause":
                daemon.stop_sync()
            elif action == "resume":
                if not daemon.fatal_errors:
                    daemon.start_sync()
            elif action != "status":
                raise ValueError(f"Unknown action: {action}")

            try:
                state = daemon.get_status_summary()
            except AttributeError as exc:
                raise RuntimeError("Update and restart the sync service to connect this menu.") from exc
            folder = state["folder"]
            has_folder = bool(folder) and os.path.isdir(folder)
            result.update(
                folder=folder if has_folder else "",
                status=state["status"],
                paused=state["paused"],
                connected=state["connected"],
                issueCount=state["issue_count"],
                canToggle=state["can_toggle"] and (not state["paused"] or has_folder),
            )
    except CommunicationError:
        if is_running(profile):
            result["status"] = "Waiting for sync service"
        elif has_login_agent:
            try:
                job_status = subprocess.run(
                    ["/bin/launchctl", "print", job],
                    check=False,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=5,
                )
                result["canStart"] = job_status.returncode == 0
            except OSError, subprocess.TimeoutExpired:
                result["canStart"] = False
        # The live daemon owns its config. Read the saved path without instantiating
        # UserConfig, whose initializer can write changes back to disk.
        config = configparser.ConfigParser(interpolation=None)
        try:
            config.read(get_conf_path("maestral", f"{profile}.ini", create=False))
            path = config.get("sync", "path", fallback="")
            result["folder"] = path if os.path.isdir(path) else ""
        except OSError, configparser.Error:
            pass
    except Exception as exc:
        result["status"] = str(exc) or type(exc).__name__
    print(json.dumps(result))


if __name__ == "__main__":
    main(sys.argv[1])
