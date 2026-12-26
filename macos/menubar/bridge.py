"""Read status and operate the existing sync daemon for the native menu."""

import json
import os
import subprocess
import sys

from Pyro5 import config as pyro_config

from maestral._platform import BUNDLE_ID
from maestral.daemon import CommunicationError, MaestralProxy, is_running, wait_for_startup
from maestral.utils.appdirs import get_autostart_path, get_conf_path, get_log_path


LINK_INSTRUCTIONS = "Run maestral auth link in Terminal"
SETUP_INSTRUCTIONS = "Run maestral start in Terminal to finish setup"


def _launchctl(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["/bin/launchctl", *args], check=False, capture_output=True, text=True, timeout=10
    )


def main(action: str) -> None:
    pyro_config.COMMTIMEOUT = 20
    profile = "maestral"
    label = f"{BUNDLE_ID}-daemon.{profile}"
    job = f"gui/{os.getuid()}/{label}"
    agent_path = get_autostart_path(f"{label}.plist", create=False)
    has_login_agent = os.path.isfile(agent_path)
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
            if _launchctl("print", job).returncode:
                started = _launchctl("bootstrap", f"gui/{os.getuid()}", agent_path)
            else:
                started = _launchctl("kickstart", job)
            if started.returncode:
                raise RuntimeError(started.stderr.strip() or "launchd could not start the sync service.")
            wait_for_startup(profile, timeout=10)
        with MaestralProxy(profile, fallback=False) as daemon:
            if action == "pause":
                daemon.stop_sync()
            elif action == "resume":
                if not daemon.fatal_errors:
                    daemon.start_sync()
            elif action not in ("start", "status", "details"):
                raise ValueError(f"Unknown action: {action}")

            options = {"include_details": True} if action == "details" else {}
            try:
                state = daemon.get_status_summary(**options)
            except TypeError as exc:
                # A running 2.2.1 or 2.3.0 daemon only has the summary.
                if "include_details" not in str(exc):
                    raise
                state = daemon.get_status_summary()
            except AttributeError as exc:
                raise RuntimeError("Update and restart the sync service to connect this menu.") from exc
            folder = state["folder"]
            has_folder = bool(folder) and os.path.isdir(folder)
            result.update(
                folder=folder if has_folder else "",
                status=state["status"],
                idle=state.get("idle"),
                usage=state.get("usage"),
                recent=state.get("recent"),
                issues=state.get("issues"),
                starting=state.get("starting"),
                pausing=state.get("pausing"),
                paused=state["paused"],
                connected=state["connected"],
                issueCount=state["issue_count"],
                canToggle=state["can_toggle"] and (not state["paused"] or has_folder),
            )
            if state.get("configured") is False and not state.get("starting") and not state["issue_count"]:
                result.update(status=LINK_INSTRUCTIONS, usage=None, recent=[], canToggle=False)
    except CommunicationError:
        import configparser

        waiting = is_running(profile)
        if waiting:
            result.update(status="Waiting for sync service", starting=True)
        result["canStart"] = False
        # The live daemon owns its config. Read the saved path without instantiating
        # UserConfig, whose initializer can write changes back to disk.
        config = configparser.ConfigParser(interpolation=None)
        try:
            with open(get_conf_path("maestral", f"{profile}.ini", create=False), encoding="utf-8") as f:
                config.read_file(f)
            path = config.get("sync", "path", fallback="")
            result["folder"] = path if os.path.isdir(path) else ""
            if not waiting:
                if not config.get("auth", "account_id", fallback=""):
                    result["status"] = LINK_INSTRUCTIONS
                elif not path:
                    result["status"] = SETUP_INSTRUCTIONS
                else:
                    result["canStart"] = has_login_agent
        except FileNotFoundError:
            if not waiting:
                result["status"] = LINK_INSTRUCTIONS
        except OSError, UnicodeError, configparser.Error:
            if not waiting:
                result.update(
                    status="Couldn’t read sync settings",
                    errorDetail="Check the default Maestral profile with maestral config-files.",
                )
        if action in ("start", "pause", "resume"):
            # The daemon may have acted before the connection dropped.
            result.setdefault(
                "errorDetail",
                f"The sync service didn’t confirm the {action} request. "
                "Reopen the menu to check sync status before trying again.",
            )
    except Exception as exc:
        result["status"] = {
            "start": "Couldn’t start the sync service",
            "pause": "Couldn’t pause sync",
            "resume": "Couldn’t resume sync",
        }.get(action, "Couldn’t read sync status")
        result["errorDetail"] = str(exc) or type(exc).__name__
    # Unix filenames in an issue can contain undecodable bytes. Replace unpaired
    # surrogates for display so one filename cannot break the whole menu.
    print(json.dumps(result, ensure_ascii=False).encode("utf-8", "replace").decode("utf-8"))


if __name__ == "__main__":
    main(sys.argv[1])
