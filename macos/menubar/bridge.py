"""Read status and operate the existing sync daemon for the native menu."""

import configparser
import json
import os
import sys

from Pyro5 import config as pyro_config

from maestral.daemon import CommunicationError, MaestralProxy, is_running
from maestral.utils.appdirs import get_conf_path, get_log_path


def main(action: str) -> None:
    pyro_config.COMMTIMEOUT = 20
    profile = "maestral"
    result = {
        "status": "Sync service offline",
        "folder": "",
        "log": get_log_path("maestral", f"{profile}.log", create=False),
    }
    try:
        with MaestralProxy(profile, fallback=False) as daemon:
            if action == "pause":
                daemon.stop_sync()
            elif action == "resume":
                if not daemon.fatal_errors:
                    daemon.start_sync()
            elif action != "status":
                raise ValueError(f"Unknown action: {action}")

            folder = daemon.get_conf("sync", "path")
            fatal = daemon.fatal_errors
            issues = daemon.sync_errors
            result.update(
                folder=folder if folder and os.path.isdir(folder) else "",
                status=fatal[0].title if fatal else daemon.status,
                paused=daemon.paused,
                connected=daemon.connected,
                issueCount=len(issues) + len(fatal),
                canToggle=not fatal and bool(daemon.get_conf("auth", "account_id")) and bool(folder),
            )
    except CommunicationError:
        if is_running(profile):
            result["status"] = "Waiting for sync service"
        # The live daemon owns its config. Read the saved path without instantiating
        # UserConfig, whose initializer can write changes back to disk.
        config = configparser.ConfigParser(interpolation=None)
        try:
            config.read(get_conf_path("maestral", f"{profile}.ini", create=False))
            path = config.get("sync", "path", fallback="")
            result["folder"] = path if os.path.isdir(path) else ""
        except configparser.Error:
            pass
    except Exception as exc:
        result["status"] = str(exc) or type(exc).__name__
    print(json.dumps(result))


if __name__ == "__main__":
    main(sys.argv[1])
