"""Read status and operate the existing sync daemon for the native menu."""

import json
import os
import sys

from Pyro5 import config as pyro_config

from maestral.config import MaestralConfig
from maestral.daemon import CommunicationError, MaestralProxy
from maestral.utils.appdirs import get_log_path


def main(action: str) -> None:
    pyro_config.COMMTIMEOUT = 20
    profile = "maestral"
    folder = MaestralConfig(profile).get("sync", "path")
    result = {
        "status": "Sync service offline",
        "folder": folder if folder and os.path.isdir(folder) else "",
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

            fatal = daemon.fatal_errors
            issues = daemon.sync_errors
            result.update(
                status=fatal[0].title if fatal else daemon.status,
                paused=daemon.paused,
                connected=daemon.connected,
                issueCount=len(issues) + len(fatal),
                canToggle=not fatal and not daemon.pending_link and bool(result["folder"]),
            )
    except CommunicationError:
        pass
    except Exception as exc:
        result["status"] = str(exc) or type(exc).__name__
    print(json.dumps(result))


if __name__ == "__main__":
    main(sys.argv[1])
