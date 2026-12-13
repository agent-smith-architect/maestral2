"""Build and install the native companion in the current user's Applications folder."""

import argparse
import os
import plistlib
import shutil
import subprocess
import sys
import tempfile
import time
from importlib.metadata import version
from pathlib import Path


def quit_installed_menu(app: Path, identifier: str) -> None:
    """Stop only this user's installed companion so Launch Services opens the new binary."""
    from ctypes import CDLL
    from ctypes.util import find_library

    from rubicon.objc import ObjCClass

    CDLL(find_library("AppKit"))
    applications = ObjCClass("NSRunningApplication")
    for running in applications.runningApplicationsWithBundleIdentifier(identifier):
        if Path(str(running.bundleURL.path)).resolve() != app.resolve():
            continue
        pid = running.processIdentifier
        if not running.terminate():
            raise RuntimeError(f"Could not quit {app}. Quit the menu and retry.")
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(f"{app} is still running. Quit the menu and retry.")


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--login", action="store_true", help="also open the menu at login")
    args = cli.parse_args()
    source = Path(__file__).resolve().parent
    apps = Path.home() / "Applications"
    app = apps / "Maestral2.app"
    bundle = "org.maestral2.menubar"
    release = version("maestral")

    if sys.platform != "darwin":
        cli.error("The menu bar requires macOS.")
    if app.exists():
        try:
            with (app / "Contents/Info.plist").open("rb") as f:
                info = plistlib.load(f)
        except (OSError, ValueError, plistlib.InvalidFileException) as exc:
            cli.error(f"Cannot identify the existing app at {app}. Move it aside and retry. {exc}")
        if not isinstance(info, dict) or info.get("CFBundleIdentifier") != bundle:
            cli.error(f"{app} belongs to another application.")

    apps.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=apps) as tmp:
        staged = Path(tmp) / app.name
        contents = staged / "Contents"
        (contents / "MacOS").mkdir(parents=True)
        (contents / "Resources").mkdir()
        subprocess.run(
            ["xcrun", "swiftc", "-O", str(source / "main.swift"), "-o", str(contents / "MacOS/Maestral2")],
            check=True,
        )
        shutil.copy2(source / "bridge.py", contents / "Resources")
        with (contents / "Info.plist").open("wb") as f:
            plistlib.dump(
                {
                    "CFBundleIdentifier": bundle,
                    "CFBundleName": "Maestral2",
                    "CFBundleExecutable": "Maestral2",
                    "CFBundlePackageType": "APPL",
                    "CFBundleShortVersionString": release,
                    "CFBundleVersion": release,
                    "LSUIElement": True,
                    "LSMultipleInstancesProhibited": True,
                    "NSHighResolutionCapable": True,
                    "MaestralPython": sys.executable,
                },
                f,
            )
        subprocess.run(["codesign", "--force", "--sign", "-", str(staged)], check=True)
        old = Path(tmp) / "previous.app"
        if app.exists():
            quit_installed_menu(app, bundle)
            app.rename(old)
        try:
            staged.rename(app)
        except OSError:
            if old.exists():
                old.rename(app)
            raise

    if args.login:
        agents = Path.home() / "Library/LaunchAgents"
        agents.mkdir(parents=True, exist_ok=True)
        plist = agents / f"{bundle}.plist"
        domain = f"gui/{os.getuid()}"
        with tempfile.NamedTemporaryFile(dir=agents, delete=False) as f:
            plistlib.dump(
                {
                    "Label": bundle,
                    "AssociatedBundleIdentifiers": [bundle],
                    "RunAtLoad": True,
                    "ProgramArguments": ["/usr/bin/open", "-gj", str(app)],
                },
                f,
            )
        os.replace(f.name, plist)
        subprocess.run(
            ["launchctl", "bootout", f"{domain}/{bundle}"],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(["launchctl", "bootstrap", domain, str(plist)], check=True)
    else:
        subprocess.run(["open", "-gj", str(app)], check=True)
    print(app)


if __name__ == "__main__":
    main()
