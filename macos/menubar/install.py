"""Build and install the native companion in the current user's Applications folder."""

import argparse
import os
import plistlib
import shutil
import subprocess
import sys
import tempfile
from importlib.metadata import version
from pathlib import Path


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
        with (app / "Contents/Info.plist").open("rb") as f:
            if plistlib.load(f).get("CFBundleIdentifier") != bundle:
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
