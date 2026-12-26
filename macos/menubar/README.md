# Maestral2 for the macOS menu bar

From the fork checkout, run the installer with the Python environment that contains Maestral2. The build uses Apple's Swift compiler from the Xcode Command Line Tools.

```sh
mamba run -n py15 python macos/menubar/install.py --login
```

This installs `~/Applications/Maestral2.app` and opens it at login. The menu displays the default profile's status and sync issue count, starts a stopped login service, pauses and resumes syncing, and opens the configured Dropbox folder or sync log. If you quit the menu, the separate sync daemon continues running. Reopen the app in Finder to restore the menu.

A checkmark means the folder is up to date. Choose **Recent Changes** to see the last five changes and select an available item to reveal it in Finder. If a sync issue appears, click the issue count for details. Run `maestral status` for the full list.

Run `maestral start` in Terminal to link Dropbox and choose a folder for the default profile. Enable daemon autostart with `maestral autostart -Y`. If the service is stopped, select **Start Sync Service** to load the login job immediately. The menu connects to the daemon over its local socket. When you move the Python environment or upgrade the companion, rerun the installer with the desired interpreter.

The clock icon appears while the menu checks status or starts syncing. The menu
refreshes every few seconds during startup. When the service is up to date,
the menu checks the sync log timestamp every 30 seconds and skips launching
Python if the log is unchanged. It requests live status again after about two
minutes, sooner if the log changes or you open the menu. Background menu
checks stop while the displays sleep and resume with a fresh status check
when they wake. The sync service continues running independently.

If the menu helper fails, choose **Show Details…** for the error and recovery
steps. You can still open the last known Dropbox folder and sync log. If the
Python environment moved, reinstall the menu from the checkout using the new
environment. This leaves the sync service and account settings in place.
