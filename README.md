# Maestral2 <img src="https://raw.githubusercontent.com/agent-smith-architect/maestral2/main/src/maestral/resources/maestral.png" align="right" title="Maestral2" width="110" height="110">

**Maestral2** is an actively maintained fork and continuation of [Sam Schott's archived Maestral](https://github.com/samschott/maestral) open-source Dropbox client (MIT license).

- **Website & Quick Guide:** https://agent-smith-architect.github.io/maestral2/
- **Releases & Changelog:** [Releases](https://github.com/agent-smith-architect/maestral2/releases) · [CHANGELOG.md](CHANGELOG.md)

## Fork & Continuation Notes

Upstream `samschott/maestral` has been archived and is no longer maintained. **Maestral2** continues active maintenance and modernization with focus on:

- **Python 3.14 & 3.15** and modern dependencies (including latest `dropbox>=12.2.0` SDK with no upper version pin).
- **Cross-platform macOS & Linux reliability** (`launchd` / macOS Keychain / `FSEvents` / `RubiconEventLoop` + directory-safe `F_GETPATH` on macOS; `systemd` / `hidepid=2` detection / `inotify` on Linux; `posix_spawn` daemon launch without multi-threaded `fork()` deadlocks; SQLite WAL mode with clean corruption recovery; skipping non-regular special files such as UNIX domain sockets/FIFOs/devices; safe sibling traversal on transient `ENOENT`).
- **Live `.mignore` reload & optional `ignore_symlinks`** — edits to `.mignore` reload automatically without restarting the daemon, and `maestral config set ignore_symlinks true` silences local symlink upload errors.
- **Drop-in compatibility** with existing `maestral` CLI commands, `~/.config/maestral/` configuration, and SQLite sync indexes — no re-linking required when migrating from upstream Maestral.
- **Configurable Dropbox OAuth app key** via `MAESTRAL_DROPBOX_APP_KEY` (defaults to the existing Maestral app key).

All original credit for Maestral's architecture and implementation belongs to Sam Schott and upstream contributors under the [MIT License](LICENSE.txt).

## About

Maestral is an open-source Dropbox client written in Python. The project's main goal is to
provide a client for platforms and file systems that are no longer directly supported by
Dropbox.

Maestral currently does not support Dropbox Paper, the management of Dropbox teams, and
the management of shared folder settings. If you need any of this functionality, please
use the Dropbox website or the official client. Maestral does support syncing
multiple Dropbox accounts and excluding local files from sync with a ".mignore" file.

The focus on "simple" file syncing does come with advantages: on macOS, the Maestral App
bundle is significantly smaller than the official Dropbox app and uses less memory. The
exact memory usage will depend on the size of your synced Dropbox folder and can be further
reduced when running Maestral without a GUI.

Maestral uses the public Dropbox API which, unlike the official client, does not support
transferring only those parts of a file which changed ("binary diff"). Maestral may
therefore use more bandwidth that the official client. However, it will avoid uploading
or downloading a file if it already exists with the same content locally or in the cloud.

## Warning

- Never sync a local folder with both the official Dropbox client and Maestral at the same
  time.
- Network drives and some external hard drives are not supported as locations for the
  Dropbox folder.

## Installation

Install the fork from this repository in a Python 3.14 or 3.15 environment. The Python distribution and command are both named `maestral`. The legacy Maestral Homebrew cask and PyPI release install the archived upstream application.

### Linux (mamba or pip)

```sh
mamba create -y -n maestral2 -c conda-forge python=3.14 pip
mamba run -n maestral2 python -m pip install \
  "git+https://github.com/agent-smith-architect/maestral2.git"
mamba run -n maestral2 maestral --version
```

You can also install a specific release tag (for example `@v2.3.3`) or install directly into an existing Python 3.14/3.15 virtual environment with `pip`.

### Apple Silicon with mamba

From a clean checkout of the desired tag, build both macOS packages into a local channel. Keep the channel outside the checkout. Use the same channel when upgrading the runtime.

```sh
mamba create -y -n maestral-build --override-channels -c conda-forge rattler-build
channel="$HOME/.local/share/maestral2/channel"
mamba run -n maestral-build rattler-build build -r packaging/desktop-notifier -c conda-forge --output-dir "$channel"
mamba run -n maestral-build rattler-build build -r packaging/maestral2 -c conda-forge --output-dir "$channel"
mamba create -y -n py15 --override-channels -c "file://$channel" -c conda-forge python=3.15 maestral2
```

If `py15` already exists, use `mamba install -n py15 --override-channels -c "file://$channel" -c conda-forge maestral2`.

### macOS menu bar

After installing the fork, build and open the [native menu-bar companion](macos/menubar/README.md) from this checkout. It uses the existing daemon and Dropbox profile.

```sh
mamba run -n py15 python macos/menubar/install.py --login
```

On Linux, an installed `maestral-qt` frontend can be opened with `maestral gui`.

### Migrating from archived upstream Maestral

1. Stop any running upstream daemon (`maestral stop`) and uninstall or disable the legacy upstream PyPI package or Homebrew cask so only Maestral2 provides `maestral` on your `PATH`.
2. Install Maestral2 into a Python 3.14 or 3.15 environment (see above).
3. Start syncing with `maestral start` — existing profiles, keychain credentials, `.mignore` rules, and SQLite sync indexes are reused automatically without re-linking.
4. If you use login autostart, refresh the service definition with `maestral autostart -Y` so launchd or systemd launches your Maestral2 environment.

## Usage

On macOS, start the sync daemon with `maestral start` and open Maestral2 from your Applications folder or with `maestral gui`. The first daemon start guides you through linking and configuring Dropbox if a linked profile is missing.

### Command line usage

After installation, Maestral will be available as a command line script by typing
`maestral` in the command prompt. Type `maestral --help` to get a full list of available
commands. The most important are:

- `maestral gui`: Starts a separately installed graphical frontend on supported platforms.
- `maestral start|stop`: Starts or stops the Maestral sync daemon.
- `maestral pause|resume`: Pauses or resumes syncing.
- `maestral autostart -Y|-N`: Sets the daemon to start on log in.
- `maestral status` shows sync status. Use `--json` for scripts. A fatal error or a stopped daemon returns exit code 1. If the daemon is unavailable, the JSON includes `"error": "daemon_unavailable"`.
- `maestral history -n 10` shows the last ten sync events, ordered by sync time. Add a Dropbox path to filter by file or folder, including subfolders.
- `maestral log show -f` shows recent log entries and follows new ones until you press Ctrl-C.
- `maestral filestatus LOCAL_PATH`: Gets the sync status of an individual file or folder.
- `maestral excluded add|remove|list`: Command group to manage excluded folders.
- `maestral ls DROPBOX_PATH`: Lists the contents of a directory on Dropbox.
- `maestral notify snooze N`: Snoozes desktop notifications for N minutes.

Maestral supports syncing multiple Dropbox accounts by running multiple instances
with different configuration files. This needs to be configured from the command
line by passing the option `--config-name` to `maestral start`. The native macOS menu controls the default `maestral` profile.
Maestral will then select an existing config with the given name or create a new one.
For example:

```console
$ maestral start --config-name="personal"
$ maestral start --config-name="work"
```

This will start two instances of Maestral, syncing a private and a work account,
respectively. Configs will be automatically cleared when unlinking an account. You can
list all currently linked accounts with `maestral config-files`. The above setup for
example will return the following on macOS:

```console
$ maestral config-files

Config name  Account          Path
maestral     user@gmail.com   ~/Library/Application Support/maestral/maestral.ini
private      user@mycorp.org  ~/Library/Application Support/maestral/private.ini
```

By default, the Dropbox folder names will contain the capitalised config-name in braces.
In the above case, this will be "Dropbox (Personal)" and "Dropbox (Work)".

A quick CLI reference and Linux inotify guide are available on the
[Maestral2 website](https://agent-smith-architect.github.io/maestral2/#cli).

## Contribute

Issues and pull requests are welcome. Relevant resources:

- [Maestral2 website & quick guide](https://agent-smith-architect.github.io/maestral2/)
- [Dropbox API docs](https://www.dropbox.com/developers/documentation/http/documentation)
- [Dropbox Python SDK docs](https://dropbox-sdk-python.readthedocs.io/en/latest/)

[CONTRIBUTING.md](CONTRIBUTING.md) contains detailed information on the expected code
style and test format.

## System requirements

- macOS or Linux with Python 3.14 or 3.15
- The native macOS menu requires macOS 12 or newer (AppKit system symbols and `Date.formatted`) and the Xcode Command Line Tools to compile it.
- For the system tray icon on Linux:
  - [gnome-shell-extension-appindicator](https://github.com/ubuntu/gnome-shell-extension-appindicator)
    on Gnome 3.26 and higher
