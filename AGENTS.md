# Agent & Contributor Guide — maestral2

## Project Context

**maestral2** (`agent-smith-architect/maestral2`) is the actively maintained fork and continuation of Sam Schott's archived [Maestral](https://github.com/samschott/maestral) open-source Dropbox client (MIT license).

- **Target runtime:** Python 3.14 & 3.15 on macOS and Linux (daemon + CLI).
- **Drop-in compatibility:** Preserves the `maestral` Python package name, CLI entrypoint, and `~/.config/maestral/` state directory so existing Dropbox auth, configuration, and SQLite sync indexes migrate without re-linking.
- **Dependencies:** Tracks modern `dropbox>=12.2.0` SDK releases without unnecessary upper-bound pins.

## Key Source Areas

- `src/maestral/client.py` — Dropbox SDK adapter (`_DropboxSDK`, upload/download/auth).
- `src/maestral/sync.py` — Core sync engine, `FSEventHandler`, `.mignore`, local/remote conflict resolution.
- `src/maestral/manager.py` — Sync thread orchestration, error recovery, reconnect loop.
- `src/maestral/errorhandling.py` — Dropbox API and OS error translation.
- `src/maestral/utils/path.py` — Case normalization, hashing, symlink-safe filesystem primitives.
- `src/maestral/autostart.py` — Linux systemd / macOS launchd autostart integration.
- `tests/offline/` — Fast unit tests (no Dropbox credentials required).
- `tests/linked/` — Integration tests against a live Dropbox account (run explicitly only when testing live API behavior).

## Quality Gates

Before committing or cutting a release:

1. Offline test suite passes:
   `python -m pytest -q tests/offline`
2. Lint passes:
   `ruff check src tests`
3. Strict type check passes (Python 3.14 & 3.15):
   `mypy src/maestral && mypy --python-version 3.15 src/maestral`
4. Installed package dependency check passes:
   `python -m pip check`

## Engineering Invariants

- Never silently swallow directory-level `PermissionError` during local indexing walks: skipping an unreadable folder without suppressing deletion detection would risk deleting indexed remote children on Dropbox.
- Skip non-regular filesystem special files (UNIX sockets, FIFOs, device nodes) across scans, event intake, and hashing so transient IPC files never break or block sync.
- Never allow `extra_headers` to overwrite managed `Authorization` headers on Dropbox SDK requests.
- Keep commits authored cleanly and preserve MIT license attribution to Sam Schott and upstream contributors.
