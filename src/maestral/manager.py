"""This module contains the classes to coordinate sync threads."""

from __future__ import annotations

import ctypes
import errno
import gc
import json

# system imports
import os
import time
from contextlib import contextmanager
from functools import wraps
from queue import Empty, Queue
from tempfile import NamedTemporaryFile, mkdtemp
from threading import Event, RLock, Thread
from typing import Any, Callable, Generic, Iterator, TypeVar

from typing_extensions import Concatenate, ParamSpec

# local imports
from . import __url__, notify
from .client import API_HOST
from .config import MaestralConfig, MaestralState, PersistentMutableSet
from .config.user import UserConfig
from .constants import CONNECTED, CONNECTING, DISCONNECTED, IDLE, PAUSED, SYNCING
from .core import TeamRootInfo, UserRootInfo
from .exceptions import (
    CancelledError,
    DropboxConnectionError,
    DropboxServerError,
    InotifyError,
    MaestralApiError,
    NoDropboxDirError,
    PathRootError,
)
from .fsevents import Observer, ObserverType
from .logging import scoped_logger
from .notify import MaestralDesktopNotifier
from .sync import SyncEngine
from .utils import removeprefix
from .utils.appdirs import get_data_path
from .utils.integration import check_connection, get_inotify_limits
from .utils.path import (
    delete,
    is_child,
    is_equal_or_child,
    move,
    normalize,
    to_existing_unnormalized_path,
)

__all__ = ["SyncManager"]

DROPBOX_API_HOSTNAME = "https://" + API_HOST
_MIGRATION_DIR_PREFIX = ".maestral-migration-"


P = ParamSpec("P")
T = TypeVar("T")

malloc_trim: Callable[[int], None]

try:
    libc = ctypes.CDLL("libc.so.6")
    malloc_trim = libc.malloc_trim
except (OSError, AttributeError):

    def malloc_trim(pad: int) -> None:
        pass


def _free_memory() -> None:
    """Give back memory"""
    gc.collect()
    malloc_trim(0)


class PersistentQueue(Generic[T]):
    def __init__(self, conf: UserConfig, section: str, option: str) -> None:
        self._lock = RLock()
        self._queue: Queue[T] = Queue()
        self._persistent: PersistentMutableSet[T] = PersistentMutableSet(
            conf, section, option
        )

        for item in self._persistent:
            self._queue.put(item)

    def qsize(self) -> int:
        return self._queue.qsize()

    def has_pending(self) -> bool:
        return not self._queue.empty()

    def put(self, item: T) -> None:
        with self._lock:
            self._persistent.add(item)
            self._queue.put(item)

    def get(self, block: bool = True, timeout: int | None = None) -> T:
        return self._queue.get(block, timeout)

    def join(self) -> None:
        self._queue.join()

    def task_done(self, item: T) -> None:
        with self._lock:
            self._persistent.discard(item)
            self._queue.task_done()

    def __contains__(self, entry: Any) -> bool:
        return entry in self._persistent


class SyncManager:
    """Class to manage sync threads

    :param sync: The SyncEngine.
    :param desktop_notifier: Used to send desktop notifications for management-level
        events such as joining or leaving a team or fatal errors.
    """

    download_queue: PersistentQueue[str]
    """Queue of remote paths which have been newly included in syncing."""

    def __init__(
        self, sync: SyncEngine, desktop_notifier: MaestralDesktopNotifier | None = None
    ) -> None:
        self.sync = sync
        self.desktop_notifier = desktop_notifier
        self._conf = MaestralConfig(self.sync.config_name)
        self._state = MaestralState(self.sync.config_name)
        self._logger = scoped_logger(__name__, self.sync.config_name)

        self._lock = RLock()

        self.running = Event()
        self.startup_completed = Event()
        self.autostart = Event()

        self.download_queue = PersistentQueue(self._state, "sync", "pending_downloads")

        self._startup_time = -1.0

        self.connection_check_interval = 10
        self.connected = False
        self._connection_helper_running = True
        self._connection_helper_stop = Event()
        self.connection_helper = Thread(
            target=self.connection_monitor,
            name="maestral-connection-helper",
            daemon=True,
        )
        self.connection_helper.start()

        self.local_observer_thread: ObserverType | None = None

    def _with_lock(  # type:ignore[misc]
        fn: Callable[Concatenate[SyncManager, P], T],
    ) -> Callable[Concatenate[SyncManager, P], T]:
        @wraps(fn)
        def wrapper(__self: SyncManager, *args: P.args, **kwargs: P.kwargs) -> T:
            with __self._lock:
                return fn(__self, *args, **kwargs)

        return wrapper

    # ---- config and state ------------------------------------------------------------

    @property
    def idle_time(self) -> float:
        """
        Returns the idle time in seconds since the last file change or since startup if
        there haven't been any changes in our current session.
        """
        now = time.time()
        time_since_startup = now - self._startup_time
        time_since_last_sync = now - self.sync.last_change

        return min(time_since_startup, time_since_last_sync)

    # ---- control methods -------------------------------------------------------------

    @_with_lock
    def start(self) -> None:
        """Creates observer threads and starts syncing."""
        if self.running.is_set():
            return

        if not check_connection(DROPBOX_API_HOSTNAME, logger=self._logger):
            # Schedule autostart when connection becomes available.
            self.autostart.set()
            self._logger.info(CONNECTING)
            return

        # create a new set of events to let old threads die down
        self.running = Event()
        self.startup_completed = Event()

        self.startup_thread = Thread(
            target=self.startup_worker,
            daemon=True,
            args=(
                self.running,
                self.startup_completed,
                self.autostart,
            ),
            name="maestral-sync-startup",
        )

        if self._conf.get("sync", "download"):
            self.download_thread = Thread(
                target=self.download_worker,
                daemon=True,
                args=(
                    self.running,
                    self.startup_completed,
                    self.autostart,
                ),
                name="maestral-download",
            )
            self.download_thread_added_folder = Thread(
                target=self.download_worker_added_item,
                daemon=True,
                args=(
                    self.running,
                    self.startup_completed,
                    self.autostart,
                ),
                name="maestral-folder-download",
            )

        enable_upload = self._conf.get("sync", "upload")
        enable_download = self._conf.get("sync", "download")

        if enable_upload:
            self.upload_thread = Thread(
                target=self.upload_worker,
                daemon=True,
                args=(
                    self.running,
                    self.startup_completed,
                    self.autostart,
                ),
                name="maestral-upload",
            )

            if not self.local_observer_thread:
                try:
                    self.local_observer_thread = self._create_observer()
                except MaestralApiError as exc:
                    self._logger.error(exc.title, exc_info=True)
                    if self.desktop_notifier:
                        self.desktop_notifier.notify(
                            exc.title, exc.message, level=notify.ERROR
                        )
                    return

        self.running.set()
        self.autostart.set()

        if enable_upload:
            self.sync.fs_events.enable()
            self.upload_thread.start()

        if enable_download:
            self.download_thread.start()
            self.download_thread_added_folder.start()

        self.startup_thread.start()
        self._startup_time = time.time()

    def _create_observer(self) -> ObserverType:
        local_observer_thread = Observer(timeout=40)
        local_observer_thread.name = "maestral-fsobserver"
        local_observer_thread.schedule(
            self.sync.fs_events, self.sync.dropbox_path, recursive=True
        )

        for emitter in local_observer_thread.emitters:
            # there should be only a single emitter thread
            emitter.name = "maestral-fsemitter"

        try:
            local_observer_thread.start()
        except OSError as exc:
            if exc.errno in (errno.ENOSPC, errno.EMFILE):
                try:
                    max_user_watches, max_user_instances, _ = get_inotify_limits()
                except OSError:
                    max_user_watches, max_user_instances = 2**18, 2**9

                url = f"{__url__}/docs/inotify-limits"

                if exc.errno == errno.ENOSPC:
                    n_new = max(2**19, 2 * max_user_watches)

                    raise InotifyError(
                        "Inotify limit reached",
                        "Changes to your Dropbox folder cannot be monitored because it "
                        "contains too many items. Please increase "
                        f"fs.inotify.max_user_watches to {n_new}. See {url} for more "
                        "information.",
                    )

                else:
                    n_new = max(2**10, 2 * max_user_instances)

                    raise InotifyError(
                        "Inotify limit reached",
                        "Changes to your Dropbox folder cannot be monitored because "
                        "there are too many activity inotify instances. Please "
                        f"increase fs.inotify.max_user_instances to {n_new}. See "
                        f"{url} for more information.",
                    )

            elif exc.errno in (errno.EPERM, errno.EACCES):
                raise InotifyError(
                    "Insufficient permissions to monitor local changes",
                    "Please check the permissions for your local Dropbox folder",
                )

            elif exc.errno in (errno.ENOENT, errno.ENOTDIR):
                raise NoDropboxDirError(
                    "Dropbox folder missing",
                    "Please move the Dropbox folder back to its original location "
                    "or restart Maestral to set up a new folder.",
                )
            else:
                raise MaestralApiError(
                    "Could not start watch of local directory",
                    exc.strerror or "Unknown error",
                )

        return local_observer_thread

    @_with_lock
    def stop(self) -> None:
        """Stops syncing and destroys worker threads."""
        if self.running.is_set():
            self._logger.info("Shutting down threads...")

        self.sync.fs_events.disable()
        self.running.clear()
        self.startup_completed.clear()
        self.autostart.clear()

        self.sync.cancel_sync()

        if self.local_observer_thread:
            observer = self.local_observer_thread
            self.local_observer_thread = None
            observer.stop()
            observer.join(timeout=2.0)

        self._logger.info(PAUSED)

    @_with_lock
    def close(self) -> None:
        """Stops background helpers and active sync threads without extra pause logs."""
        self._connection_helper_running = False
        self._connection_helper_stop.set()

        self.sync.fs_events.disable()
        self.running.clear()
        self.startup_completed.clear()
        self.autostart.clear()

        if self.sync.busy():
            self.sync.cancel_sync()

        if self.local_observer_thread:
            observer = self.local_observer_thread
            self.local_observer_thread = None
            observer.stop()
            observer.join(timeout=2.0)

        if self.connection_helper.is_alive():
            self.connection_helper.join(timeout=1.0)

    def reset_sync_state(self) -> None:
        """Resets all saved sync state. Settings are not affected."""
        if self.running.is_set():
            raise MaestralApiError(
                "Cannot reset sync state while syncing", "Please try again when idle."
            )
        self.sync.reset_sync_state()

    def rebuild_index(self) -> None:
        """
        Rebuilds the rev file by comparing remote with local files and updating rev
        numbers from the Dropbox server. Files are compared by their content hashes and
        conflicting copies are created if the contents differ. File changes during the
        rebuild process will be queued and uploaded once rebuilding has completed.

        Rebuilding will be performed asynchronously.
        """
        self._logger.info("Rebuilding index...")

        was_running = self.running.is_set()

        self.stop()
        self.reset_sync_state()

        if was_running:
            self.start()

    # ---- path root management --------------------------------------------------------

    def check_and_update_path_root(self) -> bool:
        """
        Checks if the user's root namespace corresponds to the currently configured
        path root. Updates the root namespace if required and migrates the local
        folder structure. Syncing will be paused during the migration.

        :returns: Whether the path root was updated.
        """
        self._assert_no_interrupted_migration()

        if self._needs_path_root_update():
            was_running = self.running.is_set()
            self.stop()
            self._update_path_root()

            if was_running:
                self._logger.info("Restarting sync")
                self.start()

            return True
        else:
            self._logger.debug("Path root is up to date")
            return False

    def _needs_path_root_update(self) -> bool:
        """
        Checks if the user's root namespace corresponds to the currently configured
        path root.

        :returns: Whether the configured root namespace needs to be updated.
        """
        self._logger.debug("Checking path root...")

        account_info = self.sync.client.get_account_info()
        return self.sync.client.namespace_id != account_info.root_info.root_namespace_id

    @property
    def _migration_journal_path(self) -> str:
        return get_data_path(
            "maestral", f"{self.sync.config_name}.migration.json", create=False
        )

    def _write_migration_journal(self, payload: dict[str, Any]) -> None:
        journal_path = self._migration_journal_path
        parent = os.path.dirname(journal_path) or "."
        os.makedirs(parent, exist_ok=True)
        tmp_path: str | None = None
        try:
            with NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=parent, delete=False
            ) as tmp:
                tmp_path = tmp.name
                json.dump(payload, tmp, ensure_ascii=False, indent=2)
                tmp.flush()
                os.fsync(tmp.fileno())
            os.replace(tmp_path, journal_path)
            tmp_path = None
        finally:
            if tmp_path is not None:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass

    def _clear_migration_journal(self) -> None:
        try:
            os.unlink(self._migration_journal_path)
        except FileNotFoundError:
            pass

    def _read_migration_journal(self) -> dict[str, Any] | None:
        journal_path = self._migration_journal_path
        if not os.path.exists(journal_path):
            return None
        try:
            with open(journal_path, encoding="utf-8") as fh:
                data = json.load(fh)
            return data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            return {}

    def _assert_no_interrupted_migration(
        self, local_dropbox_dirlist: list[os.DirEntry[str]] | None = None
    ) -> None:
        existing_journal = self._read_migration_journal()
        if local_dropbox_dirlist is None:
            try:
                local_dropbox_dirlist = list(os.scandir(self.sync.dropbox_path))
            except (FileNotFoundError, NotADirectoryError):
                local_dropbox_dirlist = []

        interrupted_dirs = [
            entry.path
            for entry in local_dropbox_dirlist
            if entry.name.startswith(_MIGRATION_DIR_PREFIX) and entry.is_dir(follow_symlinks=False)
        ]
        if existing_journal is not None or interrupted_dirs:
            details: list[str] = []
            if interrupted_dirs:
                dirs_str = ", ".join(repr(p) for p in sorted(interrupted_dirs))
                details.append(f"Preserved staging folder(s): {dirs_str}.")
            elif existing_journal and existing_journal.get("staging_dir"):
                details.append(
                    f"Last staging folder: {existing_journal['staging_dir']!r}."
                )
            if existing_journal is not None:
                details.append(f"Recovery journal: {self._migration_journal_path!r}.")
            details.append(
                "Refusing to continue sync or repeat destructive migration steps. "
                "Verify your local Dropbox files, remove the recovery marker/staging "
                "folder, and rebuild the sync index if needed before resuming."
            )
            raise MaestralApiError(
                "Previous folder migration was interrupted",
                " ".join(details),
            )

    def _cleanup_empty_migration_dir(self, tmpdir: str) -> None:
        """
        Removes ``tmpdir`` ONLY if it is empty. If untransferred user files remain,
        preserves ``tmpdir`` intact and logs its path for manual recovery.
        """
        try:
            os.rmdir(tmpdir)
        except FileNotFoundError:
            pass
        except OSError:
            self._logger.error(
                "Migration interrupted; preserved untransferred files in %r", tmpdir
            )

    def _update_path_root(self) -> None:
        """
        Changes the layout of the local Dropbox folder if the user joins or leaves a
        team. New team folders will be downloaded, old team folders will be removed.
        """
        current_root_type = self._state.get("account", "path_root_type")
        current_user_home_path = self._state.get("account", "home_path")
        current_user_home_path_lower = normalize(current_user_home_path)

        if current_root_type == "team" and current_user_home_path == "":
            raise MaestralApiError(
                "Cannot migrate folder structure",
                "Inconsistent namespace information found.",
            )

        root_info = self.sync.client.account_info.root_info
        team = self.sync.client.account_info.team

        team_name = team.name if team else "team"

        if isinstance(root_info, UserRootInfo):
            new_root_type = "user"
            new_user_home_path = ""
        elif isinstance(root_info, TeamRootInfo):
            new_root_type = "team"
            new_user_home_path = root_info.home_path
        else:
            raise MaestralApiError(
                "Unknown root namespace type",
                f"Got {root_info!r} but expected UserRootInfo or TeamRootInfo.",
            )

        local_user_home_path = self.sync.to_local_path_from_cased(new_user_home_path)

        try:
            local_dropbox_dirlist = list(os.scandir(self.sync.dropbox_path))
        except (FileNotFoundError, NotADirectoryError):
            title = "Dropbox folder missing"
            msg = (
                "Please move the Dropbox folder back to its original location or "
                "restart Maestral to set up a new folder."
            )
            raise NoDropboxDirError(title, msg)

        with self.sync.sync_lock:
            self._assert_no_interrupted_migration(local_dropbox_dirlist)

            top_home_lower = normalize(
                current_user_home_path.lstrip("/").split("/", 1)[0]
            )
            old_home_root = None
            if current_root_type == "team" and new_root_type == "user":
                try:
                    old_home_root = to_existing_unnormalized_path(
                        current_user_home_path, root=self.sync.dropbox_path
                    )
                except (FileNotFoundError, NotADirectoryError):
                    # Earlier versions left no journal. A missing personal folder plus
                    # unindexed files may be the result of a partly completed move.
                    if local_dropbox_dirlist and (
                        self.sync.get_index_entry(current_user_home_path_lower)
                        or any(
                            not self.sync.get_index_entry_for_local_path(entry.path)
                            for entry in local_dropbox_dirlist
                        )
                    ):
                        raise MaestralApiError(
                            "Cannot identify personal files after leaving a team",
                            "Your personal folder is missing. Back up the Dropbox folder "
                            "and restore the personal folder before retrying the migration.",
                        ) from None

            journal_payload: dict[str, Any] = {
                "from_root_type": current_root_type,
                "to_root_type": new_root_type,
                "from_home_path": current_user_home_path,
                "to_home_path": new_user_home_path,
                "dropbox_path": self.sync.dropbox_path,
                "staging_dir": None,
            }
            is_destructive_migration = (new_root_type, current_root_type) in {
                ("team", "user"),
                ("user", "team"),
                ("team", "team"),
            }
            if is_destructive_migration:
                self._write_migration_journal(journal_payload)

            if new_root_type == "team" and current_root_type == "user":
                # User joined a team.
                self._logger.info("User joined %s. Resyncing user files.", team_name)
                if self.desktop_notifier:
                    self.desktop_notifier.notify(
                        f"Joined {team_name}",
                        "Migrating user files and downloading team folders",
                    )

                # Migrate user folder to "self.sync.dropbox_path/home_path". We do this
                # by creating a temporary folder and renaming it after moving all
                # personal items to prevent name conflicts where a folder has the same
                # name as `root_info.home_path`.
                tmpdir = mkdtemp(
                    prefix=_MIGRATION_DIR_PREFIX, dir=self.sync.dropbox_path
                )
                journal_payload["staging_dir"] = tmpdir
                self._write_migration_journal(journal_payload)

                try:
                    for entry in local_dropbox_dirlist:
                        if entry.path != tmpdir:
                            new_path = f"{tmpdir}/{entry.name}"
                            self._logger.debug(
                                "Moving to personal folder: %r → %r",
                                entry.path,
                                new_path,
                            )
                            move(entry.path, new_path, raise_error=True)

                    self._logger.debug("Moving %r → %r", tmpdir, local_user_home_path)
                    os.rename(tmpdir, local_user_home_path)
                except Exception:
                    self._cleanup_empty_migration_dir(tmpdir)
                    raise

                # Migrate all excluded items.
                self._logger.debug("Migrating excluded items")
                self.sync.excluded_items = {
                    new_user_home_path + path for path in self.sync.excluded_items
                }

            elif new_root_type == "user" and current_root_type == "team":
                # User left a team.
                self._logger.info("User left team. Updating folder layout.")
                if self.desktop_notifier:
                    self.desktop_notifier.notify(
                        "Left Dropbox Team",
                        "Migrating user files and removing team folders",
                    )

                # Remove all team folders (match home folder case/Unicode-insensitively).
                for entry in local_dropbox_dirlist:
                    if normalize(entry.name) != top_home_lower:
                        delete(entry.path, raise_error=True)

                # Migrate user folders to local Dropbox root. We do this by renaming the
                # user home to a temporary name and then moving its contents to the
                # parent folder.
                tmpdir = mkdtemp(
                    prefix=_MIGRATION_DIR_PREFIX, dir=self.sync.dropbox_path
                )
                journal_payload["staging_dir"] = tmpdir
                self._write_migration_journal(journal_payload)

                try:
                    if old_home_root is not None:
                        os.rename(old_home_root, tmpdir)
                        for entry in list(os.scandir(tmpdir)):
                            new_path = f"{self.sync.dropbox_path}/{entry.name}"
                            move(entry.path, new_path, raise_error=True)
                            self._logger.debug(
                                "Moved to root folder: %r → %r", entry.path, new_path
                            )
                finally:
                    # Only removes tmpdir when empty; preserves any untransferred
                    # user files on mid-move failure.
                    self._cleanup_empty_migration_dir(tmpdir)

                # Migrate excluded items:
                # Prune all teams folders from excluded list. Remove home folder
                # prefix from excluded items. If the user folder itself is
                # excluded, keep it excluded.
                self._logger.debug("Migrating excluded items")
                self.sync.excluded_items = {
                    removeprefix(path, current_user_home_path_lower)
                    for path in self.sync.excluded_items
                    if is_child(path, current_user_home_path_lower)
                }

            elif new_root_type == "team" and current_root_type == "team":
                # User switched between different teams.
                self._logger.info("User switched teams. Updating team folders.")
                if self.desktop_notifier:
                    self.desktop_notifier.notify(
                        f"Switched teams to {team_name}", "Updating team folders"
                    )

                # Remove all team folders, leave user folder alone.
                for entry in local_dropbox_dirlist:
                    if normalize(entry.name) != top_home_lower:
                        delete(entry.path, raise_error=True)
                        self._logger.debug("Deleted team folder: %r", entry.path)

                # Migrate excluded items:
                # Prune all teams folders from excluded list. If the user folder
                # itself is excluded, keep it excluded.
                self._logger.debug("Migrating excluded items")
                self.sync.excluded_items = {
                    path
                    for path in self.sync.excluded_items
                    if is_equal_or_child(path, current_user_home_path_lower)
                }

            # Update path root of client and reset index/cursors before clearing
            # the recovery journal so a late crash cannot resume with a stale index.
            self.sync.client.update_path_root(root_info)
            self.sync.reset_sync_state()

            if is_destructive_migration:
                self._clear_migration_journal()

    # ---- thread methods --------------------------------------------------------------

    def connection_monitor(self) -> None:
        """
        Monitors the connection to Dropbox servers. Pauses syncing when the connection
        is lost and resumes syncing when reconnected and syncing has not been paused by
        the user.
        """
        while self._connection_helper_running:
            connected = check_connection(DROPBOX_API_HOSTNAME)

            if connected != self.connected:
                # Log the status change.
                self._logger.info(CONNECTED if connected else CONNECTING)

            if connected:
                if not self.running.is_set() and self.autostart.is_set():
                    self.start()

            self.connected = connected

            self._connection_helper_stop.wait(self.connection_check_interval)

    def download_worker(
        self,
        running: Event,
        startup_completed: Event,
        autostart: Event,
    ) -> None:
        """
        Worker to sync changes of remote Dropbox with local folder.

        :param running: Event to shut down local file event handler and worker threads.
        :param startup_completed: Set when startup sync is completed.
        :param autostart: Set when syncing should automatically resume on connection.
        """
        startup_completed.wait()

        while running.is_set():
            with self._handle_sync_thread_errors(running, autostart):
                has_changes = self.sync.wait_for_remote_changes(self.sync.remote_cursor)

                # Check for root namespace updates. Don't apply any remote
                # changes in case of a changed root path.
                if self.check_and_update_path_root():
                    return

                if not running.is_set():
                    return

                self.sync.ensure_dropbox_folder_present()

                if has_changes:
                    self._logger.info(SYNCING)
                    self.sync.download_sync_cycle()
                    self._logger.info(IDLE)

                    self.sync.client.get_space_usage()

        _free_memory()

    def download_worker_added_item(
        self,
        running: Event,
        startup_completed: Event,
        autostart: Event,
    ) -> None:
        """
        Worker to download items which have been newly included in sync.

        :param running: Event to shut down local file event handler and worker threads.
        :param startup_completed: Set when startup sync is completed.
        :param autostart: Set when syncing should automatically resume on connection.
        """
        startup_completed.wait()

        while running.is_set():
            with self._handle_sync_thread_errors(running, autostart):
                try:
                    dbx_path_lower = self.download_queue.get(timeout=40)
                except Empty:
                    continue

                if not running.is_set():
                    self.download_queue.put(dbx_path_lower)
                    return

                with self.sync.sync_lock:
                    self.sync.get_remote_item(dbx_path_lower)
                    self.download_queue.task_done(dbx_path_lower)
                    self._logger.info(IDLE)

        _free_memory()

    def upload_worker(
        self,
        running: Event,
        startup_completed: Event,
        autostart: Event,
    ) -> None:
        """
        Worker to sync local changes to remote Dropbox.

        :param running: Event to shut down local file event handler and worker threads.
        :param startup_completed: Set when startup sync is completed.
        :param autostart: Set when syncing should automatically resume on connection.
        """
        startup_completed.wait()

        while running.is_set():
            with self._handle_sync_thread_errors(running, autostart):
                has_changes = self.sync.wait_for_local_changes()

                if not running.is_set():
                    return

                self.sync.ensure_dropbox_folder_present()

                if has_changes:
                    self._logger.info(SYNCING)
                    self.sync.upload_sync_cycle()
                    self._logger.info(IDLE)

        _free_memory()

    def startup_worker(
        self,
        running: Event,
        startup_completed: Event,
        autostart: Event,
    ) -> None:
        """
        Worker to sync local changes to remote Dropbox.

        :param running: Event to shut down local file event handler and worker threads.
        :param startup_completed: Set when startup sync is completed.
        :param autostart: Set when syncing should automatically resume on connection.
        """
        with self._handle_sync_thread_errors(running, autostart):
            # Fail early if Dropbox folder disappeared.
            self.sync.ensure_dropbox_folder_present()

            # Reload mignore rules.
            self.sync.load_mignore_file()

            self.sync.client.get_space_usage()

            # Update path root and migrate local folders. This is required when a user
            # joins or leaves a team and their root namespace changes.
            self.check_and_update_path_root()

            if not running.is_set():
                startup_completed.set()
                return

            # Retry failed downloads.
            if len(self.sync.download_errors) > 0:
                self._logger.info("Retrying failed syncs...")

            for error in list(self.sync.download_errors):
                self.sync.get_remote_item(error.dbx_path_lower)

            # Resume interrupted downloads.
            if self.download_queue.qsize() > 0:
                self._logger.info("Resuming interrupted syncs...")

            while self.download_queue.has_pending():
                dbx_path = self.download_queue.get()
                self.sync.get_remote_item(dbx_path)
                self.download_queue.task_done(dbx_path)

            if not running.is_set():
                startup_completed.set()
                return

            self.sync.download_sync_cycle()

            if not running.is_set():
                startup_completed.set()
                return

            if self._conf.get("sync", "upload"):
                self.sync.upload_local_changes_while_inactive()

            self._logger.info(IDLE)

        startup_completed.set()
        _free_memory()

    # ---- utilities -------------------------------------------------------------------

    @contextmanager
    def _handle_sync_thread_errors(
        self, running: Event, autostart: Event
    ) -> Iterator[None]:
        try:
            yield
        except CancelledError:
            # Shutdown will be handled externally.
            running.clear()
        except (DropboxConnectionError, DropboxServerError):
            self._logger.debug("Connection error", exc_info=True)
            self._logger.info(DISCONNECTED)
            self.stop()
            self.autostart.set()
            self._logger.info(CONNECTING)
        except PathRootError:
            self._logger.debug("API call failed due to path root error", exc_info=True)
            self.check_and_update_path_root()
        except Exception as err:
            title = getattr(err, "title", "Unexpected error")
            message = getattr(err, "message", "Please restart to continue syncing")
            self._logger.error(title, exc_info=True)
            if self.desktop_notifier:
                self.desktop_notifier.notify(title, message, level=notify.ERROR)
            self.stop()

    def __del__(self) -> None:
        try:
            self._connection_helper_running = False
            self._connection_helper_stop.set()
            self.stop()
        except Exception:
            pass
