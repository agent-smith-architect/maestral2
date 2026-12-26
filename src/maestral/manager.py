"""This module contains the classes to coordinate sync threads."""

from __future__ import annotations

import ctypes
import errno
import gc
import inspect
import json

# system imports
import os
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import wraps
from queue import Empty, Queue
from tempfile import NamedTemporaryFile, mkdtemp
from threading import Event, Lock, RLock, Thread, current_thread
from typing import Any, Concatenate, Generic, ParamSpec, TypeVar

# local imports
from . import notify
from .client import API_HOST
from .config import MaestralConfig, MaestralState, PersistentMutableSet
from .config.user import UserConfig
from .constants import (
    CONNECTED,
    CONNECTING,
    DISCONNECTED,
    DOCS_URL,
    FILE_CACHE,
    IDLE,
    PAUSED,
    SYNCING,
)
from .core import PersonalSpaceUsage, TeamRootInfo, UserRootInfo
from .errorhandling import os_to_maestral_error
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
from .models import SyncDirection
from .notify import MaestralDesktopNotifier
from .sync import SyncEngine, available_quota_bytes
from .utils import removeprefix
from .utils.appdirs import get_data_path
from .utils.integration import check_connection, get_inotify_limits
from .utils.path import (
    generate_cc_name,
    get_existing_equivalent_paths,
    is_child,
    is_equal_or_child,
    move,
    normalize,
    to_existing_unnormalized_path,
)

__all__ = ["SyncManager"]

DROPBOX_API_HOSTNAME = "https://" + API_HOST
_MIGRATION_DIR_PREFIX = ".maestral-migration-"
_IDLE_ROOT_CHECK_INTERVAL = 5 * 60  # seconds
_SYNC_ERROR_RETRY_INITIAL = 60.0  # seconds
_SYNC_ERROR_RETRY_MAX = 60.0 * 60.0  # seconds
_HEALTHY_CONNECTION_CHECK_INTERVAL = 60  # seconds
_FALLBACK_RESCAN_INTERVAL = 24 * 60 * 60.0  # seconds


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

    def requeue(self, item: T) -> None:
        """Returns an in-flight item back to the queue without dropping persistence."""
        with self._lock:
            self._queue.task_done()
            self._persistent.add(item)
            self._queue.put(item)

    def __contains__(self, entry: Any) -> bool:
        return entry in self._persistent


class SyncStatusTracker:
    """Thread-safe tracker of active sync worker phases (startup/upload/download)."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._active: dict[str, int] = {}

    @contextmanager
    def active(self, worker: str) -> Iterator[None]:
        with self._lock:
            self._active[worker] = self._active.get(worker, 0) + 1
        try:
            yield
        finally:
            with self._lock:
                remaining = self._active.get(worker, 0) - 1
                if remaining <= 0:
                    self._active.pop(worker, None)
                else:
                    self._active[worker] = remaining

    @property
    def is_syncing(self) -> bool:
        with self._lock:
            return bool(self._active)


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
        self._migration_lock = Lock()
        self._migration_active = False
        self._migration_owner_gen: int | None = None
        self._restart_after_migration = False

        self.running = Event()
        self.startup_completed = Event()
        self.startup_preflight_completed = Event()
        self._preflight_succeeded = False
        self._preflight_generation = 0
        self.autostart = Event()
        self._generation = 0
        self._cancel_event = Event()
        self._worker_threads: list[Thread] = []
        self.sync_status = SyncStatusTracker()
        self._upload_retry_seen_seq = -1
        self._upload_retry_seen_clear_seq = -1
        self._download_retry_seen_seq = -1
        self._download_retry_seen_clear_seq = -1

        self.download_queue = PersistentQueue(self._state, "sync", "pending_downloads")

        self._startup_time = -1.0

        self.connection_check_interval = 10
        self.connected = False
        self._connection_helper_running = True
        self._connection_helper_stop = Event()
        self._connection_helper_wake = Event()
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

        if self._migration_active or self._migration_owner_gen == self._generation:
            # Never spawn an observer or workers while a migration owns filesystem
            # mutation (even if pause/stop advanced _generation). Defer start until
            # migration releases ownership and keep preflight pending for waiters.
            self._restart_after_migration = True
            self.autostart.set()
            if self.startup_preflight_completed.is_set():
                self.startup_preflight_completed = Event()
                self._preflight_succeeded = False
            return

        if not check_connection(DROPBOX_API_HOSTNAME, logger=self._logger):
            try:
                self.sync.ensure_dropbox_folder_present()
                self._assert_no_interrupted_migration()
            except Exception as err:
                title = getattr(err, "title", "Unexpected error")
                message = getattr(err, "message", "Please restart to continue syncing")
                self._logger.error(title, exc_info=True)
                if self.desktop_notifier:
                    self.desktop_notifier.notify(title, message, level=notify.ERROR)
                self._preflight_succeeded = False
                self._preflight_generation = self._generation
                self.startup_preflight_completed.set()
                return
            # Schedule autostart when connection becomes available.
            self.autostart.set()
            self._preflight_succeeded = True
            self._preflight_generation = self._generation
            self.startup_preflight_completed.set()
            self._logger.info(CONNECTING)
            return

        # create a new generation and isolated events/cancellation for workers
        self._generation += 1
        generation = self._generation
        cancel_event = Event()
        self._cancel_event = cancel_event
        self.running = Event()
        self.startup_completed = Event()
        old_preflight = self.startup_preflight_completed
        self.startup_preflight_completed = Event()
        self._preflight_succeeded = False
        self._preflight_generation = generation
        old_preflight.set()
        workers: list[Thread] = []

        self.startup_thread = Thread(
            target=self.startup_worker,
            daemon=True,
            args=(
                self.running,
                self.startup_completed,
                self.autostart,
                generation,
                cancel_event,
                self.startup_preflight_completed,
            ),
            name="maestral-sync-startup",
        )
        workers.append(self.startup_thread)

        if self._conf.get("sync", "download"):
            self.download_thread = Thread(
                target=self.download_worker,
                daemon=True,
                args=(
                    self.running,
                    self.startup_completed,
                    self.autostart,
                    generation,
                    cancel_event,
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
                    generation,
                    cancel_event,
                ),
                name="maestral-folder-download",
            )
            workers.extend((self.download_thread, self.download_thread_added_folder))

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
                    generation,
                    cancel_event,
                ),
                name="maestral-upload",
            )
            workers.append(self.upload_thread)

            if not self.local_observer_thread:
                try:
                    self.local_observer_thread = self._create_observer()
                except MaestralApiError as exc:
                    self._logger.error(exc.title, exc_info=True)
                    if self.desktop_notifier:
                        self.desktop_notifier.notify(
                            exc.title, exc.message, level=notify.ERROR
                        )
                    self._preflight_succeeded = False
                    self.startup_preflight_completed.set()
                    return

        self._worker_threads = workers
        self.sync.clear_upload_quota_pause()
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

        try:
            schedule_kwargs: dict[str, Any] = {"recursive": True}
            try:
                if "event_filter" in inspect.signature(
                    local_observer_thread.schedule
                ).parameters:
                    schedule_kwargs["event_filter"] = (
                        self.sync.fs_events.observer_event_filter()
                    )
            except (TypeError, ValueError):
                pass
            local_observer_thread.schedule(
                self.sync.fs_events, self.sync.dropbox_path, **schedule_kwargs
            )

            for emitter in local_observer_thread.emitters:
                # there should be only a single emitter thread
                emitter.name = "maestral-fsemitter"

            local_observer_thread.start()
        except OSError as exc:
            try:
                local_observer_thread.stop()
                if local_observer_thread.is_alive():
                    local_observer_thread.join(timeout=2.0)
            except Exception:
                pass
            if exc.errno in (errno.ENOSPC, errno.EMFILE):
                try:
                    max_user_watches, max_user_instances, _ = get_inotify_limits()
                except OSError:
                    max_user_watches, max_user_instances = 2**18, 2**9

                url = f"{DOCS_URL}/docs/inotify-limits/"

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

    def _join_workers(self, workers: list[Thread], timeout: float = 2.0) -> None:
        caller = current_thread()
        deadline = time.monotonic() + timeout
        for worker in workers:
            if worker is caller or not worker.is_alive():
                continue
            remaining = max(0.0, deadline - time.monotonic())
            worker.join(timeout=remaining)

    def wait_for_startup_preflight(self, timeout: float = 30.0) -> bool:
        """
        Waits for startup preflight checks to succeed or fail on the active generation.

        Returns ``True`` only when the active generation explicitly succeeded preflight;
        returns ``False`` on timeout, shutdown, or fatal error. If a path-root migration
        restarts into a replacement generation, continues waiting until the replacement
        generation's preflight resolves or ``timeout`` expires.
        """
        deadline = time.monotonic() + timeout
        while True:
            with self._lock:
                ev = self.startup_preflight_completed
                gen = self._generation
                if ev.is_set():
                    if self._preflight_succeeded and self._preflight_generation == gen:
                        return True
                    # Terminal stop/failure: neither running nor awaiting reconnect.
                    if not self.running.is_set() and not self.autostart.is_set():
                        return False
                elif (
                    not self.running.is_set()
                    and not self.autostart.is_set()
                    and self._migration_owner_gen != gen
                ):
                    return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            if not ev.wait(timeout=min(0.2, remaining)):
                continue
            with self._lock:
                if self._generation != gen:
                    # Generation changed (e.g. migration restarted sync or stopped);
                    # re-evaluate on the active generation.
                    continue
                return self._preflight_succeeded and self._preflight_generation == gen

    def _stop_internal(
        self,
        *,
        expected_generation: int | None = None,
        set_autostart: bool = False,
        log_paused: bool = True,
        close_connection_helper: bool = False,
        always_cancel: bool = True,
        keep_preflight_pending: bool = False,
        entering_migration: bool = False,
    ) -> int | None:
        with self._lock:
            if (
                expected_generation is not None
                and self._generation != expected_generation
            ):
                return None

            if close_connection_helper:
                self._connection_helper_running = False
                self._connection_helper_stop.set()
                self._connection_helper_wake.set()
            elif self.running.is_set():
                self._logger.info("Shutting down threads...")

            self._generation += 1
            stopped_gen = self._generation
            self._restart_after_migration = False
            if entering_migration:
                # Publish migration ownership atomically with the generation bump
                # BEFORE waking preflight waiters so foreground startup never treats
                # worker-joining during migration as a terminal stop.
                self._migration_owner_gen = stopped_gen
            old_cancel = self._cancel_event
            self._cancel_event = Event()
            old_cancel.set()

            self.sync.fs_events.disable()
            self.running.clear()
            old_startup_completed = self.startup_completed
            self.startup_completed = Event()
            old_startup_completed.set()
            old_preflight = self.startup_preflight_completed
            self._preflight_succeeded = False
            self.startup_preflight_completed = Event()
            if not (keep_preflight_pending or set_autostart):
                # Terminal stop/pause/fatal-error resolves preflight immediately.
                self.startup_preflight_completed.set()
            old_preflight.set()
            if set_autostart:
                self.autostart.set()
            else:
                self.autostart.clear()
            workers = list(self._worker_threads)
            self._worker_threads.clear()
            observer = self.local_observer_thread
            self.local_observer_thread = None

        if always_cancel or self.sync.busy():
            self.sync.cancel_sync(cancel_event=old_cancel)

        if observer:
            observer.stop()
            observer.join(timeout=2.0)

        self._join_workers(workers, timeout=2.0)

        if set_autostart and not close_connection_helper:
            # Wake connection_monitor AFTER teardown finishes so reconnect
            # never overlaps shutdown and obeys connection_check_interval spacing.
            self._connection_helper_wake.set()

        if close_connection_helper and self.connection_helper.is_alive():
            self.connection_helper.join(timeout=1.0)

        if log_paused:
            self._logger.info(PAUSED)

        return stopped_gen

    def stop(self) -> None:
        """Stops syncing and shuts down worker threads cleanly."""
        self._stop_internal(log_paused=True, always_cancel=True)

    def close(self) -> None:
        """Stops background helpers and active sync threads without extra pause logs."""
        self._stop_internal(
            log_paused=False,
            close_connection_helper=True,
            always_cancel=False,
        )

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

    def check_and_update_path_root(
        self, *, expected_generation: int | None = None
    ) -> bool:
        """
        Checks if the user's root namespace corresponds to the currently configured
        path root. Updates the root namespace if required and migrates the local
        folder structure. Syncing will be paused during the migration.

        :param expected_generation: When called by a sync worker, refuse to stop or
            migrate if a newer generation has already replaced it.
        :returns: Whether the path root was updated.
        """
        with self._migration_lock:
            self._assert_no_interrupted_migration()

            with self._lock:
                if (
                    expected_generation is not None
                    and self._generation != expected_generation
                ):
                    return False

            if self._needs_path_root_update():
                with self._lock:
                    if (
                        expected_generation is not None
                        and self._generation != expected_generation
                    ):
                        return False
                    was_running = self.running.is_set()

                migration_gen = self._stop_internal(
                    expected_generation=expected_generation,
                    log_paused=True,
                    always_cancel=True,
                    keep_preflight_pending=True,
                    entering_migration=True,
                )
                if migration_gen is None:
                    return False

                # Re-validate generation ownership AFTER worker joining and BEFORE any
                # filesystem mutation so an obsolete worker can never migrate after a
                # replacement generation or pause intervened.
                with self._lock:
                    if (
                        self._generation != migration_gen
                        or not self._connection_helper_running
                    ):
                        if self._migration_owner_gen == migration_gen:
                            self._migration_owner_gen = None
                        return False
                    self._migration_active = True
                    self._restart_after_migration = False

                try:
                    self._update_path_root()
                except Exception as err:
                    if expected_generation is not None:
                        # Migration intentionally bumped self._generation when stopping
                        # workers above; report migration failures directly instead of
                        # letting the outer worker handler treat them as obsolete.
                        title = getattr(err, "title", "Unexpected error")
                        message = getattr(
                            err, "message", "Please restart to continue syncing"
                        )
                        self._logger.error(title, exc_info=True)
                        if self.desktop_notifier:
                            self.desktop_notifier.notify(
                                title, message, level=notify.ERROR
                            )
                    with self._lock:
                        self._migration_active = False
                        if self._migration_owner_gen == migration_gen:
                            self._migration_owner_gen = None
                        self._restart_after_migration = False
                        if not self.running.is_set():
                            self.autostart.clear()
                            self._preflight_succeeded = False
                            self.startup_preflight_completed.set()
                    raise

                with self._lock:
                    self._migration_active = False
                    if self._migration_owner_gen == migration_gen:
                        self._migration_owner_gen = None
                    restart_requested = self._restart_after_migration
                    self._restart_after_migration = False
                    should_restart = self._connection_helper_running and (
                        restart_requested
                        or (was_running and self._generation == migration_gen)
                    )
                    if should_restart:
                        self._logger.info("Restarting sync")
                        self.start()
                    elif not self.running.is_set():
                        self._preflight_succeeded = False
                        self.startup_preflight_completed.set()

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
            except OSError as exc:
                raise os_to_maestral_error(
                    exc, local_path=self.sync.dropbox_path
                ) from exc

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
            with os.scandir(self.sync.dropbox_path) as it:
                local_dropbox_dirlist = list(it)
        except (FileNotFoundError, NotADirectoryError):
            title = "Dropbox folder missing"
            msg = (
                "Please move the Dropbox folder back to its original location or "
                "restart Maestral to set up a new folder."
            )
            raise NoDropboxDirError(title, msg)
        except OSError as exc:
            raise os_to_maestral_error(
                exc, local_path=self.sync.dropbox_path
            ) from exc

        with self.sync.sync_lock:
            self.sync.ensure_relocation_reconciled()
            self._assert_no_interrupted_migration(local_dropbox_dirlist)
            # Complete pending exclusion cleanups against the PRE-MIGRATION layout
            # before moving any directories (never replay old paths post-migration).
            try:
                self.sync.resume_pending_excluded_deletions(raise_on_error=False)
            except Exception:
                pass
            try:
                with os.scandir(self.sync.dropbox_path) as it:
                    local_dropbox_dirlist = list(it)
            except OSError as exc:
                raise os_to_maestral_error(
                    exc, local_path=self.sync.dropbox_path
                ) from exc
            old_excluded_items = self.sync.excluded_items

            new_user_home_path_lower = normalize(new_user_home_path)
            home_changed = (
                current_root_type == "team"
                and new_root_type == "team"
                and (
                    current_user_home_path_lower != new_user_home_path_lower
                    or current_user_home_path != new_user_home_path
                )
            )

            top_home_lower = normalize(
                current_user_home_path.lstrip("/").split("/", 1)[0]
            )
            old_home_root = None
            if current_root_type == "team" and new_root_type in ("user", "team"):
                try:
                    if self.sync.is_fs_case_sensitive:
                        exact_home = os.path.normpath(
                            os.path.join(
                                self.sync.dropbox_path,
                                current_user_home_path.lstrip("/"),
                            )
                        )
                        dir_candidates = [
                            c
                            for c in get_existing_equivalent_paths(
                                current_user_home_path, root=self.sync.dropbox_path
                            )
                            if os.path.isdir(c) and not os.path.islink(c)
                        ]
                        exact_matches = [
                            c
                            for c in dir_candidates
                            if os.path.normpath(c) == exact_home
                        ]
                        if exact_matches:
                            old_home_root = exact_matches[0]
                        else:
                            idx_home = self.sync.get_index_entry(
                                current_user_home_path_lower
                            )
                            idx_matches: list[str] = []
                            if idx_home is not None and idx_home.dbx_path_cased:
                                idx_norm = os.path.normpath(
                                    self.sync.to_local_path_from_cased(
                                        idx_home.dbx_path_cased
                                    )
                                )
                                idx_matches = [
                                    c
                                    for c in dir_candidates
                                    if os.path.normpath(c) == idx_norm
                                ]
                            if idx_matches:
                                old_home_root = idx_matches[0]
                            elif len(dir_candidates) == 1:
                                old_home_root = dir_candidates[0]
                            elif len(dir_candidates) > 1:
                                raise MaestralApiError(
                                    "Cannot identify personal files during team migration",
                                    "Multiple case-variant personal folders exist on this "
                                    "case-sensitive filesystem and none matches the expected "
                                    f'"{current_user_home_path}" spelling. Disambiguate '
                                    "them before retrying the migration.",
                                )
                            else:
                                raise FileNotFoundError(exact_home)
                    else:
                        old_home_root = to_existing_unnormalized_path(
                            current_user_home_path, root=self.sync.dropbox_path
                        )
                except (FileNotFoundError, NotADirectoryError):
                    if new_root_type == "user" or home_changed:
                        # Earlier versions left no journal. A missing personal folder plus
                        # unindexed files may be the result of a partly completed move.
                        non_cache_entries = [
                            e for e in local_dropbox_dirlist if e.name != FILE_CACHE
                        ]
                        if non_cache_entries and (
                            self.sync.get_index_entry(current_user_home_path_lower)
                            or any(
                                not self.sync.get_index_entry_for_local_path(entry.path)
                                for entry in non_cache_entries
                            )
                        ):
                            raise MaestralApiError(
                                "Cannot identify personal files during team migration",
                                "Your personal folder is missing. Back up the Dropbox folder "
                                "and restore the personal folder before retrying the migration.",
                            ) from None

            def _is_personal_home_entry(entry: os.DirEntry[str]) -> bool:
                if old_home_root is not None:
                    return is_equal_or_child(
                        os.path.normpath(old_home_root),
                        os.path.normpath(entry.path),
                        case_sensitive=self.sync.is_fs_case_sensitive,
                    )
                return (
                    entry.is_dir(follow_symlinks=False)
                    and normalize(entry.name) == top_home_lower
                )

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
                        if entry.path != tmpdir and entry.name != FILE_CACHE:
                            new_path = f"{tmpdir}/{entry.name}"
                            self._logger.debug(
                                "Moving to personal folder: %r → %r",
                                entry.path,
                                new_path,
                            )
                            move(entry.path, new_path, raise_error=True)

                    os.makedirs(
                        os.path.dirname(local_user_home_path), exist_ok=True
                    )
                    self._logger.debug("Moving %r → %r", tmpdir, local_user_home_path)
                    os.rename(tmpdir, local_user_home_path)
                except Exception:
                    self._cleanup_empty_migration_dir(tmpdir)
                    raise

                self._logger.debug("Migrating excluded items")
                new_excluded = {
                    new_user_home_path_lower + path for path in old_excluded_items
                }
                self.sync.remap_pending_exclusions_for_path_root(
                    new_excluded, lambda p: new_user_home_path_lower + p
                )
                self.sync.excluded_items = new_excluded

            elif new_root_type == "user" and current_root_type == "team":
                # User left a team.
                self._logger.info("User left team. Updating folder layout.")
                if self.desktop_notifier:
                    self.desktop_notifier.notify(
                        "Left Dropbox Team",
                        "Migrating user files and removing team folders",
                    )

                # Remove synced team folders; preserve any containing unsynced local content.
                # Keep Maestral's own cache directory at the Dropbox root.
                for entry in local_dropbox_dirlist:
                    if entry.name != FILE_CACHE and not _is_personal_home_entry(entry):
                        self._remove_or_preserve_team_entry(entry)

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
                        with os.scandir(tmpdir) as scan_it:
                            staged_entries = list(scan_it)
                        for entry in staged_entries:
                            new_path = f"{self.sync.dropbox_path}/{entry.name}"
                            try:
                                move(
                                    entry.path,
                                    new_path,
                                    raise_error=True,
                                    overwrite=False,
                                )
                            except FileExistsError:
                                # Preserve any pre-existing colliding item at root
                                # instead of overwriting it (protects open writers).
                                parent_dir = os.path.dirname(
                                    os.path.normpath(self.sync.dropbox_path)
                                )
                                for _b_attempt in range(16):
                                    suffix = (
                                        "unsynced team backup"
                                        if _b_attempt < 8
                                        else f"unsynced team backup {_b_attempt}"
                                    )
                                    backup_dest = generate_cc_name(
                                        os.path.join(parent_dir, entry.name),
                                        suffix=suffix,
                                    )
                                    try:
                                        move(
                                            new_path,
                                            backup_dest,
                                            raise_error=True,
                                            overwrite=False,
                                        )
                                        break
                                    except FileExistsError:
                                        continue
                                else:
                                    raise FileExistsError(
                                        f'Could not back up colliding "{new_path}"'
                                    )
                                move(
                                    entry.path,
                                    new_path,
                                    raise_error=True,
                                    overwrite=False,
                                )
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
                new_excluded = {
                    removeprefix(path, current_user_home_path_lower)
                    for path in old_excluded_items
                    if is_child(path, current_user_home_path_lower)
                }
                self.sync.remap_pending_exclusions_for_path_root(
                    new_excluded,
                    lambda p: (
                        removeprefix(p, current_user_home_path_lower)
                        if is_child(p, current_user_home_path_lower)
                        else None
                    ),
                )
                self.sync.excluded_items = new_excluded

            elif new_root_type == "team" and current_root_type == "team":
                # User switched between different teams.
                self._logger.info("User switched teams. Updating team folders.")
                if self.desktop_notifier:
                    self.desktop_notifier.notify(
                        f"Switched teams to {team_name}", "Updating team folders"
                    )

                # Remove synced team folders; preserve any containing unsynced local content.
                # Keep Maestral's own cache directory at the Dropbox root.
                for entry in local_dropbox_dirlist:
                    if entry.name != FILE_CACHE and not _is_personal_home_entry(entry):
                        self._remove_or_preserve_team_entry(entry)
                        self._logger.debug("Processed team folder: %r", entry.path)

                # If the personal home folder path changed (including case-only
                # renames such as /Home -> /HOME), relocate the physical personal
                # directory under the migration journal.
                if (
                    home_changed
                    and old_home_root is not None
                    and os.path.normpath(old_home_root)
                    != os.path.normpath(local_user_home_path)
                ):
                    tmpdir = mkdtemp(
                        prefix=_MIGRATION_DIR_PREFIX, dir=self.sync.dropbox_path
                    )
                    journal_payload["staging_dir"] = tmpdir
                    self._write_migration_journal(journal_payload)
                    try:
                        os.rename(old_home_root, tmpdir)
                        os.makedirs(
                            os.path.dirname(local_user_home_path), exist_ok=True
                        )
                        self._logger.debug(
                            "Moving personal home %r → %r", tmpdir, local_user_home_path
                        )
                        os.rename(tmpdir, local_user_home_path)
                    except Exception:
                        self._cleanup_empty_migration_dir(tmpdir)
                        raise

                # Migrate excluded items:
                # Prune all old team folders and remap personal exclusions to new home.
                self._logger.debug("Migrating excluded items")
                if home_changed:
                    migrated_excluded: set[str] = set()
                    for path in old_excluded_items:
                        if path == current_user_home_path_lower:
                            migrated_excluded.add(new_user_home_path_lower)
                        elif is_child(path, current_user_home_path_lower):
                            migrated_excluded.add(
                                new_user_home_path_lower
                                + removeprefix(path, current_user_home_path_lower)
                            )

                    def _remap_team_home(p: str) -> str | None:
                        if p == current_user_home_path_lower:
                            return new_user_home_path_lower
                        if is_child(p, current_user_home_path_lower):
                            return new_user_home_path_lower + removeprefix(
                                p, current_user_home_path_lower
                            )
                        return None

                    self.sync.remap_pending_exclusions_for_path_root(
                        migrated_excluded, _remap_team_home
                    )
                    self.sync.excluded_items = migrated_excluded
                else:
                    kept_excluded = {
                        path
                        for path in old_excluded_items
                        if is_equal_or_child(path, current_user_home_path_lower)
                    }
                    self.sync.remap_pending_exclusions_for_path_root(
                        kept_excluded,
                        lambda p: (
                            p
                            if is_equal_or_child(p, current_user_home_path_lower)
                            else None
                        ),
                    )
                    self.sync.excluded_items = kept_excluded

            # Update path root of client and reset index/cursors before clearing
            # the recovery journal so a late crash cannot resume with a stale index.
            self.sync.client.update_path_root(root_info)
            self.sync.reset_sync_state()

            if is_destructive_migration:
                self._clear_migration_journal()

    def _has_unsynced_local_content(self, local_path: str) -> bool:
        """
        Returns True if ``local_path`` (or any descendant, including ``.mignore``d or
        unreadable entries) has persisted upload errors, is absent from our index,
        mismatches indexed type/target, or has unsynced local modifications.

        Fails safe (returns ``True``) whenever synchronized status cannot be proven.
        """
        try:
            dbx_path_lower = self.sync.to_dbx_path_lower(local_path)
            if self.sync.sync_errors_for_path(
                dbx_path_lower, direction=SyncDirection.Up
            ):
                return True

            root_stat = os.lstat(local_path)
            root_entry = self.sync.get_index_entry_for_local_path(local_path)
            if root_entry is None:
                return True
            root_is_link = os.path.islink(local_path)
            root_is_dir = not root_is_link and os.path.isdir(local_path)
            if root_is_dir != root_entry.is_directory:
                return True
            if root_is_link:
                if root_entry.symlink_target != os.readlink(local_path):
                    return True
            elif not root_is_dir:
                if root_entry.symlink_target is not None or root_entry.last_sync is None:
                    return True
                if (
                    root_stat.st_ctime > root_entry.last_sync
                    or root_stat.st_mtime > root_entry.last_sync
                ):
                    return True
                if self.sync._has_active_writer(local_path):
                    return True

            if root_is_dir:
                stack = [local_path]
                while stack:
                    cur_dir = stack.pop()
                    with os.scandir(cur_dir) as it:
                        for child in it:
                            child_stat = child.stat(follow_symlinks=False)
                            child_is_link = child.is_symlink()
                            child_is_dir = not child_is_link and child.is_dir(
                                follow_symlinks=False
                            )
                            child_entry = self.sync.get_index_entry_for_local_path(
                                child.path
                            )
                            if child_entry is None:
                                return True
                            if child_is_dir != child_entry.is_directory:
                                return True
                            if child_is_link:
                                if child_entry.symlink_target != os.readlink(child.path):
                                    return True
                            elif child_is_dir:
                                stack.append(child.path)
                            else:
                                if (
                                    child_entry.symlink_target is not None
                                    or child_entry.last_sync is None
                                ):
                                    return True
                                if (
                                    child_stat.st_ctime > child_entry.last_sync
                                    or child_stat.st_mtime > child_entry.last_sync
                                ):
                                    return True
                                if self.sync._has_active_writer(child.path):
                                    return True

            return self.sync._ctime_newer_than_last_sync(local_path)
        except Exception:
            # Fail safe: preserve content when unsynced status cannot be proven false.
            return True

    def _remove_or_preserve_team_entry(self, entry: os.DirEntry[str]) -> None:
        def _preserve_entry() -> None:
            parent_dir = os.path.dirname(os.path.normpath(self.sync.dropbox_path))
            preserved_dest = ""
            for _b_attempt in range(16):
                suffix = (
                    "unsynced team backup"
                    if _b_attempt < 8
                    else f"unsynced team backup {_b_attempt}"
                )
                cand = generate_cc_name(
                    os.path.join(parent_dir, entry.name),
                    suffix=suffix,
                )
                try:
                    move(entry.path, cand, raise_error=True, overwrite=False)
                    preserved_dest = cand
                    break
                except FileExistsError:
                    continue
            if not preserved_dest:
                raise FileExistsError(
                    f'Could not back up unsynced team entry "{entry.path}"'
                )
            self._logger.warning(
                "Preserved team entry with unsynced local content: %r -> %r",
                entry.path,
                preserved_dest,
            )
            if self.desktop_notifier:
                self.desktop_notifier.notify(
                    "Preserved unsynced team files",
                    f'Moved "{entry.name}" to "{preserved_dest}" before team migration.',
                    level=notify.SYNCISSUE,
                )

        if self._has_unsynced_local_content(entry.path):
            _preserve_entry()
        elif not self.sync._delete_verified_team_entry(entry.path):
            if os.path.lexists(entry.path):
                _preserve_entry()

    def _is_current_generation(self, generation: int, running: Event) -> bool:
        return running.is_set() and self._generation == generation

    # ---- thread methods --------------------------------------------------------------

    def connection_monitor(self) -> None:
        """
        Monitors the connection to Dropbox servers. Pauses syncing when the connection
        is lost and resumes syncing when reconnected and syncing has not been paused by
        the user.
        """
        while self._connection_helper_running:
            connected = check_connection(DROPBOX_API_HOSTNAME)

            # A pause or close may have arrived while the network check was in flight.
            # Keep the autostart check and restart atomic with respect to stop().
            with self._lock:
                if not self._connection_helper_running:
                    return
                if connected != self.connected:
                    self._logger.info(CONNECTED if connected else CONNECTING)

                if connected and not self.running.is_set() and self.autostart.is_set():
                    self.start()

                self.connected = connected

            wait_interval = (
                _HEALTHY_CONNECTION_CHECK_INTERVAL
                if self.connected
                and self.running.is_set()
                and self.connection_check_interval >= 10
                else self.connection_check_interval
            )
            if self._connection_helper_wake.wait(wait_interval):
                self._connection_helper_wake.clear()
                if (
                    self._connection_helper_running
                    and not self._connection_helper_stop.is_set()
                ):
                    # Preserve minimum connection_check_interval pacing after a
                    # disconnect wake so persistent 5xx responses cannot restart-loop.
                    self._connection_helper_stop.wait(self.connection_check_interval)

    def download_worker(
        self,
        running: Event,
        startup_completed: Event,
        autostart: Event,
        generation: int | None = None,
        cancel_event: Event | None = None,
    ) -> None:
        """
        Worker to sync changes of remote Dropbox with local folder.

        :param running: Event to shut down local file event handler and worker threads.
        :param startup_completed: Set when startup sync is completed.
        :param autostart: Set when syncing should automatically resume on connection.
        :param generation: Worker generation identifier.
        :param cancel_event: Generation-scoped cancellation event.
        """
        gen = self._generation if generation is None else generation
        cancel = self._cancel_event if cancel_event is None else cancel_event
        startup_completed.wait()

        next_root_check = 0.0
        poll_backoff = self.connection_check_interval
        with self.sync.bind_cancel_event(cancel):
            while self._is_current_generation(gen, running):
                with self._handle_sync_thread_errors(running, autostart, gen):
                    cursor = self.sync.remote_cursor
                    try:
                        has_changes = self.sync.wait_for_remote_changes(cursor)
                    except DropboxConnectionError:
                        # A broken notification socket (e.g. after sleep) does
                        # not invalidate the local watcher or the saved cursor.
                        # Check the main API after a cancellable delay. Failure
                        # there still goes through normal disconnect recovery.
                        self._logger.debug(
                            "Notification connection lost, checking changes in %s s",
                            poll_backoff,
                        )
                        if cancel.wait(poll_backoff):
                            return
                        poll_backoff = min(
                            2 * poll_backoff, _HEALTHY_CONNECTION_CHECK_INTERVAL
                        )
                        has_changes = True
                    else:
                        poll_backoff = self.connection_check_interval

                    if not self._is_current_generation(gen, running):
                        return

                    # Only space out idle checks. Verify the namespace before every
                    # download and stop here if the Dropbox folder has moved.
                    if has_changes or time.monotonic() >= next_root_check:
                        if self.check_and_update_path_root(expected_generation=gen):
                            return
                        next_root_check = time.monotonic() + _IDLE_ROOT_CHECK_INTERVAL

                    if not self._is_current_generation(gen, running):
                        return

                    self.sync.ensure_dropbox_folder_present()

                    if has_changes:
                        with self.sync_status.active("download"):
                            self._logger.info(SYNCING)
                            self.sync.download_sync_cycle()

                            if not self._is_current_generation(gen, running):
                                return
                            self._refresh_space_usage()

                        if not self._is_current_generation(gen, running):
                            return
                        if not self.sync_status.is_syncing:
                            self._logger.info(IDLE)

        _free_memory()

    def _refresh_space_usage(self) -> PersonalSpaceUsage | None:
        """Refreshes cached quota display without aborting sync on transient errors.

        Does not clear the upload quota gate; :meth:`_maybe_probe_quota_recovery`
        solely owns releasing the gate and queuing retries so freed space never
        strands blocked uploads.
        """
        try:
            return self.sync.client.get_space_usage()
        except (DropboxConnectionError, DropboxServerError) as err:
            self._logger.debug("Could not refresh space usage: %s", err)
            return None

    def _maybe_probe_quota_recovery(
        self, next_probe_at: float | None, backoff: float
    ) -> tuple[float | None, float]:
        """
        Dedicated exponential-backoff quota probe and sole owner of releasing the
        quota gate. Only retries quota-blocked files that fit within available free
        space, and only resets backoff once no quota errors remain.
        """
        if not self.sync.upload_quota_paused:
            if backoff > _SYNC_ERROR_RETRY_INITIAL and not any(
                e.type == "InsufficientSpaceError" for e in self.sync.upload_errors
            ):
                return None, _SYNC_ERROR_RETRY_INITIAL
            return None, backoff

        now = time.monotonic()
        if next_probe_at is None:
            return now + backoff, backoff
        if now < next_probe_at:
            return next_probe_at, backoff

        usage = self._refresh_space_usage()
        if usage is None:
            next_backoff = min(backoff * 2, _SYNC_ERROR_RETRY_MAX)
            return now + next_backoff, next_backoff

        avail = available_quota_bytes(usage)
        quota_errors = [
            e for e in self.sync.upload_errors if e.type == "InsufficientSpaceError"
        ]

        if not quota_errors:
            if avail is None or avail > 0:
                self.sync.clear_upload_quota_pause()
                return None, _SYNC_ERROR_RETRY_INITIAL
            next_backoff = min(backoff * 2, _SYNC_ERROR_RETRY_MAX)
            return now + next_backoff, next_backoff

        next_backoff = min(backoff * 2, _SYNC_ERROR_RETRY_MAX)

        if avail is None:
            self.sync.clear_upload_quota_pause()
            self.sync.queue_upload_error_retries(include_quota_errors=True)
            return None, next_backoff

        fitting = 0
        still_too_large = 0
        for err in quota_errors:
            lp = err.local_path or self.sync.to_local_path_from_cased(err.dbx_path)
            exists_flag, _, perm_err = self.sync._safe_path_status(lp)
            if perm_err is not None or not exists_flag:
                continue
            try:
                fsize = os.lstat(lp).st_size
            except OSError:
                continue
            if avail > 0 and fsize <= avail:
                fitting += 1
            else:
                still_too_large += 1

        if avail > 0 and still_too_large == 0:
            self.sync.clear_upload_quota_pause()
            self.sync.queue_upload_error_retries(include_quota_errors=True)
            # Keep advancing backoff until the retried uploads actually clear all
            # quota errors, preventing 60s loops if Dropbox still refuses an upload.
            return None, next_backoff

        # Keep quota limit active for oversized files, while updating free_bytes so
        # smaller files that fit can proceed (or be retried once if newly fitting).
        self.sync.update_quota_free_bytes(avail)
        if fitting > 0:
            self.sync.queue_upload_error_retries(include_quota_errors=True)

        return now + next_backoff, next_backoff

    def _maybe_retry_upload_errors(
        self, next_retry_at: float | None, backoff: float
    ) -> tuple[float | None, float]:
        new_seq = self.sync._upload_error_seq
        clear_seq = self.sync._sync_error_clear_seq
        new_error_arrived = new_seq != self._upload_retry_seen_seq
        errors_cleared = clear_seq != self._upload_retry_seen_clear_seq

        now = time.monotonic()
        if not new_error_arrived and not errors_cleared:
            if next_retry_at is None or now < next_retry_at:
                return next_retry_at, backoff

        self._upload_retry_seen_seq = new_seq
        self._upload_retry_seen_clear_seq = clear_seq

        non_quota_errors = [
            e for e in self.sync.upload_errors if e.type != "InsufficientSpaceError"
        ]
        if not non_quota_errors:
            return None, _SYNC_ERROR_RETRY_INITIAL

        # Execute an already-due retry BEFORE resetting backoff so continuous new
        # errors cannot starve due retries.
        if next_retry_at is not None and now >= next_retry_at:
            self.sync.queue_upload_error_retries(include_quota_errors=False)
            next_backoff = (
                _SYNC_ERROR_RETRY_INITIAL
                if new_error_arrived
                else min(backoff * 2, _SYNC_ERROR_RETRY_MAX)
            )
            return now + next_backoff, next_backoff

        # Reset backoff when a brand-new upload error appears so a permanent error
        # waiting at 60 min never delays newly failed transient uploads, while using
        # min(existing, now + 60) so steady new errors cannot push back an earlier deadline.
        if new_error_arrived or next_retry_at is None:
            target = now + _SYNC_ERROR_RETRY_INITIAL
            if next_retry_at is not None:
                target = min(next_retry_at, target)
            return target, _SYNC_ERROR_RETRY_INITIAL

        return next_retry_at, backoff

    def _maybe_retry_download_errors(
        self,
        gen: int,
        running: Event,
        next_retry_at: float | None,
        backoff: float,
    ) -> tuple[float | None, float]:
        new_seq = self.sync._download_error_seq
        clear_seq = self.sync._sync_error_clear_seq
        new_error_arrived = new_seq != self._download_retry_seen_seq
        errors_cleared = clear_seq != self._download_retry_seen_clear_seq

        now = time.monotonic()
        if not new_error_arrived and not errors_cleared:
            if next_retry_at is None or now < next_retry_at:
                return next_retry_at, backoff

        self._download_retry_seen_seq = new_seq
        self._download_retry_seen_clear_seq = clear_seq

        download_errors = self.sync.download_errors
        if not download_errors:
            return None, _SYNC_ERROR_RETRY_INITIAL

        if next_retry_at is not None and now >= next_retry_at:
            for err in download_errors:
                if not self._is_current_generation(gen, running):
                    break
                if self.sync.is_excluded_by_user(err.dbx_path_lower):
                    self.sync.clear_sync_errors_for_path(
                        err.dbx_path_lower, direction=SyncDirection.Down
                    )
                    continue
                if err.dbx_path_lower not in self.download_queue:
                    self.download_queue.put(err.dbx_path_lower)
            next_backoff = (
                _SYNC_ERROR_RETRY_INITIAL
                if new_error_arrived
                else min(backoff * 2, _SYNC_ERROR_RETRY_MAX)
            )
            return now + next_backoff, next_backoff

        if new_error_arrived or next_retry_at is None:
            target = now + _SYNC_ERROR_RETRY_INITIAL
            if next_retry_at is not None:
                target = min(next_retry_at, target)
            return target, _SYNC_ERROR_RETRY_INITIAL

        return next_retry_at, backoff

    def download_worker_added_item(
        self,
        running: Event,
        startup_completed: Event,
        autostart: Event,
        generation: int | None = None,
        cancel_event: Event | None = None,
    ) -> None:
        """
        Worker to download items which have been newly included in sync.

        :param running: Event to shut down local file event handler and worker threads.
        :param startup_completed: Set when startup sync is completed.
        :param autostart: Set when syncing should automatically resume on connection.
        :param generation: Worker generation identifier.
        :param cancel_event: Generation-scoped cancellation event.
        """
        gen = self._generation if generation is None else generation
        cancel = self._cancel_event if cancel_event is None else cancel_event
        startup_completed.wait()

        retry_backoff = _SYNC_ERROR_RETRY_INITIAL
        next_retry_at: float | None = None
        self._download_retry_seen_seq = -1
        self._download_retry_seen_clear_seq = -1

        with self.sync.bind_cancel_event(cancel):
            while self._is_current_generation(gen, running):
                with self._handle_sync_thread_errors(running, autostart, gen):
                    next_retry_at, retry_backoff = self._maybe_retry_download_errors(
                        gen, running, next_retry_at, retry_backoff
                    )
                    try:
                        dbx_path_lower = self.download_queue.get(timeout=2)
                    except Empty:
                        continue

                    if not self._is_current_generation(gen, running):
                        self.download_queue.requeue(dbx_path_lower)
                        return

                    with self.sync.sync_lock:
                        if not self._is_current_generation(gen, running):
                            self.download_queue.requeue(dbx_path_lower)
                            return
                        with self.sync_status.active("folder_download"):
                            try:
                                self.sync.get_remote_item(dbx_path_lower)
                            except BaseException:
                                self.download_queue.requeue(dbx_path_lower)
                                raise
                            self.download_queue.task_done(dbx_path_lower)
                        if not self.sync_status.is_syncing:
                            self._logger.info(IDLE)

        _free_memory()

    def _maybe_run_fallback_rescan(self) -> bool:
        """Runs a full local consistency scan if none has completed in 24 hours."""
        last_scan = self.sync.last_full_local_scan_mono
        if last_scan <= 0.0:
            return False
        if time.monotonic() - last_scan < _FALLBACK_RESCAN_INTERVAL:
            return False
        with self.sync_status.active("upload"):
            self._logger.info("Running periodic 24-hour local consistency scan")
            self.sync.upload_local_changes_while_inactive(remove_ignored=False)
        return True

    def upload_worker(
        self,
        running: Event,
        startup_completed: Event,
        autostart: Event,
        generation: int | None = None,
        cancel_event: Event | None = None,
    ) -> None:
        """
        Worker to sync local changes to remote Dropbox.

        :param running: Event to shut down local file event handler and worker threads.
        :param startup_completed: Set when startup sync is completed.
        :param autostart: Set when syncing should automatically resume on connection.
        :param generation: Worker generation identifier.
        :param cancel_event: Generation-scoped cancellation event.
        """
        gen = self._generation if generation is None else generation
        cancel = self._cancel_event if cancel_event is None else cancel_event
        startup_completed.wait()

        retry_backoff = _SYNC_ERROR_RETRY_INITIAL
        next_retry_at: float | None = None
        quota_backoff = _SYNC_ERROR_RETRY_INITIAL
        next_quota_probe_at: float | None = None
        self._upload_retry_seen_seq = -1
        self._upload_retry_seen_clear_seq = -1

        with self.sync.bind_cancel_event(cancel):
            while self._is_current_generation(gen, running):
                with self._handle_sync_thread_errors(running, autostart, gen):
                    next_quota_probe_at, quota_backoff = (
                        self._maybe_probe_quota_recovery(
                            next_quota_probe_at, quota_backoff
                        )
                    )
                    next_retry_at, retry_backoff = self._maybe_retry_upload_errors(
                        next_retry_at, retry_backoff
                    )
                    if self._maybe_run_fallback_rescan():
                        if not self._is_current_generation(gen, running):
                            return
                        if not self.sync_status.is_syncing:
                            self._logger.info(IDLE)
                    has_changes = self.sync.wait_for_local_changes()

                    if not self._is_current_generation(gen, running):
                        return

                    self.sync.ensure_dropbox_folder_present()

                    if has_changes:
                        did_work = self.sync.upload_sync_cycle(
                            on_work_start=lambda: self.sync_status.active("upload")
                        )
                        if did_work and not self.sync_status.is_syncing:
                            self._logger.info(IDLE)

        _free_memory()

    def startup_worker(
        self,
        running: Event,
        startup_completed: Event,
        autostart: Event,
        generation: int | None = None,
        cancel_event: Event | None = None,
        preflight_event: Event | None = None,
    ) -> None:
        """
        Worker to sync local changes to remote Dropbox.

        :param running: Event to shut down local file event handler and worker threads.
        :param startup_completed: Set when startup sync is completed.
        :param autostart: Set when syncing should automatically resume on connection.
        :param generation: Worker generation identifier.
        :param cancel_event: Generation-scoped cancellation event.
        :param preflight_event: Generation-owned preflight completion event.
        """
        gen = self._generation if generation is None else generation
        cancel = self._cancel_event if cancel_event is None else cancel_event
        own_preflight = (
            self.startup_preflight_completed
            if preflight_event is None
            else preflight_event
        )
        try:
            with self.sync.bind_cancel_event(cancel), self.sync_status.active("startup"):
                with self._handle_sync_thread_errors(running, autostart, gen):
                    if not self._is_current_generation(gen, running):
                        startup_completed.set()
                        return

                    # Fail early if Dropbox folder disappeared.
                    self.sync.ensure_dropbox_folder_present()

                    # Reload mignore rules.
                    self.sync.load_mignore_file()

                    self._refresh_space_usage()

                    if not self._is_current_generation(gen, running):
                        startup_completed.set()
                        return

                    # Update path root and migrate local folders. This is required when a
                    # user joins or leaves a team and their root namespace changes.
                    if self.check_and_update_path_root(expected_generation=gen):
                        startup_completed.set()
                        return

                    with self._lock:
                        if self._is_current_generation(gen, running):
                            self._preflight_succeeded = True
                            self._preflight_generation = gen
                            own_preflight.set()
                        else:
                            startup_completed.set()
                            return

                    if self._conf.get("sync", "download"):
                        # Retry failed downloads.
                        errors = self.sync.download_errors
                        if errors:
                            self._logger.info("Retrying failed syncs...")

                        for error in errors:
                            if not self._is_current_generation(gen, running):
                                startup_completed.set()
                                return
                            self.sync.get_remote_item(error.dbx_path_lower)

                        # Resume interrupted downloads.
                        if self.download_queue.qsize() > 0:
                            self._logger.info("Resuming interrupted syncs...")

                        while self.download_queue.has_pending():
                            if not self._is_current_generation(gen, running):
                                startup_completed.set()
                                return
                            dbx_path = self.download_queue.get()
                            try:
                                self.sync.get_remote_item(dbx_path)
                            except BaseException:
                                self.download_queue.requeue(dbx_path)
                                raise
                            self.download_queue.task_done(dbx_path)

                        if not self._is_current_generation(gen, running):
                            startup_completed.set()
                            return

                        self.sync.download_sync_cycle()

                    if not self._is_current_generation(gen, running):
                        startup_completed.set()
                        return

                    if self._conf.get("sync", "upload"):
                        self.sync.upload_local_changes_while_inactive()

                    if not self._is_current_generation(gen, running):
                        startup_completed.set()
                        return

                    self._logger.info(IDLE)
        finally:
            own_preflight.set()
            startup_completed.set()
            _free_memory()

    # ---- utilities -------------------------------------------------------------------

    @contextmanager
    def _handle_sync_thread_errors(
        self, running: Event, autostart: Event, generation: int | None = None
    ) -> Iterator[None]:
        gen = self._generation if generation is None else generation
        try:
            yield
        except CancelledError:
            # Shutdown will be handled externally.
            running.clear()
        except (DropboxConnectionError, DropboxServerError) as err:
            if (
                self._stop_internal(
                    expected_generation=gen,
                    set_autostart=True,
                    log_paused=True,
                    always_cancel=True,
                )
                is None
            ):
                self._logger.debug("Ignoring connection error from obsolete worker")
                return
            cause = err.__cause__ or err.__context__
            cause_detail = (
                f"{type(cause).__name__}: {cause}"
                if cause is not None
                else (err.message or err.title)
            )
            self._logger.info(
                "Connection interrupted in %s (%s: %s)",
                current_thread().name,
                type(err).__name__,
                cause_detail,
            )
            self._logger.debug("Connection error", exc_info=True)
            self._logger.info(DISCONNECTED)
            self._logger.info(CONNECTING)
        except PathRootError:
            if self._generation != gen:
                self._logger.debug("Ignoring path root error from obsolete worker")
                return
            self._logger.debug("API call failed due to path root error", exc_info=True)
            self.check_and_update_path_root(expected_generation=gen)
        except Exception as err:
            with self._lock:
                if self._generation != gen:
                    self._logger.debug("Ignoring error from obsolete worker: %r", err)
                    return
            title = getattr(err, "title", "Unexpected error")
            message = getattr(err, "message", "Please restart to continue syncing")
            self._logger.error(title, exc_info=True)
            if self.desktop_notifier:
                self.desktop_notifier.notify(title, message, level=notify.ERROR)
            self._stop_internal(
                expected_generation=gen,
                log_paused=True,
                always_cancel=True,
            )

    def __del__(self) -> None:
        try:
            self._connection_helper_running = False
            self._connection_helper_stop.set()
            self._connection_helper_wake.set()
            self.stop()
        except Exception:
            pass
