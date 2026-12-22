"""This module contains the main syncing functionality."""

from __future__ import annotations

import enum

# system imports
import errno
import gc
import json
import os
import os.path as osp
import random
import shutil
import signal
import sqlite3
import sys
import threading
import time
import urllib.parse
import uuid

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX platforms
    fcntl = None  # type: ignore[assignment]
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from datetime import datetime
from pprint import pformat
from queue import Empty, Queue
from stat import S_ISDIR, S_ISLNK, S_ISREG
from tempfile import NamedTemporaryFile
from threading import Condition, Event, RLock, current_thread
from typing import (
    Any,
    ParamSpec,
    TypeGuard,
    TypeVar,
    cast,
    overload,
)

# external imports
import click
import watchdog.events as _watchdog_events
from pathspec import PathSpec
from watchdog.events import (
    EVENT_TYPE_CREATED,
    EVENT_TYPE_DELETED,
    EVENT_TYPE_MODIFIED,
    EVENT_TYPE_MOVED,
    DirCreatedEvent,
    DirDeletedEvent,
    DirModifiedEvent,
    DirMovedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
    FileSystemEvent,
    FileSystemEventHandler,
    FileSystemMovedEvent,
)

# local imports
from . import notify
from .client import DropboxClient
from .config import MaestralConfig, MaestralState, PersistentMutableSet
from .constants import (
    EXCLUDED_DIR_NAMES,
    EXCLUDED_FILE_NAMES,
    FILE_CACHE,
    IDLE,
    MIGNORE_FILE,
    SYNCING,
)
from .core import (
    DeletedMetadata,
    FileMetadata,
    FolderMetadata,
    ListFolderResult,
    Metadata,
    WriteMode,
)
from .database.core import Database
from .database.orm import Manager
from .database.query import AllQuery, AndQuery, MatchQuery, PathTreeQuery, Query
from .errorhandling import convert_api_errors, os_to_maestral_error
from .exceptions import (
    CacheDirError,
    CancelledError,
    DatabaseError,
    DataChangedError,
    FileConflictError,
    FolderConflictError,
    InsufficientSpaceError,
    InvalidDbidError,
    IsAFolderError,
    MaestralApiError,
    NoDropboxDirError,
    NotAFolderError,
    NotFoundError,
    PathError,
    SyncError,
)
from .logging import scoped_logger
from .models import (
    ChangeType,
    HashCacheEntry,
    IndexEntry,
    ItemType,
    SyncDirection,
    SyncErrorEntry,
    SyncEvent,
    SyncStatus,
)
from .utils import exc_info_tuple, removeprefix, sanitize_string
from .utils.appdirs import get_data_path
from .utils.caches import LRUCache
from .utils.integration import CPU_CORE_COUNT, cpu_usage_percent
from .utils.path import (
    content_hash_with_stat,
    copy_file_metadata,
    delete,
    equal_but_for_unicode_norm,
    exists,
    generate_cc_name,
    get_existing_equivalent_paths,
    get_inode_identity,
    get_symlink_target,
    getsize,
    inode_identity_matches,
    is_child,
    is_equal_or_child,
    is_fs_case_sensitive,
    is_supported_item_mode,
    isdir,
    isfile,
    move,
    normalize,
    normalize_case,
    normalize_unicode,
    opener_no_symlink,
    rename_noreplace,
    to_existing_unnormalized_path,
    walk,
)

__all__ = [
    "Conflict",
    "SyncDirection",
    "FSEventHandler",
    "SyncEngine",
    "ActivityNode",
    "ActivityTree",
    "pf_repr",
]

umask = os.umask(0o22)
os.umask(umask)

NUM_THREADS = min(24, CPU_CORE_COUNT)

P = ParamSpec("P")
T = TypeVar("T")

# ======================================================================================
# Syncing functionality
# ======================================================================================


class Conflict(enum.Enum):
    """Enumeration of sync conflict types"""

    RemoteNewer = "remote newer"
    Conflict = "conflict"
    Identical = "identical"
    LocalNewerOrIdentical = "local newer or identical"


class _Ignore:
    def __init__(
        self,
        event: FileSystemEvent,
        start_time: float,
        ttl: float | None,
        recursive: bool,
    ) -> None:
        self.event = event
        self.start_time = start_time
        self.ttl = ttl
        self.recursive = recursive

    def __repr__(self) -> str:
        return (
            f"<{self.__class__.__name__}(event={self.event}, "
            f"recursive={self.recursive}, ttl={self.ttl})>"
        )


class FSEventHandler(FileSystemEventHandler):
    """A local file event handler

    Handles captured file events and adds them to :class:`SyncEngine`'s file event queue
    to be uploaded by :meth:`upload_worker`. This acts as a translation layer between
    :class:`watchdog.Observer` and :class:`SyncEngine`.

    White lists of event types to handle are supplied as ``file_event_types`` and
    ``dir_event_types``. This is for forward compatibility as additional event types
    may be added to watchdog in the future.

    :param file_event_types: Types of file events to handle. Acts as an allow list.
    :param dir_event_types: Types of folder events to handle. Acts as an allow list.

    :cvar float ignore_timeout: Timeout in seconds after which filters for ignored
        events will expire.
    """

    _ignored_events: set[_Ignore]
    local_file_event_queue: Queue[FileSystemEvent]

    def __init__(
        self,
        file_event_types: tuple[str, ...] = (
            EVENT_TYPE_CREATED,
            EVENT_TYPE_DELETED,
            EVENT_TYPE_MODIFIED,
            EVENT_TYPE_MOVED,
        ),
        dir_event_types: tuple[str, ...] = (
            EVENT_TYPE_CREATED,
            EVENT_TYPE_DELETED,
            EVENT_TYPE_MOVED,
        ),
    ) -> None:
        super().__init__()

        self._enabled = False
        self._events_lost = False
        self.has_events = Condition()

        self.file_event_types = file_event_types
        self.dir_event_types = dir_event_types

        self._ignored_events = set()
        self.ignore_timeout = 2.0
        self.ignore_symlinks = False
        self.local_file_event_queue = Queue()

    def observer_event_filter(self) -> list[type[FileSystemEvent]]:
        """
        Returns the watchdog event classes consumed by this handler, plus
        ``EventsLostEvent`` when supported by the installed ``watchdog`` version.
        """
        classes: list[type[FileSystemEvent]] = []
        cls: type[FileSystemEvent]
        for cls in (FileCreatedEvent, FileDeletedEvent, FileModifiedEvent, FileMovedEvent):
            if cls.event_type in self.file_event_types:
                classes.append(cls)
        for cls in (DirCreatedEvent, DirDeletedEvent, DirModifiedEvent, DirMovedEvent):
            if cls.event_type in self.dir_event_types:
                classes.append(cls)
        lost_event = getattr(_watchdog_events, "EventsLostEvent", None)
        if lost_event is not None:
            classes.append(lost_event)
        return classes

    @property
    def enabled(self) -> bool:
        """Whether queuing of events is enabled."""
        return self._enabled

    @property
    def events_lost(self) -> bool:
        """Whether the watcher reported dropped events awaiting reconciliation."""
        with self.has_events:
            return self._events_lost

    def enable(self) -> None:
        """Turn on queueing of events."""
        self._enabled = True

    def disable(self) -> None:
        """Turn off queueing of new events and remove all events from queue."""
        with self.has_events:
            self._enabled = False
            self._events_lost = False

            self.drain_queued_events()

    def on_events_lost(self, event: FileSystemEvent) -> None:
        """Records that watcher events were lost and wakes waiting upload workers."""
        with self.has_events:
            if not self._enabled:
                return
            self._events_lost = True
            self.has_events.notify_all()

    def clear_events_lost(self) -> None:
        """Begin a new scan with no outstanding loss notices."""
        with self.has_events:
            self._events_lost = False

    def drain_queued_events(self) -> list[FileSystemEvent]:
        """Removes and returns all currently queued raw filesystem events."""
        drained: list[FileSystemEvent] = []
        with self.has_events:
            while True:
                try:
                    drained.append(self.local_file_event_queue.get_nowait())
                except Empty:
                    break
        return drained

    @contextmanager
    def ignore(
        self, *events: FileSystemEvent, recursive: bool = True
    ) -> Iterator[None]:
        """A context manager to ignore local file events

        Once a matching event has been registered, further matching events will no
        longer be ignored unless ``recursive`` is ``True``. If no matching event has
        occurred before leaving the context, the event will be ignored for
        :attr:`ignore_timeout` sec after leaving then context and then discarded. This
        accounts for possible delays in the emission of local file system events.

        This context manager is used to filter out file system events caused by maestral
        itself, for instance during a download or when moving a conflict.

        :Example:

            Prevent triggereing a sync event when creating a local file:

            >>> from watchdog.events import FileCreatedEvent
            >>> from maestral.main import Maestral
            >>> m = Maestral()
            >>> with m.sync.fs_events.ignore(FileCreatedEvent('path')):
            ...     open('path').close()

        :param events: Local events to ignore.
        :param recursive: If ``True``, all child events of a directory event will be
            ignored as well. This parameter will be ignored for file events.
        """
        now = time.time()
        new_ignores = set()
        for e in events:
            new_ignores.add(
                _Ignore(
                    event=e,
                    start_time=now,
                    ttl=None,
                    recursive=recursive and e.is_directory,
                )
            )
        self._ignored_events.update(new_ignores)

        try:
            yield
        finally:
            for ignore in new_ignores:
                ignore.ttl = time.time() + self.ignore_timeout

    def expire_ignored_events(self) -> None:
        """Removes all expired ignore entries."""
        now = time.time()
        for ignore in self._ignored_events.copy():
            if ignore.ttl and ignore.ttl < now:
                self._ignored_events.discard(ignore)

    def _is_ignored(self, event: FileSystemEvent) -> bool:
        """
        Checks if a file system event should be explicitly ignored because it was
        triggered by Maestral itself.

        :param event: Local file system event.
        :returns: Whether the event should be ignored.
        """
        for ignore in self._ignored_events.copy():
            # Remove expired ignores.
            if ignore.ttl and ignore.ttl < time.time():
                self._ignored_events.discard(ignore)
                continue

            ignore_event = ignore.event
            recursive = ignore.recursive

            # Check if event is directly marked as to ignore.
            if event == ignore_event:
                if not recursive:
                    self._ignored_events.discard(ignore)
                return True

            # Check if event is marked as to ignore by a recursive parent. For moved
            # events, source and destination path must both be children of the
            # respective paths of the event to ignore. Creating and writing files inside
            # a recursively-ignored newly created folder can emit both created and
            # modified events on Linux inotify.
            elif recursive:
                if event.event_type != ignore_event.event_type and not (
                    ignore_event.event_type == EVENT_TYPE_CREATED
                    and event.event_type == EVENT_TYPE_MODIFIED
                ):
                    continue

                if not is_equal_or_child(event.src_path, ignore_event.src_path):
                    continue

                if isinstance(event, FileSystemMovedEvent) and isinstance(
                    ignore_event, FileSystemMovedEvent
                ):
                    if not is_equal_or_child(event.dest_path, ignore_event.dest_path):
                        continue

                return True

        return False

    def on_any_event(self, event: FileSystemEvent) -> None:
        """
        Checks if the system file event should be ignored. If not, adds it to the queue
        for events to upload. If syncing is paused or stopped, all events will be
        ignored.

        :param event: Watchdog file event.
        """
        # Ignore events if asked to do so.
        if not self._enabled:
            return

        # Handle only whitelisted dir event types.
        if event.is_directory and event.event_type not in self.dir_event_types:
            return

        # Handle only whitelisted file event types.
        if not event.is_directory and event.event_type not in self.file_event_types:
            return

        # Ignore moves onto itself, they may be erroneously emitted on older versions of
        # macOS. See https://github.com/samschott/maestral/issues/671.
        if is_moved(event) and event.src_path == event.dest_path:
            return

        # Skip special filesystem nodes (sockets, FIFOs, device files) that Dropbox
        # cannot represent and that cannot be safely opened/hashed. Optionally also
        # skip local symlinks when configured via ``sync.ignore_symlinks``.
        if event.event_type in (
            EVENT_TYPE_CREATED,
            EVENT_TYPE_MODIFIED,
            EVENT_TYPE_MOVED,
        ):
            target_path = event.dest_path if is_moved(event) else event.src_path
            try:
                st = os.lstat(target_path)
            except OSError:
                st = None
            if st is not None:
                if not is_supported_item_mode(st.st_mode):
                    return
                if self.ignore_symlinks and S_ISLNK(st.st_mode):
                    return

        # Check if event should be ignored.
        if self._is_ignored(event):
            return

        self.queue_event(event)

    def queue_event(self, event: FileSystemEvent) -> None:
        """
        Queues an individual file system event. Notifies / wakes up all threads that are
        waiting with :meth:`wait_for_event`.

        :param event: File system event to queue.
        """
        with self.has_events:
            self.local_file_event_queue.put(event)
            self.has_events.notify_all()

    def wait_for_event(self, timeout: float = 40) -> bool:
        """
        Blocks until an event is available in the queue or a timeout occurs, whichever
        comes first. You can use with method to wait for file system events in another
        thread.

        .. note:: If there are multiple threads waiting for events, all of them will be
            notified. If one of those threads starts getting events from
            :attr:`local_file_event_queue`, other threads may find that the queue is
            empty despite being woken. You should therefore be prepared to handle an
            empty queue even if this method returns ``True``.

        :param timeout: Maximum time to block in seconds.
        :returns: ``True`` if an event is available, ``False`` if the call returns due
            to a timeout.
        """
        with self.has_events:
            if self._events_lost or self.local_file_event_queue.qsize() > 0:
                return True
            self.has_events.wait(timeout)
            return self._events_lost or self.local_file_event_queue.qsize() > 0


class ActivityNode:
    """A node in a sparse tree to represent syncing activity.

    Each node represents an item in the local Dropbox folder. Apart from the root node,
    items will only be present if they or any of their children have any sync activity.

    :attr children: All children with sync activity. Leaf nodes must represent items
        that are being uploaded, downloaded, or have a sync error.
    :attr sync_events: All SyncEvents of this node and its children.
    """

    __slots__ = ["name", "parent", "children", "sync_events"]

    def __init__(
        self,
        name: str,
        sync_events: Iterable[SyncEvent] = (),
        parent: ActivityNode | None = None,
    ) -> None:
        self.name = name
        self.parent = parent
        self.children: dict[str, ActivityNode] = {}
        self.sync_events = set(sync_events)

    def __repr__(self) -> str:
        return (
            f"<{self.__class__.__name__}(name={self.name}, "
            f"children={self.children}, sync_events={self.sync_events})>"
        )


class ActivityTree(ActivityNode):
    """The root node in a sync activity tree. Represents Dropbox root."""

    def __init__(self) -> None:
        super().__init__(name="/")
        self._lock = RLock()

    @contextmanager
    def batch(self) -> Iterator[Callable[[SyncEvent], None]]:
        """Track the events registered by one sync operation until its workers exit."""
        registered: list[SyncEvent] = []

        def track(event: SyncEvent) -> None:
            self.add(event)
            registered.append(event)

        try:
            yield track
        finally:
            # Workers discard completed events. An interrupted batch also leaves
            # in-flight and never-started events behind. Keep real sync errors
            # visible and remove by identity so concurrent retries are untouched.
            with self._lock:
                for event in registered:
                    if event in self.sync_events and event.status is not SyncStatus.Failed:
                        self.discard(event)

    def snapshot(self, dbx_path: str = "/") -> list[SyncEvent]:
        """Copy activity under the tree lock so readers can iterate outside it."""
        with self._lock:
            node = self.get_node(dbx_path)
            return list(node.sync_events) if node else []

    def has_active(self) -> bool:
        """Whether any non-failed (queued or in-flight) sync event is active."""
        with self._lock:
            return any(e.status is not SyncStatus.Failed for e in self.sync_events)

    def add(self, event: SyncEvent) -> None:
        with self._lock:
            parts = event.dbx_path.lstrip("/").split("/")

            # Remove any failures at this path.
            node = self.get_node(event.dbx_path)
            if node:
                failed = [e for e in node.sync_events if e.status is SyncStatus.Failed]
                for fail in failed:
                    self.remove(fail)

            # Traverse tree and create children as required.
            # Insert SyncEvent for each parent as we move down.
            current_node: ActivityNode = self
            current_node.sync_events.add(event)

            for part in parts:
                try:
                    child_node = current_node.children[part]
                except KeyError:
                    child_node = ActivityNode(part, parent=current_node)
                    current_node.children[part] = child_node
                child_node.sync_events.add(event)
                current_node = child_node

    def remove(self, event: SyncEvent) -> None:
        with self._lock:
            node = self.get_node(event.dbx_path)
            if not node:
                raise KeyError(f"No node at path {event.dbx_path}")
            if event not in node.sync_events:
                raise KeyError(f"SyncEvent not found at path {event.dbx_path}")

            # Walk tree upwards. Remove nodes if no SyncEvents remain.
            node.sync_events.remove(event)
            parent = node.parent

            while parent:
                # Remove event from parent.
                parent.sync_events.remove(event)
                # Remove node from tree if it is empty.
                if len(node.sync_events) == 0:
                    parent.children.pop(node.name)
                # Move up.
                node = parent
                parent = node.parent

    def discard(self, event: SyncEvent) -> None:
        try:
            self.remove(event)
        except KeyError:
            pass

    def has_path(self, dbx_path: str) -> bool:
        return self.get_node(dbx_path) is not None

    def get_node(self, dbx_path: str) -> ActivityNode | None:
        if dbx_path == "/":
            return self

        with self._lock:
            parts = dbx_path.lstrip("/").split("/")
            node: ActivityNode = self
            for part in parts:
                try:
                    node = node.children[part]
                except KeyError:
                    return None

            return node


_CORRUPT_SQLITE_PRIMARY_CODES: frozenset[int] = frozenset(
    {
        sqlite3.SQLITE_CORRUPT,
        sqlite3.SQLITE_NOTADB,
        sqlite3.SQLITE_FORMAT,
    }
)


def _is_corrupt_sqlite_code(code: int | None) -> bool:
    return code is not None and (code & 0xFF) in _CORRUPT_SQLITE_PRIMARY_CODES


def _is_corrupt_db_error(exc: BaseException) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    if _is_corrupt_sqlite_code(code):
        return True
    cause = exc.__cause__
    if cause is not None and _is_corrupt_sqlite_code(
        getattr(cause, "sqlite_errorcode", None)
    ):
        return True
    return False


_F_SETLEASE: int | None = getattr(fcntl, "F_SETLEASE", None) if fcntl else None
_F_GETLEASE: int | None = getattr(fcntl, "F_GETLEASE", None) if fcntl else None
_F_RDLCK: int | None = getattr(fcntl, "F_RDLCK", None) if fcntl else None
_F_UNLCK: int | None = getattr(fcntl, "F_UNLCK", None) if fcntl else None
_SIGIO: int | None = getattr(signal, "SIGIO", None)
_LEASE_SIGNAL_WARNED: bool = False


def _ensure_lease_signal_safe(logger: Any = None) -> bool:
    """
    Ensures Linux ``SIGIO`` lease-break signals cannot terminate the process.

    Installs ``SIG_IGN`` on the main thread when the current disposition is
    ``SIG_DFL``. Returns False (disabling best-effort kernel leases) if
    ``SIGIO`` remains ``SIG_DFL`` and cannot be armed from a worker thread.
    """
    global _LEASE_SIGNAL_WARNED
    if _SIGIO is None:
        return False
    cur = signal.getsignal(_SIGIO)
    if cur is signal.SIG_IGN or callable(cur):
        return True
    if cur is signal.SIG_DFL and threading.current_thread() is threading.main_thread():
        try:
            signal.signal(_SIGIO, signal.SIG_IGN)
            return True
        except (ValueError, OSError):
            return False
    if not _LEASE_SIGNAL_WARNED:
        _LEASE_SIGNAL_WARNED = True
        if logger is not None:
            logger.warning(
                "SIGIO is SIG_DFL on a worker thread; best-effort kernel read leases disabled"
            )
    return False


class SyncEngine:
    """Class that handles syncing with Dropbox

    Provides methods to wait for local or remote changes and sync them, including
    conflict resolution and updates to our index.

    :param client: Dropbox API client instance.
    :param desktop_notifier: Desktop notifier instance to use for user notifications.
    """

    _max_history = 1000

    def __init__(
        self,
        client: DropboxClient,
        desktop_notifier: notify.MaestralDesktopNotifier | None = None,
    ) -> None:
        self.client = client
        self.config_name = self.client.config_name
        self.fs_events = FSEventHandler()
        self._logger = scoped_logger(__name__, self.config_name)

        self._conf = MaestralConfig(self.config_name)
        self._state = MaestralState(self.config_name)
        self._pending_uploads: PersistentMutableSet[str] = PersistentMutableSet(
            self._state, "sync", "pending_uploads"
        )
        self._pending_excluded_deletions: PersistentMutableSet[str] = (
            PersistentMutableSet(self._state, "sync", "pending_excluded_deletions")
        )
        self._pending_excluded_paths_cache: set[str] = set()

        # Synchronization (initialize locks before reload_cached_config so
        # startup journal reconciliation can acquire sync_lock cleanly).
        self.sync_lock = RLock()  # Upload and download cycles.
        self._excluded_lock = RLock()  # Excluded-items & pending-exclusion state.
        self._db_lock = RLock()  # DB access.
        self._cache_lock = RLock()  # Cache directory lifecycle.
        self._tree_traversal = RLock()  # Sync activity across multiple levels.

        _ensure_lease_signal_safe(self._logger)
        self.reload_cached_config(_reconcile_journals=False)

        self.desktop_notifier = desktop_notifier

        max_parallel_downloads = max(
            1, int(self._conf.get("app", "max_parallel_downloads"))
        )
        self._parallel_down_semaphore = threading.Semaphore(max_parallel_downloads)
        self._max_parallel_uploads = max(
            1, int(self._conf.get("app", "max_parallel_uploads"))
        )
        self._parallel_up_semaphore = threading.Semaphore(self._max_parallel_uploads)

        # Data structures for internal communication.
        self._cancel_requested = Event()
        self._thread_cancel = threading.local()

        # Data structures for user information.
        self.activity = ActivityTree()
        self._quota_lock = threading.Lock()
        self._upload_quota_paused = False
        self._upload_quota_message = (
            "You do not have enough space on Dropbox to move or copy the files."
        )
        self._last_cursor_save_mono = 0.0
        self._last_full_local_scan_mono = 0.0

        # Initialize SQLite database.
        self._db_path = get_data_path("maestral", f"{self.config_name}.db")

        if not exists(self._db_path):
            # Reset the sync state if DB is missing.
            self.remote_cursor = ""
            self.local_cursor = 0.0

        self._open_db()

        try:
            self._create_or_load_db()
        except DatabaseError as exc:
            if not _is_corrupt_db_error(exc):
                # Do not destroy the sync index on transient locking, I/O, disk-full,
                # or permission errors.
                try:
                    self._connection.close()
                except sqlite3.Error:
                    pass
                raise

            # Confirmed SQLite corruption / non-database file: quarantine corrupt files
            # where possible, reset sync state, and recreate a clean database.
            self._logger.warning(
                "Corrupt SQLite database detected (code=%s); quarantining and resetting sync state",
                exc.sqlite_errorcode,
            )

            try:
                self._connection.close()
            except sqlite3.Error:
                pass

            # Quarantine corrupt DB files BEFORE resetting persistent sync cursors so
            # a quarantine failure preserves both the original DB and saved cursors.
            self._quarantine_corrupt_db()
            self._reset_sync_state_preserving_exclusions()
            self.reload_cached_config(_reconcile_journals=False)

            self._open_db()
            self._create_or_load_db()

        # Reconcile any interrupted relocation journal now that the SQLite index
        # is open and ready for indexed-entry verification.
        try:
            self._reconcile_relocation_journal()
        except OSError as err:
            self._logger.warning(
                "Could not reconcile interrupted Dropbox relocation journal: %s", err
            )
        self._refresh_pending_excluded_cache()

        # Caches.
        self._case_conversion_cache = LRUCache(capacity=5000)
        self.clean_cache_dir(raise_error=False)

    def _quarantine_corrupt_db(self) -> None:
        stamp = int(time.time())
        moved: list[tuple[str, str]] = []
        current_path = self._db_path
        current_target = f"{self._db_path}.corrupt.{stamp}"
        try:
            for path in (self._db_path, f"{self._db_path}-wal", f"{self._db_path}-shm"):
                current_path = path
                current_target = f"{path}.corrupt.{stamp}"
                if not exists(path):
                    continue
                os.replace(path, current_target)
                moved.append((path, current_target))
        except OSError as err:
            stranded: list[str] = []
            for orig_path, q_path in reversed(moved):
                try:
                    os.replace(q_path, orig_path)
                except OSError:
                    stranded.append(q_path)
            stranded_note = (
                f" Stranded quarantined files: {', '.join(stranded)}."
                if stranded
                else " Moved files were restored to their original paths."
            )
            raise DatabaseError(
                "Could not quarantine corrupt database",
                f'Failed to quarantine corrupt database file "{current_path}" to '
                f'"{current_target}" ({err.strerror or err}). '
                f"The original database was preserved;{stranded_note} "
                "Free space or fix permissions and move it aside manually.",
            ) from err

    def _open_db(self) -> None:
        self._connection = sqlite3.connect(self._db_path, check_same_thread=False)
        try:
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.execute("PRAGMA synchronous=NORMAL")
            self._connection.execute("PRAGMA busy_timeout=30000")
        except sqlite3.DatabaseError as exc:
            if not _is_corrupt_db_error(exc):
                try:
                    self._connection.close()
                except sqlite3.Error:
                    pass
                raise DatabaseError(
                    "Database initialization error",
                    str(exc) or "Could not configure SQLite database.",
                    sqlite_errorcode=getattr(exc, "sqlite_errorcode", None),
                ) from exc
            # Defer confirmed corruption handling to _create_or_load_db() recovery path.
        self._db = Database(self._connection)

    def close(self) -> None:
        """Closes the underlying SQLite connection safely."""
        with self._db_lock:
            try:
                self._connection.close()
            except sqlite3.Error:
                pass

    def _create_or_load_db(self) -> None:
        with self._database_access():
            self._index_table = Manager(self._db, IndexEntry)
            self._history_table = Manager(self._db, SyncEvent)
            # Migrate disposable hash_cache rows if upgrading from an older schema
            # lacking (device, size, mtime_ns, ctime_ns) identity columns.
            cols = {
                row["name"]
                for row in self._db.execute("PRAGMA table_info(hash_cache)").fetchall()
            }
            if cols and not {"device", "size", "mtime_ns", "ctime_ns"}.issubset(cols):
                self._db.execute("DROP TABLE hash_cache")
            self._hash_table = Manager(self._db, HashCacheEntry)
            # Migrate legacy sync_errors table (single dbx_path_lower PK) to byte-safe
            # per-direction BLOB error_key PK atomically inside one SQLite transaction.
            err_cols = {
                row["name"]
                for row in self._db.execute("PRAGMA table_info(sync_errors)").fetchall()
            }
            if err_cols and "error_key" not in err_cols:
                with self._db.transaction():
                    old_rows = self._db.execute(
                        "SELECT dbx_path, dbx_path_lower, dbx_path_from, "
                        "dbx_path_from_lower, local_path, local_path_from, "
                        "direction, title, message, type FROM sync_errors"
                    ).fetchall()
                    self._db.execute("ALTER TABLE sync_errors RENAME TO sync_errors_legacy")
                    self._sync_errors_table = Manager(self._db, SyncErrorEntry)
                    for row in old_rows:
                        dir_bytes = str(row["direction"]).lower().encode("ascii")
                        lower_raw = row["dbx_path_lower"]
                        lower_bytes = (
                            bytes(lower_raw)
                            if isinstance(lower_raw, (bytes, bytearray, memoryview))
                            else os.fsencode(str(lower_raw))
                        )
                        error_key_bytes = dir_bytes + b":" + lower_bytes
                        self._db.execute(
                            "INSERT INTO sync_errors "
                            "(error_key, dbx_path, dbx_path_lower, dbx_path_from, "
                            "dbx_path_from_lower, local_path, local_path_from, "
                            "direction, title, message, type) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            error_key_bytes,
                            row["dbx_path"],
                            row["dbx_path_lower"],
                            row["dbx_path_from"],
                            row["dbx_path_from_lower"],
                            row["local_path"],
                            row["local_path_from"],
                            row["direction"],
                            row["title"],
                            row["message"],
                            row["type"],
                        )
                    self._db.execute("DROP TABLE sync_errors_legacy")
            else:
                self._sync_errors_table = Manager(self._db, SyncErrorEntry)

    def reload_cached_config(self, *, _reconcile_journals: bool = True) -> None:
        """
        Reloads all config and state values that are otherwise cached by this class for
        faster access. Call this method if config or state values where modified
        directly instead of using :class:`SyncEngine` APIs.
        """
        self._dropbox_path: str = self._conf.get("sync", "path")
        self._mignore_path: str = (
            osp.join(self._dropbox_path, MIGNORE_FILE) if self._dropbox_path else ""
        )
        self._file_cache_path: str = (
            osp.join(self._dropbox_path, FILE_CACHE) if self._dropbox_path else ""
        )

        self._excluded_items: set[str] = set(self._conf.get("sync", "excluded_items"))
        self._max_cpu_percent: float = (
            self._conf.get("sync", "max_cpu_percent") * CPU_CORE_COUNT
        )
        self._local_cursor: float = self._state.get("sync", "lastsync")
        self._ignore_symlinks: bool = bool(self._conf.get("sync", "ignore_symlinks"))
        self.fs_events.ignore_symlinks = self._ignore_symlinks

        self._is_fs_case_sensitive = self._check_fs_case_sensitive()
        if _reconcile_journals:
            try:
                self._reconcile_relocation_journal()
            except OSError as err:
                self._logger.warning(
                    "Could not reconcile interrupted Dropbox relocation journal: %s",
                    err,
                )
            self._refresh_pending_excluded_cache()

        self.load_mignore_file()

    def _check_fs_case_sensitive(self) -> bool:
        try:
            return is_fs_case_sensitive(self._dropbox_path)
        except (FileNotFoundError, NotADirectoryError):
            # Fall back to the assumption of a case-sensitive file system.
            return True

    # ==== Config access ===============================================================

    @property
    def dropbox_path(self) -> str:
        """
        Path to local Dropbox folder, as loaded from the config file. Before changing
        :attr:`dropbox_path`, make sure that syncing is paused. Move the dropbox folder
        to the new location before resuming the sync. Changes are saved to the config
        file.
        """
        return self._dropbox_path

    @dropbox_path.setter
    def dropbox_path(self, path: str) -> None:
        """Setter: dropbox_path"""

        path = osp.realpath(path)

        with self.sync_lock:
            self._conf.set("sync", "path", path)
            self._dropbox_path = path
            self._mignore_path = osp.join(self._dropbox_path, MIGNORE_FILE)
            self._file_cache_path = osp.join(self._dropbox_path, FILE_CACHE)

            self._is_fs_case_sensitive = self._check_fs_case_sensitive()

    @property
    def is_fs_case_sensitive(self) -> bool:
        """Whether the local Dropbox directory lies on a case-sensitive file system."""
        return self._is_fs_case_sensitive

    @property
    def ignore_symlinks(self) -> bool:
        """Whether local symlinks are silently skipped instead of raising sync errors."""
        return self._ignore_symlinks

    @ignore_symlinks.setter
    def ignore_symlinks(self, value: bool) -> None:
        value = bool(value)
        with self.sync_lock:
            self._ignore_symlinks = value
            self.fs_events.ignore_symlinks = value
            self._conf.set("sync", "ignore_symlinks", value)
            if value:
                with self._database_access():
                    query = AndQuery(
                        MatchQuery(SyncErrorEntry.direction, SyncDirection.Up),
                        MatchQuery(SyncErrorEntry.type, "SymlinkError"),
                    )
                    self._sync_errors_table.delete(query)

    @property
    def database_path(self) -> str:
        """Path SQLite database."""
        return self._db_path

    @property
    def file_cache_path(self) -> str:
        """Path to cache folder for temporary files (read only). The cache folder
        '.maestral.cache' is located inside the local Dropbox folder to prevent file
        transfer between different partitions or drives during sync."""
        return self._file_cache_path

    @property
    def excluded_items(self) -> set[str]:
        """Set of all files and folders excluded from sync. Changes are saved to the
        config file. If a parent folder is excluded, its children will automatically be
        removed from the list. If only children are given but not the parent folder, any
        new items added to the parent will be synced. Change this property *before*
        downloading newly included items or deleting excluded items."""
        return self._excluded_items.copy()

    @excluded_items.setter
    def excluded_items(self, dbx_paths: Collection[str]) -> None:
        """Setter: excluded_items"""
        with self._excluded_lock:
            cleaned = self.clean_excluded_items_list(dbx_paths)
            self._conf.set("sync", "excluded_items", list(cleaned))
            self._excluded_items = cleaned
            self._refresh_pending_excluded_cache()

    @staticmethod
    def _atomic_write_json(path: str, payload: Any) -> None:
        """Atomically writes JSON to ``path`` with fsync and parent-dir fsync."""
        parent = osp.dirname(path)
        os.makedirs(parent, exist_ok=True)
        tmp_path: str | None = None
        try:
            with NamedTemporaryFile(
                "w",
                dir=parent,
                prefix=f".{osp.basename(path)}.",
                suffix=".tmp",
                delete=False,
                encoding="utf-8",
            ) as fh:
                tmp_path = fh.name
                json.dump(payload, fh, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, path)
            tmp_path = None
            try:
                dir_fd = os.open(parent, os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            except OSError:
                pass
        finally:
            if tmp_path is not None:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass

    def _reset_sync_state_preserving_exclusions(self) -> None:
        """Resets sync cursors and transient state while keeping pending exclusion records."""
        preserved_exclusions = list(self._pending_excluded_deletions)
        self._state.reset_to_defaults("sync")
        if preserved_exclusions:
            self._state.set("sync", "pending_excluded_deletions", preserved_exclusions)

    @staticmethod
    def _parse_pending_exclusion(raw: str) -> dict[str, Any]:
        if raw.startswith("{"):
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict) and isinstance(parsed.get("dbx_path"), str):
                    return parsed
            except (ValueError, TypeError):
                pass
        return {"dbx_path": raw}

    @staticmethod
    def _format_pending_exclusion(rec: dict[str, Any]) -> str:
        return json.dumps(rec, sort_keys=True)

    def _iter_pending_exclusions(self) -> list[tuple[str, dict[str, Any]]]:
        return [
            (raw, self._parse_pending_exclusion(raw))
            for raw in list(self._pending_excluded_deletions)
        ]

    def _refresh_pending_excluded_cache(self) -> None:
        with self._excluded_lock:
            active_paths: set[str] = set()
            for _, rec in self._iter_pending_exclusions():
                dbx_path = rec.get("dbx_path")
                if (
                    isinstance(dbx_path, str)
                    and dbx_path
                    and self.is_excluded_by_user(dbx_path)
                ):
                    active_paths.add(dbx_path)
            self._pending_excluded_paths_cache = active_paths

    def pending_excluded_deletion_paths(self) -> set[str]:
        return set(self._pending_excluded_paths_cache)

    def is_pending_excluded_deletion(self, dbx_path_lower: str) -> bool:
        cache = self._pending_excluded_paths_cache
        if not cache:
            return False
        if dbx_path_lower in cache:
            return True
        return any(is_child(dbx_path_lower, p) for p in cache)

    def has_pending_excluded_cleanup_for(self, dbx_path_lower: str) -> bool:
        if not self.is_excluded_by_user(dbx_path_lower):
            return False
        for _, rec in self._iter_pending_exclusions():
            if not rec.get("preserve_local") and rec.get("dbx_path") == dbx_path_lower:
                return True
        return False

    def has_preserved_local_exclusion_covering(self, dbx_path_lower: str) -> bool:
        for _, rec in self._iter_pending_exclusions():
            if not rec.get("preserve_local"):
                continue
            rec_dbx = rec.get("dbx_path")
            if isinstance(rec_dbx, str) and (
                is_equal_or_child(dbx_path_lower, rec_dbx)
                or is_child(rec_dbx, dbx_path_lower)
            ):
                return True
        return False

    def has_pending_excluded_cleanup_covering(self, dbx_path_lower: str) -> bool:
        for _, rec in self._iter_pending_exclusions():
            rec_dbx = rec.get("dbx_path")
            if isinstance(rec_dbx, str) and (
                is_equal_or_child(dbx_path_lower, rec_dbx)
                or is_child(rec_dbx, dbx_path_lower)
            ):
                return True
        return False

    def has_pending_excluded_descendant(self, dbx_path_lower: str) -> bool:
        cache = self._pending_excluded_paths_cache
        if not cache:
            return False
        return any(
            is_equal_or_child(p, dbx_path_lower) or is_child(dbx_path_lower, p)
            for p in cache
        )

    # ==== Dropbox relocation journal ==================================================

    def _relocation_journal_path(self) -> str:
        return get_data_path("maestral", f"{self.config_name}.relocation_journal.json")

    @staticmethod
    def _dir_matches_identity(
        path: str,
        expected_identity: Any,
        expected_mtime_ns: int | None = None,
    ) -> bool:
        try:
            st = os.lstat(path)
        except OSError:
            return False
        if not S_ISDIR(st.st_mode):
            return False
        if expected_identity is not None:
            actual_id = get_inode_identity(path, st)
            if not inode_identity_matches(expected_identity, actual_id):
                return False
        if expected_mtime_ns is not None and st.st_mtime_ns != expected_mtime_ns:
            return False
        return True

    def write_relocation_journal(
        self,
        old_path: str,
        new_path: str,
        *,
        phase: str,
        old_identity: Any,
        expected_new_identity: Any = None,
        tmp_dest: str | None = None,
        old_stage: str | None = None,
    ) -> None:
        payload: dict[str, Any] = {
            "old_path": old_path,
            "new_path": new_path,
            "phase": phase,
            "old_identity": list(old_identity) if old_identity is not None else None,
            "expected_new_identity": (
                list(expected_new_identity) if expected_new_identity is not None else None
            ),
            "tmp_dest": tmp_dest,
            "old_stage": old_stage,
        }
        self._atomic_write_json(self._relocation_journal_path(), payload)

    def clear_relocation_journal(self) -> None:
        try:
            os.unlink(self._relocation_journal_path())
        except OSError:
            pass

    def has_unresolved_relocation_journal(self) -> bool:
        """Returns True if an interrupted Dropbox root relocation journal is still on disk."""
        return exists(self._relocation_journal_path())

    def ensure_relocation_reconciled(self) -> None:
        """
        Attempts to reconcile any persisted relocation journal and raises
        :exc:`NoDropboxDirError` if authoritative root ownership cannot be
        established.
        """
        if not self.has_unresolved_relocation_journal():
            return
        jpath = self._relocation_journal_path()
        with self.sync_lock:
            try:
                self._reconcile_relocation_journal()
            except OSError as err:
                raise NoDropboxDirError(
                    "Interrupted Dropbox folder relocation",
                    "Could not finish recovering from an interrupted Dropbox folder "
                    f'move ({err}). Recovery journal: "{jpath}". '
                    "Sync is paused until recovery succeeds.",
                ) from err
            if self.has_unresolved_relocation_journal():
                raise NoDropboxDirError(
                    "Interrupted Dropbox folder relocation",
                    "An interrupted Dropbox folder move left ambiguous source and "
                    "destination directories. Sync is blocked to prevent unintended "
                    "remote deletions; verify which Dropbox directory is complete, "
                    f'remove the incomplete copy, and clear "{jpath}" before resuming.',
                )

    def _quarantine_malformed_relocation_journal(self, path: str, reason: str) -> None:
        quarantine = f"{path}.corrupt.{int(time.time())}"
        try:
            os.replace(path, quarantine)
            note = f'Quarantined to "{quarantine}".'
        except OSError:
            note = f'Journal left at "{path}".'
        raise OSError(errno.EIO, f"Malformed relocation journal ({reason}). {note}", path)

    def _reconcile_relocation_journal(self) -> None:
        """
        Recovers from an interrupted Dropbox root relocation. Leaves the journal
        intact (blocking sync) whenever both roots exist or authoritative ownership
        cannot be proven.
        """
        path = self._relocation_journal_path()
        try:
            with open(path, encoding="utf-8") as fh:
                journal = json.load(fh)
        except FileNotFoundError:
            return
        except (ValueError, TypeError) as err:
            self._quarantine_malformed_relocation_journal(path, str(err))
            return

        if not isinstance(journal, dict):
            self._quarantine_malformed_relocation_journal(path, "expected JSON object")
            return

        old_path = str(journal.get("old_path", ""))
        new_path = str(journal.get("new_path", ""))
        phase = str(journal.get("phase", ""))
        old_identity = journal.get("old_identity")
        expected_new_identity = journal.get("expected_new_identity")
        tmp_dest = (
            str(journal["tmp_dest"]) if isinstance(journal.get("tmp_dest"), str) else None
        )
        old_stage = (
            str(journal["old_stage"])
            if isinstance(journal.get("old_stage"), str)
            else None
        )
        if not old_path or not new_path:
            self.clear_relocation_journal()
            return

        old_exists = exists(old_path)
        new_exists = exists(new_path)
        new_is_dir = isdir(new_path)

        def _adopt_new_root() -> None:
            conf_path = str(self._conf.get("sync", "path") or "")
            if (
                osp.normpath(self._dropbox_path or "") != osp.normpath(new_path)
                or osp.normpath(conf_path) != osp.normpath(new_path)
            ):
                self._conf.set("sync", "path", new_path)
                self._dropbox_path = new_path
                self._mignore_path = osp.join(new_path, MIGNORE_FILE)
                self._file_cache_path = osp.join(new_path, FILE_CACHE)
                self._is_fs_case_sensitive = self._check_fs_case_sensitive()
            if old_stage and isdir(old_stage):
                if (
                    not self._remove_verified_relocation_source(old_stage, new_path)
                    and not self._relocation_dest_covers_indexed_stage(
                        old_stage, new_path
                    )
                ):
                    return
            if tmp_dest and exists(tmp_dest):
                shutil.rmtree(tmp_dest, ignore_errors=True)
            if expected_new_identity is not None and not self._dir_matches_identity(
                new_path, expected_new_identity
            ):
                return
            self.clear_relocation_journal()

        if phase == "renaming":
            if (
                not old_exists
                and new_is_dir
                and self._dir_matches_identity(new_path, expected_new_identity)
            ):
                _adopt_new_root()
            elif (
                not new_exists
                and isdir(old_path)
                and self._dir_matches_identity(old_path, old_identity)
            ):
                self.clear_relocation_journal()
            return

        if phase == "copying":
            if (
                not new_exists
                and isdir(old_path)
                and self._dir_matches_identity(old_path, old_identity)
            ):
                if tmp_dest and exists(tmp_dest):
                    shutil.rmtree(tmp_dest, ignore_errors=True)
                self.clear_relocation_journal()
            elif (
                not old_exists
                and not new_exists
                and old_stage
                and isdir(old_stage)
                and self._dir_matches_identity(old_stage, old_identity)
            ):
                try:
                    rename_noreplace(old_stage, old_path)
                except OSError:
                    return
                if tmp_dest and exists(tmp_dest):
                    shutil.rmtree(tmp_dest, ignore_errors=True)
                self.clear_relocation_journal()
            return

        if phase == "committed":
            stage_ok = True
            if old_stage and isdir(old_stage) and self._dir_matches_identity(
                old_stage, old_identity
            ):
                stage_ok = self._relocation_dest_covers_indexed_stage(
                    old_stage, new_path
                )
            if (
                not old_exists
                and new_is_dir
                and stage_ok
                and self._dir_matches_identity(new_path, expected_new_identity)
            ):
                _adopt_new_root()
            return

    def _relocation_dest_covers_indexed_stage(
        self, old_stage: str, new_root: str
    ) -> bool:
        """
        Returns True ONLY if every indexed file, symlink, and directory still
        present in ``old_stage`` also exists with matching type in ``new_root``.
        """
        if not old_stage or not isdir(old_stage):
            return True
        stack = [(old_stage, "")]
        while stack:
            cur_abs, cur_rel = stack.pop()
            try:
                with os.scandir(cur_abs) as it:
                    entries = list(it)
            except OSError:
                return False
            for entry in entries:
                if entry.name == FILE_CACHE and not cur_rel:
                    continue
                child_rel = osp.join(cur_rel, entry.name) if cur_rel else entry.name
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    return False
                if not is_supported_item_mode(st.st_mode):
                    continue
                dbx_lower = normalize("/" + child_rel.replace(osp.sep, "/"))
                dst_abs = osp.join(new_root, child_rel)
                if S_ISDIR(st.st_mode):
                    if self.get_index_entry(dbx_lower) is not None:
                        try:
                            if not S_ISDIR(os.lstat(dst_abs).st_mode):
                                return False
                        except OSError:
                            return False
                    stack.append((entry.path, child_rel))
                else:
                    if self.get_index_entry(dbx_lower) is None:
                        continue
                    try:
                        dst_st = os.lstat(dst_abs)
                    except OSError:
                        return False
                    if S_ISLNK(st.st_mode) and not S_ISLNK(dst_st.st_mode):
                        return False
                    if S_ISREG(st.st_mode) and not S_ISREG(dst_st.st_mode):
                        return False
        return True

    def _verify_cross_fs_copy(self, src_root: str, dst_root: str) -> None:
        """
        Verifies every supported regular file and symlink under ``src_root`` has
        an identical counterpart under ``dst_root`` and no active writer holds a
        source file open (best-effort ``F_SETLEASE`` probe; works on both Linux
        and macOS without requiring leases).
        """
        stack = [(src_root, "")]
        while stack:
            cur_src, cur_rel = stack.pop()
            with os.scandir(cur_src) as it:
                entries = list(it)
            for entry in entries:
                if entry.name == FILE_CACHE and not cur_rel:
                    excl_dir = osp.join(entry.path, "excluded_cleanup")
                    if isdir(excl_dir):
                        for excl_path, excl_st in walk(excl_dir):
                            if S_ISREG(excl_st.st_mode) and self._has_active_writer(
                                excl_path
                            ):
                                raise MaestralApiError(
                                    "Cannot move Dropbox folder while files are open for writing",
                                    f'Pending excluded file "{osp.relpath(excl_path, src_root)}" '
                                    "is currently open for writing.",
                                )
                    continue
                child_rel = osp.join(cur_rel, entry.name) if cur_rel else entry.name
                src_abs = entry.path
                dst_abs = osp.join(dst_root, child_rel)
                st = entry.stat(follow_symlinks=False)
                if not is_supported_item_mode(st.st_mode):
                    continue
                if S_ISDIR(st.st_mode):
                    if not isdir(dst_abs):
                        raise MaestralApiError(
                            "Cross-filesystem copy incomplete",
                            f'Copied directory "{child_rel}" is missing in destination.',
                        )
                    stack.append((src_abs, child_rel))
                elif S_ISLNK(st.st_mode):
                    try:
                        dst_st = os.lstat(dst_abs)
                        if not S_ISLNK(dst_st.st_mode) or os.readlink(
                            src_abs
                        ) != os.readlink(dst_abs):
                            raise MaestralApiError(
                                "Cross-filesystem copy changed",
                                f'Symlink "{child_rel}" changed during move.',
                            )
                    except OSError as err:
                        raise MaestralApiError(
                            "Cross-filesystem copy incomplete",
                            f'Could not verify symlink "{child_rel}": {err}',
                        ) from err
                elif S_ISREG(st.st_mode):
                    if self._has_active_writer(src_abs):
                        raise MaestralApiError(
                            "Cannot move Dropbox folder while files are open for writing",
                            f'File "{child_rel}" is currently open for writing.',
                        )
                    try:
                        dst_st = os.lstat(dst_abs)
                    except OSError as err:
                        raise MaestralApiError(
                            "Cross-filesystem copy incomplete",
                            f'Copied file "{child_rel}" is missing in destination.',
                        ) from err
                    if not S_ISREG(dst_st.st_mode) or dst_st.st_size != st.st_size:
                        raise MaestralApiError(
                            "Cross-filesystem copy changed",
                            f'File "{child_rel}" changed size during move.',
                        )
                    src_h, _ = content_hash_with_stat(src_abs)
                    dst_h, _ = content_hash_with_stat(dst_abs)
                    if src_h is None or dst_h is None or src_h != dst_h:
                        raise MaestralApiError(
                            "Cross-filesystem copy changed",
                            f'File "{child_rel}" content changed during move.',
                        )

    def _remove_verified_relocation_source(self, old_stage: str, new_root: str) -> bool:
        """
        Post-order removes files from ``old_stage`` ONLY when a matching file exists
        in ``new_root`` and no active writer holds the source file open.
        Returns ``True`` if ``old_stage`` was completely removed, ``False`` if any
        file or directory had to be preserved.
        """
        if not exists(old_stage):
            return True

        def _prune(cur_abs: str, cur_rel: str) -> bool:
            preserved = False
            try:
                with os.scandir(cur_abs) as it:
                    entries = list(it)
            except FileNotFoundError:
                return True
            except OSError:
                return False
            for entry in entries:
                child_rel = osp.join(cur_rel, entry.name) if cur_rel else entry.name
                try:
                    st = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue
                except OSError:
                    preserved = True
                    continue
                if entry.name == FILE_CACHE and not cur_rel:
                    shutil.rmtree(entry.path, ignore_errors=True)
                    continue
                if S_ISDIR(st.st_mode):
                    if not _prune(entry.path, child_rel):
                        preserved = True
                elif not is_supported_item_mode(st.st_mode):
                    preserved = True
                elif S_ISLNK(st.st_mode):
                    dst_abs = osp.join(new_root, child_rel)
                    try:
                        if S_ISLNK(os.lstat(dst_abs).st_mode) and os.readlink(
                            entry.path
                        ) == os.readlink(dst_abs):
                            os.unlink(entry.path)
                        else:
                            preserved = True
                    except OSError:
                        preserved = True
                elif S_ISREG(st.st_mode):
                    dst_abs = osp.join(new_root, child_rel)
                    try:
                        dst_st = os.lstat(dst_abs)
                    except OSError:
                        preserved = True
                        continue
                    if not S_ISREG(dst_st.st_mode) or dst_st.st_size != st.st_size:
                        preserved = True
                        continue
                    try:
                        dst_h, dst_hashed_st = content_hash_with_stat(dst_abs)
                    except OSError:
                        preserved = True
                        continue
                    if dst_h is None or dst_hashed_st is None:
                        preserved = True
                        continue
                    try:
                        src_h, src_st = content_hash_with_stat(entry.path)
                    except FileNotFoundError:
                        continue
                    except OSError:
                        preserved = True
                        continue
                    if src_h is None or src_st is None or src_h != dst_h:
                        preserved = True
                        continue
                    flags = (
                        os.O_RDONLY
                        | getattr(os, "O_NOFOLLOW", 0)
                        | getattr(os, "O_NONBLOCK", 0)
                    )
                    try:
                        fd = os.open(entry.path, flags)
                    except FileNotFoundError:
                        continue
                    except OSError:
                        preserved = True
                        continue
                    try:
                        fd_st = os.fstat(fd)
                        if not S_ISREG(fd_st.st_mode) or (
                            fd_st.st_dev,
                            fd_st.st_ino,
                            fd_st.st_size,
                            fd_st.st_mtime_ns,
                            fd_st.st_ctime_ns,
                        ) != (
                            src_st.st_dev,
                            src_st.st_ino,
                            src_st.st_size,
                            src_st.st_mtime_ns,
                            src_st.st_ctime_ns,
                        ):
                            preserved = True
                            continue
                        with self._best_effort_read_lease(fd) as active_writer:
                            if active_writer:
                                preserved = True
                                continue
                            try:
                                cur_dst_st = os.lstat(dst_abs)
                            except OSError:
                                preserved = True
                                continue
                            if not S_ISREG(cur_dst_st.st_mode) or (
                                cur_dst_st.st_dev,
                                cur_dst_st.st_ino,
                                cur_dst_st.st_size,
                                cur_dst_st.st_mtime_ns,
                                cur_dst_st.st_ctime_ns,
                            ) != (
                                dst_hashed_st.st_dev,
                                dst_hashed_st.st_ino,
                                dst_hashed_st.st_size,
                                dst_hashed_st.st_mtime_ns,
                                dst_hashed_st.st_ctime_ns,
                            ):
                                preserved = True
                                continue
                            cur_st = os.lstat(entry.path)
                            if (
                                cur_st.st_dev,
                                cur_st.st_ino,
                                cur_st.st_size,
                                cur_st.st_mtime_ns,
                                cur_st.st_ctime_ns,
                            ) != (
                                src_st.st_dev,
                                src_st.st_ino,
                                src_st.st_size,
                                src_st.st_mtime_ns,
                                src_st.st_ctime_ns,
                            ):
                                preserved = True
                                continue
                            os.unlink(entry.path)
                    except FileNotFoundError:
                        continue
                    except OSError:
                        preserved = True
                    finally:
                        try:
                            os.close(fd)
                        except OSError:
                            pass
            if preserved:
                return False
            try:
                os.rmdir(cur_abs)
                return True
            except FileNotFoundError:
                return True
            except OSError:
                return False

        return _prune(old_stage, "")

    # ==== Excluded-folder local cleanup ===============================================

    def resolve_excluded_local_target(self, dbx_path_lower: str) -> str | None:
        """
        Resolves and validates the local path corresponding to an excluded Dropbox
        path, guaranteeing the result lies strictly inside ``self.dropbox_path``
        and rejecting ambiguous case or Unicode normalization duplicates.
        """
        validated = self.validate_excluded_path(dbx_path_lower)
        if not self.dropbox_path:
            return None
        norm_root = osp.normpath(self.dropbox_path)
        matches = get_existing_equivalent_paths(validated, root=norm_root)
        if not matches:
            return None
        if len(matches) > 1:
            raise PathError(
                "Ambiguous excluded path",
                f'Multiple local items match "{validated}": {matches!r}. '
                "Resolve case or Unicode normalization duplicates before excluding.",
                dbx_path=validated,
            )
        norm_local = osp.normpath(matches[0])
        if not is_child(norm_local, norm_root, self.is_fs_case_sensitive):
            raise ValueError(
                f'Refusing to delete path outside Dropbox root: "{norm_local}"'
            )
        return norm_local

    def _delete_excluded_tree_best_effort(self, target_path: str) -> OSError | None:
        """
        Post-order deletes an excluded file/directory tree while skipping special
        files (sockets, FIFOs, devices) and preserving files with an active open
        writer (Linux ``EAGAIN``). On macOS or foreign-owned Linux files where
        ``F_SETLEASE`` is unavailable, unlinks cleanly without retaining forever.
        """
        first_err: OSError | None = None

        def _walk_delete(cur_path: str) -> bool:
            nonlocal first_err
            try:
                st = os.lstat(cur_path)
            except FileNotFoundError:
                return True
            except OSError as err:
                if first_err is None:
                    first_err = err
                return False

            if not is_supported_item_mode(st.st_mode):
                # Skip special files (sockets/FIFOs/devices) per skip-special-files invariant.
                return False

            if S_ISDIR(st.st_mode):
                all_removed = True
                try:
                    with os.scandir(cur_path) as it:
                        entries = list(it)
                except FileNotFoundError:
                    return True
                except OSError as err:
                    if first_err is None:
                        first_err = err
                    return False
                for entry in entries:
                    if not _walk_delete(entry.path):
                        all_removed = False
                if not all_removed:
                    return False
                try:
                    os.rmdir(cur_path)
                    return True
                except FileNotFoundError:
                    return True
                except OSError as err:
                    if first_err is None:
                        first_err = err
                    return False

            if S_ISLNK(st.st_mode):
                try:
                    os.unlink(cur_path)
                    return True
                except FileNotFoundError:
                    return True
                except OSError as err:
                    if first_err is None:
                        first_err = err
                    return False

            if S_ISREG(st.st_mode):
                if self._has_active_writer(cur_path):
                    if first_err is None:
                        first_err = OSError(
                            errno.EBUSY,
                            "Excluded file is currently open for writing",
                            cur_path,
                        )
                    return False
                try:
                    os.unlink(cur_path)
                    return True
                except FileNotFoundError:
                    return True
                except OSError as err:
                    if first_err is None:
                        first_err = err
                    return False
            return False

        _walk_delete(target_path)
        return first_err

    def register_pending_excluded_deletion(
        self, dbx_path_lower: str, norm_local: str
    ) -> str:
        """Registers an in-place pending exclusion cleanup marker before committing config."""
        validated = self.validate_excluded_path(dbx_path_lower)
        rel_path = osp.relpath(norm_local, self.dropbox_path)
        rec = {
            "id": uuid.uuid4().hex,
            "dbx_path": validated,
            "rel_path": rel_path,
        }
        raw_rec = self._format_pending_exclusion(rec)
        self._pending_excluded_deletions.add(raw_rec)
        self._refresh_pending_excluded_cache()
        return raw_rec

    def discard_pending_excluded_deletion(self, raw_rec: str) -> None:
        """Discards a previously registered pending exclusion cleanup marker."""
        self._pending_excluded_deletions.discard(raw_rec)
        self._refresh_pending_excluded_cache()

    def remove_excluded_local_path(
        self,
        dbx_path_lower: str,
        *,
        norm_local: str | None = None,
        existing_marker: str | None = None,
        raise_on_error: bool = True,
    ) -> None:
        """
        Safely deletes the local copy of an excluded Dropbox path and removes its
        index/error entries. Stages into ``.maestral.cache/excluded_cleanup/`` on
        the same filesystem so interrupted removals resume cleanly.
        """
        validated = self.validate_excluded_path(dbx_path_lower)
        if norm_local is None:
            norm_local = self.resolve_excluded_local_target(validated)
        else:
            norm_root = osp.normpath(self.dropbox_path)
            if not is_child(
                osp.normpath(norm_local), norm_root, self.is_fs_case_sensitive
            ):
                raise ValueError(
                    f'Refusing to delete path outside Dropbox root: "{norm_local}"'
                )

        self.remove_node_from_index(validated)
        self.clear_sync_errors_for_path(validated, recursive=True)

        if norm_local is None or not exists(norm_local):
            if existing_marker is not None:
                self.discard_pending_excluded_deletion(existing_marker)
            return

        rel_path = osp.relpath(norm_local, self.dropbox_path)
        rec_id = uuid.uuid4().hex
        staged_path: str | None = None
        raw_rec: str | None = None

        # Attempt atomic stage into .maestral.cache/excluded_cleanup/<id>.
        try:
            self.ensure_cache_dir_present()
            stage_root = osp.join(self.file_cache_path, "excluded_cleanup")
            self._makedirs_inside_dropbox(stage_root)
            cand_staged = osp.join(stage_root, rec_id)
            rec: dict[str, Any] = {
                "id": rec_id,
                "dbx_path": validated,
                "rel_path": rel_path,
                "staged_name": rec_id,
            }
            raw_rec = self._format_pending_exclusion(rec)
            if existing_marker is not None:
                self._pending_excluded_deletions.replace([existing_marker], [raw_rec])
            else:
                self._pending_excluded_deletions.add(raw_rec)
            self._refresh_pending_excluded_cache()
            ev_cls = DirDeletedEvent if isdir(norm_local) else FileDeletedEvent
            with self.fs_events.ignore(ev_cls(norm_local)):
                os.rename(norm_local, cand_staged)
            staged_path = cand_staged
            existing_marker = None
        except FileNotFoundError:
            if not isdir(self.dropbox_path):
                if raw_rec is not None:
                    if existing_marker is not None:
                        self._pending_excluded_deletions.replace(
                            [raw_rec], [existing_marker]
                        )
                    else:
                        self._pending_excluded_deletions.discard(raw_rec)
                    self._refresh_pending_excluded_cache()
                raise NoDropboxDirError(
                    "Local Dropbox directory is missing",
                    f'Cannot access Dropbox directory "{self.dropbox_path}".',
                )
            to_remove = [x for x in (raw_rec, existing_marker) if x is not None]
            if to_remove:
                self._pending_excluded_deletions.replace(to_remove, [])
                self._refresh_pending_excluded_cache()
            return
        except OSError as stage_err:
            if raw_rec is not None:
                if existing_marker is not None:
                    self._pending_excluded_deletions.replace([raw_rec], [existing_marker])
                else:
                    self._pending_excluded_deletions.discard(raw_rec)
                self._refresh_pending_excluded_cache()
                raw_rec = None
            if stage_err.errno != errno.EXDEV:
                # Fall back to direct in-place delete if staging dir failed.
                staged_path = None

        if staged_path is not None:
            del_err = self._delete_excluded_tree_best_effort(staged_path)
            if del_err is None or not exists(staged_path):
                if raw_rec is not None:
                    self._pending_excluded_deletions.discard(raw_rec)
                    self._refresh_pending_excluded_cache()
                try:
                    os.rmdir(osp.join(self.file_cache_path, "excluded_cleanup"))
                except OSError:
                    pass
                return
            if raise_on_error:
                raise os_to_maestral_error(
                    del_err, dbx_path=validated, local_path=norm_local
                )
            return

        # In-place fallback (EXDEV submount or cache unavailable).
        in_place_raw = existing_marker
        if in_place_raw is None:
            in_place_raw = self.register_pending_excluded_deletion(
                validated, norm_local
            )
        ev_cls = DirDeletedEvent if isdir(norm_local) else FileDeletedEvent
        with self.fs_events.ignore(ev_cls(norm_local)):
            del_err = self._delete_excluded_tree_best_effort(norm_local)
        if del_err is None or not exists(norm_local):
            self.discard_pending_excluded_deletion(in_place_raw)
            return
        if raise_on_error:
            raise os_to_maestral_error(
                del_err, dbx_path=validated, local_path=norm_local
            )

    def resume_pending_excluded_deletions(
        self, *, only_path: str | None = None, raise_on_error: bool = False
    ) -> None:
        """Resumes any interrupted staged/in-place excluded local cleanups."""
        with self.sync_lock:
            if not self._pending_excluded_deletions:
                return
            if self.has_unresolved_relocation_journal():
                return
            if not self.dropbox_path or not isdir(self.dropbox_path):
                return
            for raw_rec, rec in self._iter_pending_exclusions():
                if rec.get("preserve_local"):
                    continue
                dbx_path = str(rec.get("dbx_path", ""))
                if not dbx_path or not self.is_excluded_by_user(dbx_path):
                    # Config exclusion was rolled back or removed; never delete
                    # non-excluded local data. Best-effort restore any staged tree.
                    staged_name = rec.get("staged_name")
                    rel_path = str(rec.get("rel_path", ""))
                    if (
                        isinstance(staged_name, str)
                        and staged_name
                        and rel_path
                        and self.dropbox_path
                    ):
                        staged_abs = osp.join(
                            self.file_cache_path, "excluded_cleanup", staged_name
                        )
                        orig_abs = osp.join(self.dropbox_path, rel_path)
                        if exists(staged_abs) and not exists(orig_abs):
                            try:
                                self._makedirs_inside_dropbox(osp.dirname(orig_abs))
                                move(
                                    staged_abs,
                                    orig_abs,
                                    raise_error=False,
                                    overwrite=False,
                                )
                            except OSError:
                                pass
                    self._pending_excluded_deletions.discard(raw_rec)
                    continue
                if only_path is not None and dbx_path != only_path:
                    continue
                staged_name = rec.get("staged_name")
                if isinstance(staged_name, str) and staged_name:
                    target = osp.join(
                        self.file_cache_path, "excluded_cleanup", staged_name
                    )
                else:
                    rel_path = str(rec.get("rel_path", ""))
                    if not rel_path:
                        self._pending_excluded_deletions.discard(raw_rec)
                        continue
                    target = osp.join(self.dropbox_path, rel_path)
                if not exists(target):
                    self._pending_excluded_deletions.discard(raw_rec)
                    continue
                err = self._delete_excluded_tree_best_effort(target)
                if err is None or not exists(target):
                    self._pending_excluded_deletions.discard(raw_rec)
                elif raise_on_error:
                    raise os_to_maestral_error(err, dbx_path=dbx_path, local_path=target)
            self._refresh_pending_excluded_cache()
            try:
                os.rmdir(osp.join(self.file_cache_path, "excluded_cleanup"))
            except OSError:
                pass

    def _find_case_equivalent_dirs(
        self, base_root: str, segs: list[str], dbx_path_for_err: str
    ) -> list[str]:
        """Walks ``segs`` segment-by-segment under ``base_root`` matching case/Unicode equivalents."""
        if not base_root or not isdir(base_root):
            return []
        cur_dirs: list[str] = [base_root]
        for seg in segs:
            seg_norm = normalize(seg)
            next_dirs: list[str] = []
            for cur in cur_dirs:
                try:
                    with os.scandir(cur) as sit:
                        for se in sit:
                            if normalize(se.name) != seg_norm:
                                continue
                            try:
                                if se.is_dir(follow_symlinks=False):
                                    next_dirs.append(se.path)
                            except OSError as err:
                                if err.errno not in (errno.ENOENT, errno.ENOTDIR):
                                    raise os_to_maestral_error(
                                        err,
                                        dbx_path=dbx_path_for_err,
                                        local_path=se.path,
                                    )
                except (FileNotFoundError, NotADirectoryError):
                    continue
                except OSError as err:
                    raise os_to_maestral_error(
                        err, dbx_path=dbx_path_for_err, local_path=cur
                    )
            cur_dirs = next_dirs
            if not cur_dirs:
                break
        return cur_dirs

    def get_local_excluded_direct_children(self, folder_norm: str) -> dict[str, bool]:
        """
        Returns direct child paths (normalized Dropbox path -> is_dir) present
        locally under any physical case-equivalent directory matching ``folder_norm``
        (and any still-staged excluded tree for ``folder_norm``). Propagates
        permission errors instead of silently exposing excluded siblings.
        """
        children: dict[str, bool] = {}

        def _record(child_dbx: str, is_d: bool) -> None:
            key = normalize(child_dbx)
            children[key] = children.get(key, False) or is_d

        def _scan_dir(target: str) -> None:
            try:
                with os.scandir(target) as it:
                    for entry in it:
                        _record(
                            f"{folder_norm}/{entry.name}",
                            entry.is_dir(follow_symlinks=False),
                        )
            except (FileNotFoundError, NotADirectoryError):
                pass
            except OSError as err:
                raise os_to_maestral_error(
                    err, dbx_path=folder_norm, local_path=target
                )

        # Check any staged excluded tree for this folder (with case-equivalent segment walk).
        for _, rec in self._iter_pending_exclusions():
            staged_name = rec.get("staged_name")
            rec_dbx = str(rec.get("dbx_path", ""))
            if not (isinstance(staged_name, str) and staged_name and rec_dbx):
                continue
            if not is_equal_or_child(folder_norm, rec_dbx):
                continue
            staged_root = osp.join(self.file_cache_path, "excluded_cleanup", staged_name)
            rel_segs = [
                s for s in removeprefix(folder_norm, rec_dbx).strip("/").split("/") if s
            ]
            for staged_target in self._find_case_equivalent_dirs(
                staged_root, rel_segs, folder_norm
            ):
                _scan_dir(staged_target)

        # Walk segment-by-segment under dropbox_path to find ALL case-equivalent dirs.
        segs = [s for s in folder_norm.strip("/").split("/") if s]
        for local_folder in self._find_case_equivalent_dirs(
            self.dropbox_path, segs, folder_norm
        ):
            _scan_dir(local_folder)

        return children

    def register_preserved_local_exclusions(
        self, preserve_local_siblings: Collection[str], new_excluded_items: set[str]
    ) -> list[str]:
        """Persists ``preserve_local=True`` markers before committing ``excluded_items``."""
        existing = set(self._pending_excluded_deletions)
        to_add: list[str] = []
        for sib in preserve_local_siblings:
            sib_norm = normalize(sib.rstrip("/"))
            if any(is_equal_or_child(sib_norm, ex) for ex in new_excluded_items):
                marker = self._format_pending_exclusion(
                    {"dbx_path": sib_norm, "preserve_local": True}
                )
                if marker not in existing and marker not in to_add:
                    to_add.append(marker)
        if to_add:
            self._pending_excluded_deletions.replace([], to_add)
            self._refresh_pending_excluded_cache()
        return to_add

    def update_pending_exclusions_for_include(
        self,
        new_excluded_items: set[str],
        included_paths: Collection[str],
        *,
        preserve_local_siblings: Collection[str] = (),
    ) -> None:
        """
        Updates pending exclusion records after an inclusion change:
        - Discards records that are no longer covered by ``new_excluded_items``
          (best-effort restoring any still-staged tree if its path was included).
        - Marks local excluded siblings split out by a partial include as
          ``preserve_local=True`` so selective-sync conflict handling never
          renames and uploads private local files.
        """
        inc_set = {normalize(p.rstrip("/")) for p in included_paths if p}
        for raw_rec, rec in self._iter_pending_exclusions():
            rec_dbx = str(rec.get("dbx_path", ""))
            still_excluded = any(
                is_equal_or_child(rec_dbx, ex) for ex in new_excluded_items
            )
            explicitly_inc = any(is_equal_or_child(rec_dbx, p) for p in inc_set)
            if not still_excluded or explicitly_inc:
                staged_name = rec.get("staged_name")
                rel_path = str(rec.get("rel_path", ""))
                if (
                    isinstance(staged_name, str)
                    and staged_name
                    and rel_path
                    and self.dropbox_path
                ):
                    staged_abs = osp.join(
                        self.file_cache_path, "excluded_cleanup", staged_name
                    )
                    orig_abs = osp.join(self.dropbox_path, rel_path)
                    if exists(staged_abs) and not exists(orig_abs):
                        try:
                            self._makedirs_inside_dropbox(osp.dirname(orig_abs))
                            move(staged_abs, orig_abs, raise_error=False, overwrite=False)
                        except OSError:
                            pass
                self._pending_excluded_deletions.discard(raw_rec)

        if preserve_local_siblings:
            self.register_preserved_local_exclusions(
                preserve_local_siblings, new_excluded_items
            )
        else:
            self._refresh_pending_excluded_cache()

    def remap_pending_exclusions_for_path_root(
        self,
        new_excluded_items: set[str],
        remap_dbx_path: Callable[[str], str | None],
    ) -> None:
        """
        Updates pending exclusion markers after a team/personal path-root migration:
        - Remaps ``preserve_local=True`` protections alongside ``new_excluded_items``.
        - For any active exclusion cleanup that could not finish before migration
          (e.g. ``EACCES``): if still staged in ``.maestral.cache/excluded_cleanup``
          and still excluded, keeps the staged record under its remapped ``dbx_path``;
          if it remained in place on disk and stayed excluded, protects it with
          ``preserve_local=True`` at its remapped path so it is never renamed and
          uploaded as a selective-sync conflict (and never replayed destructively
          against the relocated tree).
        """
        with self._excluded_lock:
            old_records = list(self._pending_excluded_deletions)
            remapped: list[str] = []
            for _, rec in self._iter_pending_exclusions():
                rec_dbx = rec.get("dbx_path")
                if not isinstance(rec_dbx, str) or not rec_dbx:
                    continue
                if not rec.get("preserve_local") and not self.is_excluded_by_user(
                    rec_dbx
                ):
                    # Discard uncommitted/rolled-back orphan markers without promoting them.
                    continue
                new_dbx = remap_dbx_path(rec_dbx)
                if not new_dbx or not any(
                    is_equal_or_child(new_dbx, ex) for ex in new_excluded_items
                ):
                    continue
                staged_name = rec.get("staged_name")
                if (
                    isinstance(staged_name, str)
                    and staged_name
                    and self.dropbox_path
                    and exists(
                        osp.join(
                            self.file_cache_path, "excluded_cleanup", staged_name
                        )
                    )
                ):
                    new_rec = dict(rec)
                    new_rec["dbx_path"] = new_dbx
                    new_rec["rel_path"] = new_dbx.lstrip("/")
                    marker = self._format_pending_exclusion(new_rec)
                else:
                    # Either already preserve_local=True, or an in-place cleanup
                    # blocked by EACCES/open-writer before relocation: protect at
                    # the remapped path so the next upload cycle never uploads it.
                    marker = self._format_pending_exclusion(
                        {"dbx_path": new_dbx, "preserve_local": True}
                    )
                if marker not in remapped:
                    remapped.append(marker)
            self._pending_excluded_deletions.replace(old_records, remapped)
            self._refresh_pending_excluded_cache()

    @staticmethod
    def validate_excluded_path(dbx_path: str) -> str:
        """
        Validates and normalizes a Dropbox path for selective-sync exclusion.

        Rejects empty paths, root representations (``/``, ``//``), missing leading
        slashes, and relative traversal segments (``.``, ``..``).
        """
        if not isinstance(dbx_path, str) or "\x00" in dbx_path:
            raise ValueError(f"Invalid excluded Dropbox path: {dbx_path!r}")

        normalized = normalize(dbx_path)
        if not normalized.startswith("/"):
            raise ValueError(
                f"Excluded Dropbox path must start with '/': {dbx_path!r}"
            )

        raw_segments = normalized.rstrip("/").split("/")[1:]
        if not raw_segments:
            raise ValueError("Cannot exclude the root directory.")

        cleaned_segments: list[str] = []
        for seg in raw_segments:
            if seg in (".", ".."):
                raise ValueError(
                    "Excluded Dropbox path may not contain relative traversal "
                    f"segments: {dbx_path!r}"
                )
            if seg == "":
                continue
            cleaned_segments.append(seg)

        if not cleaned_segments:
            raise ValueError("Cannot exclude the root directory.")

        return "/" + "/".join(cleaned_segments)

    @staticmethod
    def clean_excluded_items_list(dbx_paths: Collection[str]) -> set[str]:
        """
        Validates and normalizes excluded paths, removing duplicates and children of
        already-excluded parent folders.

        :param dbx_paths: Dropbox paths to exclude.
        :returns: Cleaned up items.
        """
        dbx_paths_lower = {
            SyncEngine.validate_excluded_path(f) for f in dbx_paths
        }

        # Remove all children of excluded folders.
        for path in dbx_paths_lower.copy():
            dbx_paths_lower = {p for p in dbx_paths_lower if not is_child(p, path)}

        return dbx_paths_lower

    @property
    def max_cpu_percent(self) -> float:
        """Maximum CPU usage for parallel downloads or uploads in percent of the total
        available CPU time per core. Individual workers in a thread pool will pause
        until the usage drops below this value. Tasks in the main thread such as
        indexing file changes may still use more CPU time. Setting this to 200% means
        that two full logical CPU core can be used."""
        return self._max_cpu_percent

    @max_cpu_percent.setter
    def max_cpu_percent(self, percent: float) -> None:
        """Setter: max_cpu_percent."""
        self._max_cpu_percent = percent
        self._conf.set("sync", "max_cpu_percent", percent // CPU_CORE_COUNT)

    # ==== Sync state ==================================================================

    @property
    def remote_cursor(self) -> str:
        """Cursor from last sync with remote Dropbox. The value is updated and saved to
        the config file on every successful download of remote changes."""
        return self._state.get("sync", "cursor")

    @remote_cursor.setter
    def remote_cursor(self, cursor: str) -> None:
        """Setter: last_cursor"""
        with self.sync_lock:
            self._state.set("sync", "cursor", cursor)

        self._logger.debug("Remote cursor saved: %s", cursor)

    @property
    def local_cursor(self) -> float:
        """Time stamp from last sync with remote Dropbox. The value is updated and saved
        to the config file on every successful upload of local changes."""
        return self._local_cursor

    @local_cursor.setter
    def local_cursor(self, last_sync: float) -> None:
        """Setter: local_cursor"""
        with self.sync_lock:
            self._local_cursor = last_sync
            self._state.set("sync", "lastsync", last_sync)
            self._last_cursor_save_mono = time.monotonic()

        self._logger.debug("Local cursor saved: %s", last_sync)

    @property
    def last_change(self) -> float:
        """The time stamp of the last file change or 0.0 if there are no file changes in
        our history."""
        with self._database_access():
            row = self._db.execute("SELECT MAX(last_sync) FROM 'index'").fetchone()
            if not row:
                return 0.0
            try:
                return row[0] or 0.0
            except IndexError:
                return 0.0

    @property
    def last_reindex(self) -> float:
        """Time stamp of last full indexing. This is used to determine when the next
        full indexing should take place."""
        return self._state.get("sync", "last_reindex")

    def get_history(
        self, dbx_path: str | None = None, limit: int | None = None
    ) -> list[SyncEvent]:
        """Return matching sync events in chronological order, oldest first."""
        with self._database_access():
            query: Query
            if dbx_path is None or dbx_path.rstrip("/") == "":
                query = AllQuery()
            else:
                normalized = normalize(
                    dbx_path if dbx_path.startswith("/") else f"/{dbx_path}"
                )
                query = PathTreeQuery(SyncEvent.dbx_path_lower, normalized)

            # A file may have been modified years before it was synced.
            if limit and limit > 0:
                # Apply the limit before constructing models. Break timestamp ties
                # by insertion order so repeated queries return the same rows.
                clause, args = query.clause()
                events = self._history_table.select_sql(
                    f"WHERE {clause} ORDER BY sync_time DESC, id DESC LIMIT ?",
                    *args, limit,
                )
                events.reverse()
                return events

            events = self._history_table.select(query.order_by("sync_time, id"))
            return events[-limit:] if limit else events

    def reset_sync_state(self) -> None:
        """Resets all saved sync state. Settings are not affected."""
        if self.busy():
            raise RuntimeError("Cannot reset sync state while syncing.")

        with self._database_access():
            with self._db.transaction():
                self._index_table.clear()
                self._history_table.clear()
                self._sync_errors_table.clear()
                self._hash_table.clear()

        self._reset_sync_state_preserving_exclusions()
        self.reload_cached_config()

        self._logger.debug("Sync state reset")

    # ==== Sync error management =======================================================

    @property
    def sync_errors(self) -> list[SyncErrorEntry]:
        """Returns a list of all sync errors."""
        return self.get_sync_errors()

    def get_sync_errors(self, limit: int | None = None) -> list[SyncErrorEntry]:
        """Load only the requested number of errors for compact frontends."""
        with self._database_access():
            return self._sync_errors_table.select_sql(
                "ORDER BY rowid LIMIT ?", -1 if limit is None else limit
            )

    @property
    def upload_errors(self) -> list[SyncErrorEntry]:
        """Returns a list of all upload errors."""
        with self._database_access():
            query = MatchQuery(SyncErrorEntry.direction, SyncDirection.Up)
            return self._sync_errors_table.select(query)

    @property
    def download_errors(self) -> list[SyncErrorEntry]:
        """Returns a list of all download errors."""
        with self._database_access():
            query = MatchQuery(SyncErrorEntry.direction, SyncDirection.Down)
            return self._sync_errors_table.select(query)

    def has_sync_errors(self) -> bool:
        """Returns ``True`` in case of sync errors, ``False`` otherwise."""
        return self.sync_error_count() > 0

    def sync_error_count(self) -> int:
        """Count sync errors without loading individual records."""
        with self._database_access():
            return self._sync_errors_table.count()

    def sync_errors_for_path(
        self, dbx_path_lower: str, direction: SyncDirection | None = None
    ) -> list[SyncErrorEntry]:
        """
        Returns a list of all sync errors for the given path and its children.

        :param dbx_path_lower: Normalised Dropbox path.
        :param direction: Direction to filter sync errors. If not given, both upload
            and download errors will be returned.
        :returns: List of sync errors.
        """
        with self._database_access():
            path_tree_query = PathTreeQuery(
                SyncErrorEntry.dbx_path_lower, dbx_path_lower
            )

            if direction:
                direction_query = MatchQuery(SyncErrorEntry.direction, direction)
                joint_query = AndQuery(path_tree_query, direction_query)
                errors = self._sync_errors_table.select(joint_query)
            else:
                errors = self._sync_errors_table.select(path_tree_query)

            return errors

    def clear_sync_errors_for_path(
        self,
        dbx_path_lower: str,
        recursive: bool = False,
        direction: SyncDirection | None = None,
    ) -> None:
        """
        Clear sync errors for a path after a successful sync event.

        :param dbx_path_lower: Normalised Dropbox path to clear.
        :param recursive: Whether to clear sync errors for children of the given path.
        :param direction: If provided, clear only errors matching this direction.
        """
        with self._database_access():
            with self._db.transaction():
                path_query: Query = (
                    PathTreeQuery(SyncErrorEntry.dbx_path_lower, dbx_path_lower)
                    if recursive
                    else MatchQuery(SyncErrorEntry.dbx_path_lower, dbx_path_lower)
                )
                if direction is None:
                    self._sync_errors_table.delete(path_query)
                else:
                    dir_query = MatchQuery(SyncErrorEntry.direction, direction)
                    self._sync_errors_table.delete(AndQuery(path_query, dir_query))

    def clear_sync_errors_from_event(
        self, event: SyncEvent, direction: SyncDirection | None = None
    ) -> None:
        """Clears sync errors corresponding to a sync event."""
        recursive = event.is_moved or event.is_deleted or event.is_file

        self.clear_sync_errors_for_path(
            event.dbx_path_lower, recursive, direction=direction
        )
        if event.dbx_path_from_lower is not None:
            self.clear_sync_errors_for_path(
                event.dbx_path_from_lower, recursive, direction=direction
            )

    # ==== Index access and management =================================================

    def get_index(self) -> list[IndexEntry]:
        """
        Returns a copy of the local index of synced files and folders.

        :returns: List of index entries.
        """
        with self._database_access():
            return self._index_table.select(AllQuery())

    def get_index_entry(self, dbx_path_lower: str) -> IndexEntry | None:
        """
        Gets the index entry for the given Dropbox path.

        :param dbx_path_lower: Normalized lower case Dropbox path.
        :returns: Index entry or ``None`` if no entry exists for the given path.
        """
        with self._database_access():
            return self._index_table.get(dbx_path_lower)

    def get_index_entry_for_local_path(self, local_path: str) -> IndexEntry | None:
        """
        Gets the index entry for the given local path. Ensures that the index entry has
        the correct casing. Dropbox normalizes names to NFC, so accept Unicode
        variants unless the local filesystem stores two distinct items.

        :param local_path: Local path as returned by file system APIs.
        :returns: Index entry or ``None`` if no entry exists for the given path.
        """
        dbx_path_cased = self.to_dbx_path(local_path)
        dbx_path_lower = self.to_dbx_path_lower(local_path)

        index_entry = self.get_index_entry(dbx_path_lower)

        if not index_entry:
            return None

        if equal_but_for_unicode_norm(index_entry.dbx_path_cased, dbx_path_cased):
            indexed_local = self.to_local_path_from_cased(index_entry.dbx_path_cased)
            if local_path != indexed_local and exists(indexed_local):
                try:
                    same_item = osp.samestat(
                        os.lstat(local_path), os.lstat(indexed_local)
                    )
                except (FileNotFoundError, NotADirectoryError):
                    return None
                if not same_item:
                    return None
            return index_entry

        return None

    def iter_index(self, batch_size: int = 500) -> Iterator[IndexEntry]:
        """
        Returns an iterator over the local index of synced files and folders,
        releasing the database lock between primary-key-paginated batches so status
        queries remain responsive during large filesystem scans.

        :param batch_size: Number of rows fetched per locked batch.
        :returns: Iterator over index entries.
        """
        last_key: bytes | None = None
        while True:
            with self._database_access():
                if last_key is None:
                    entries = self._index_table.select_sql(
                        "ORDER BY dbx_path_lower LIMIT ?", batch_size
                    )
                else:
                    entries = self._index_table.select_sql(
                        "WHERE dbx_path_lower > ? ORDER BY dbx_path_lower LIMIT ?",
                        last_key,
                        batch_size,
                    )
            if not entries:
                break
            yield from entries
            if len(entries) < batch_size:
                break
            last_key = os.fsencode(entries[-1].dbx_path_lower)

    def index_count(self) -> int:
        """
        Returns the number of items in our index without loading any items.

        :returns: Number of index entries.
        """
        with self._database_access():
            return self._index_table.count()

    def get_local_rev(self, dbx_path_lower: str) -> str | None:
        """
        Gets revision number of local file.

        :param dbx_path_lower: Normalized lower case Dropbox path.
        :returns: Revision number as str or ``None`` if no local revision number has
            been saved.
        """
        entry = self.get_index_entry(dbx_path_lower)

        if entry:
            return entry.rev
        else:
            return None

    def get_last_sync(self, dbx_path_lower: str) -> float:
        """
        Returns the timestamp of last sync for an individual path.

        :param dbx_path_lower: Normalized lower case Dropbox path.
        :returns: Time of last sync.
        """
        entry = self.get_index_entry(dbx_path_lower)

        if entry:
            last_sync = entry.last_sync or 0.0
        else:
            last_sync = 0.0

        return max(last_sync, self.local_cursor)

    def update_index_from_sync_event(self, event: SyncEvent) -> None:
        """
        Updates the local index from a SyncEvent.

        :param event: SyncEvent from download.
        """
        if event.change_type is not ChangeType.Removed and not event.rev:
            raise ValueError("Rev required to update index")

        dbx_path_lower = event.dbx_path_lower

        with self._database_access():
            with self._db.transaction():
                # Remove any entries for deleted or moved items.

                if event.change_type is ChangeType.Removed:
                    self.remove_node_from_index(dbx_path_lower)
                elif event.change_type is ChangeType.Moved:
                    assert event.dbx_path_from_lower is not None
                    self.remove_node_from_index(event.dbx_path_from_lower)

                # Add or update entries for created or modified items.

                if event.change_type is not ChangeType.Removed:
                    # Create or update entry.
                    entry = IndexEntry(
                        dbx_path_cased=event.dbx_path,
                        dbx_path_lower=dbx_path_lower,
                        dbx_id=event.dbx_id,
                        item_type=event.item_type,
                        last_sync=self._get_ctime(event.local_path),
                        rev=event.rev,
                        content_hash=event.content_hash,
                        symlink_target=event.symlink_target,
                    )

                    self._index_table.update(entry)

    def _prepare_index_entry_from_metadata(
        self,
        md: FileMetadata | FolderMetadata,
        *,
        known_cased_dirs: dict[str, str] | None = None,
        use_hash_cache: bool = False,
    ) -> tuple[IndexEntry, tuple[str, os.stat_result] | None]:
        """
        Resolves canonical casing and verifies local file content hash/timestamps
        **outside** the SQLite database lock so large files or network case lookups
        never block concurrent status/UI database reads.
        """
        if isinstance(md, FileMetadata):
            rev = md.rev
            hash_str = md.content_hash
            item_type = ItemType.File
            symlink_target = md.symlink_target
            md_id = md.id
        elif isinstance(md, FolderMetadata):
            rev = "folder"
            hash_str = "folder"
            item_type = ItemType.Folder
            symlink_target = None
            md_id = md.id
        else:
            raise RuntimeError(f"Unknown metadata type: {md}")

        # Construct correct display path from ancestors without holding _db_lock.
        dbx_path_cased: str | None = None
        if known_cased_dirs is not None:
            parent_lower = osp.dirname(md.path_lower)
            if parent_lower in known_cased_dirs:
                dbx_path_cased = osp.join(
                    known_cased_dirs[parent_lower], osp.basename(md.path_display)
                )
        if dbx_path_cased is None:
            dbx_path_cased = self.correct_case(md.path_display)

        if isinstance(md, FolderMetadata) and known_cased_dirs is not None:
            known_cased_dirs[md.path_lower] = dbx_path_cased

        # Establish a verified per-file last_sync timestamp whenever the local
        # file currently matches the uploaded/indexed content or symlink target.
        last_sync: float | None = None
        verified_hash_stat: tuple[str, os.stat_result] | None = None
        if isinstance(md, FileMetadata) and self.dropbox_path:
            local_path = self.to_local_path_from_cased(dbx_path_cased)
            try:
                st = os.lstat(local_path)
            except OSError:
                st = None
            if st is not None and not S_ISDIR(st.st_mode):
                if S_ISLNK(st.st_mode):
                    if get_symlink_target(local_path) == symlink_target:
                        last_sync = st.st_ctime
                elif symlink_target is None and hash_str is not None:
                    matched_cached = False
                    if use_hash_cache:
                        with self._database_access():
                            cached_row = self._hash_table.get(st.st_ino)
                        if (
                            cached_row is not None
                            and cached_row.hash_str == hash_str
                            and (
                                cached_row.device,
                                cached_row.size,
                                cached_row.mtime_ns,
                                cached_row.ctime_ns,
                            )
                            == (
                                st.st_dev,
                                st.st_size,
                                st.st_mtime_ns,
                                st.st_ctime_ns,
                            )
                        ):
                            last_sync = st.st_ctime
                            verified_hash_stat = (local_path, st)
                            matched_cached = True

                    if not matched_cached:
                        try:
                            live_hash, hashed_stat = content_hash_with_stat(local_path)
                        except OSError:
                            live_hash, hashed_stat = None, None
                        if (
                            live_hash == hash_str
                            and hashed_stat is not None
                            and (
                                hashed_stat.st_dev,
                                hashed_stat.st_ino,
                                hashed_stat.st_size,
                                hashed_stat.st_mtime_ns,
                                hashed_stat.st_ctime_ns,
                            )
                            == (
                                st.st_dev,
                                st.st_ino,
                                st.st_size,
                                st.st_mtime_ns,
                                st.st_ctime_ns,
                            )
                        ):
                            last_sync = hashed_stat.st_ctime
                            verified_hash_stat = (local_path, hashed_stat)

        entry = IndexEntry(
            dbx_path_cased=dbx_path_cased,
            dbx_path_lower=md.path_lower,
            dbx_id=md_id,
            item_type=item_type,
            last_sync=last_sync,
            rev=rev,
            content_hash=hash_str,
            symlink_target=symlink_target,
        )
        return entry, verified_hash_stat

    def _write_prepared_index_entry(
        self,
        entry: IndexEntry,
        verified_hash_stat: tuple[str, os.stat_result] | None,
    ) -> None:
        self._index_table.update(entry)
        if verified_hash_stat is not None and entry.content_hash is not None:
            v_path, v_stat = verified_hash_stat
            self._save_local_hash(
                v_stat.st_ino,
                v_path,
                entry.content_hash,
                v_stat.st_mtime,
                device=v_stat.st_dev,
                size=v_stat.st_size,
                mtime_ns=v_stat.st_mtime_ns,
                ctime_ns=v_stat.st_ctime_ns,
            )

    def update_index_from_dbx_metadata(self, md: Metadata) -> None:
        """
        Updates the local index from Dropbox metadata.

        :param md: Dropbox metadata.
        """
        if isinstance(md, DeletedMetadata):
            return self.remove_node_from_index(md.path_lower)
        if not isinstance(md, (FileMetadata, FolderMetadata)):
            raise RuntimeError(f"Unknown metadata type: {md}")

        entry, verified_hash_stat = self._prepare_index_entry_from_metadata(md)
        with self._database_access():
            self._write_prepared_index_entry(entry, verified_hash_stat)

    def remove_node_from_index(self, dbx_path_lower: str) -> None:
        """
        Removes any local index entries for the given path and all its children.

        :param dbx_path_lower: Normalized lower case Dropbox path.
        """
        with self._database_access():
            query = PathTreeQuery(IndexEntry.dbx_path_lower, dbx_path_lower)
            self._index_table.delete(query)

    # ==== Content hashing =============================================================

    def get_local_hash(
        self, local_path: str | bytes, *, ignore_cache: bool = False
    ) -> str | None:
        """
        Computes content hash of a local file.

        :param local_path: Absolute path on local drive.
        :param ignore_cache: Bypass ``hash_cache`` and re-hash file bytes directly.
        :returns: Content hash to compare with Dropbox's content hash, or 'folder' if
            the path points to a directory. ``None`` if there is nothing at the path.
        """
        local_path = os.fsdecode(local_path)

        try:
            stat = os.lstat(local_path)
        except (FileNotFoundError, NotADirectoryError):
            # Remove all cache entries for local_path and return None.
            with self._database_access():
                query = MatchQuery(HashCacheEntry.local_path, local_path)
                self._hash_table.delete(query)
            return None
        except OSError as err:
            if err.errno == errno.ENAMETOOLONG:
                return None
            raise os_to_maestral_error(err)

        if S_ISDIR(stat.st_mode):
            return "folder"

        if not is_supported_item_mode(stat.st_mode):
            return None

        if not ignore_cache:
            with self._database_access():
                # Check cache for an up-to-date content hash matching full file identity
                # (inode, device, size, nanosecond mtime and ctime) and return if valid.
                cache_entry = self._hash_table.get(stat.st_ino)

                if (
                    cache_entry
                    and cache_entry.device == stat.st_dev
                    and cache_entry.size == stat.st_size
                    and cache_entry.mtime_ns == stat.st_mtime_ns
                    and cache_entry.ctime_ns == stat.st_ctime_ns
                ):
                    return cache_entry.hash_str

        with convert_api_errors(local_path=local_path):
            hash_str, hashed_stat = content_hash_with_stat(local_path)

        if hashed_stat is not None:
            self._save_local_hash(
                hashed_stat.st_ino,
                local_path,
                hash_str,
                hashed_stat.st_mtime,
                device=hashed_stat.st_dev,
                size=hashed_stat.st_size,
                mtime_ns=hashed_stat.st_mtime_ns,
                ctime_ns=hashed_stat.st_ctime_ns,
            )
        else:
            self._save_local_hash(stat.st_ino, local_path, None, None)

        return hash_str

    def _save_local_hash(
        self,
        inode: int,
        local_path: str,
        hash_str: str | None,
        mtime: float | None,
        *,
        device: int | None = None,
        size: int | None = None,
        mtime_ns: int | None = None,
        ctime_ns: int | None = None,
    ) -> None:
        """
        Save the content hash for a file in our cache.

        :param inode: Inode of the file.
        :param local_path: Absolute path on local drive.
        :param hash_str: Hash string to save. If None, the existing cache entry will be
            deleted.
        :param mtime: Mtime of the file when the hash was computed.
        :param device: Device ID (``st_dev``) of the file.
        :param size: Byte size (``st_size``) of the file.
        :param mtime_ns: Nanosecond mtime (``st_mtime_ns``) of the file.
        :param ctime_ns: Nanosecond ctime (``st_ctime_ns``) of the file.
        """
        with self._database_access():
            if hash_str:
                cache_entry = HashCacheEntry(
                    inode=inode,
                    local_path=local_path,
                    hash_str=hash_str,
                    mtime=mtime,
                    device=device,
                    size=size,
                    mtime_ns=mtime_ns,
                    ctime_ns=ctime_ns,
                )
                self._hash_table.update(cache_entry)

            else:
                self._hash_table.delete_primary_key(inode)

    # ==== Mignore management ==========================================================

    @property
    def mignore_path(self) -> str:
        """Path to mignore file on local drive (read only)."""
        return self._mignore_path

    @property
    def mignore_rules(self) -> PathSpec[Any]:
        """List of mignore rules following git wildmatch syntax (read only)."""
        return self._mignore_rules

    def load_mignore_file(self) -> None:
        """
        Loads rules from mignore file. No rules are loaded if the file does
        not exist or cannot be read.

        :returns: PathSpec instance with ignore patterns.
        """
        spec = ""
        if self._mignore_path:
            try:
                with open(
                    self.mignore_path, encoding="utf-8", opener=opener_no_symlink
                ) as f:
                    fd_st = os.fstat(f.fileno())
                    if S_ISREG(fd_st.st_mode):
                        spec = f.read()
                    else:
                        self._logger.debug(
                            "Skipping non-regular mignore file: %s", self.mignore_path
                        )
            except OSError as err:
                self._logger.debug("Could not load mignore rules: %s", err.strerror)

        self._mignore_rules = PathSpec.from_lines("gitignore", spec.splitlines())

    def _prune_mignored_upload_errors(self) -> None:
        """Remove stored upload sync errors for paths now excluded by ``.mignore``."""
        if len(self._mignore_rules.patterns) == 0:
            return
        with self._database_access():
            entries = self._sync_errors_table.select(
                MatchQuery(SyncErrorEntry.direction, SyncDirection.Up)
            )
            for entry in entries:
                if self._is_mignore_path(
                    entry.dbx_path, is_dir=isdir(entry.local_path)
                ):
                    self._sync_errors_table.delete_primary_key(entry.error_key)
                    self._pending_uploads.discard(entry.dbx_path_lower)

    # ==== Helper functions ============================================================

    def ensure_dropbox_folder_present(self) -> None:
        """
        Checks if the Dropbox folder still exists where we expect it to be.

        :raises NoDropboxDirError: When local Dropbox directory does not exist
            or an interrupted Dropbox relocation remains unresolved.
        """
        self.ensure_relocation_reconciled()
        exception = NoDropboxDirError(
            "Dropbox folder missing",
            "Please move the Dropbox folder back to its original location "
            "or restart Maestral to set up a new folder.",
        )

        if not isdir(self.dropbox_path):
            raise exception

        # If the file system is not case-sensitive but preserving, a path which was
        # renamed with a case change only will still exist at the old location. We
        # therefore explicitly check for case changes here.
        if not self.is_fs_case_sensitive:
            try:
                cased_path = to_existing_unnormalized_path(self.dropbox_path)
            except (FileNotFoundError, NotADirectoryError):
                raise exception
            except OSError as exc:
                raise os_to_maestral_error(exc, local_path=self.dropbox_path) from exc

            if cased_path != self.dropbox_path:
                title = "Dropbox folder renamed"
                msg = (
                    "Please move the Dropbox folder back to its original location "
                    "or restart Maestral to set up a new folder."
                )
                raise NoDropboxDirError(title, msg)

    def _makedirs_inside_dropbox(
        self, target_dir: str, *, root_path: str | None = None
    ) -> None:
        """
        Creates ``target_dir`` relative to an already-existing ``root_path``
        (default :attr:`dropbox_path`) using a directory-FD anchored walk so a
        vanished or renamed Dropbox root is NEVER recreated as an empty directory.
        """
        base = osp.normpath(root_path if root_path is not None else self.dropbox_path)
        if not base:
            raise FileNotFoundError(
                errno.ENOENT, os.strerror(errno.ENOENT), target_dir
            )
        norm_target = osp.normpath(target_dir)
        if norm_target == base:
            if not isdir(base):
                raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), base)
            return
        if not is_equal_or_child(norm_target, base, self.is_fs_case_sensitive):
            raise ValueError(
                f"Target directory {norm_target!r} escapes root {base!r}"
            )
        rel = osp.relpath(norm_target, base)
        if rel in ("", ".") or rel.startswith(".."):
            return
        parts = [p for p in rel.split(osp.sep) if p and p != "."]
        dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        step_flags = dir_flags | getattr(os, "O_NOFOLLOW", 0)
        cur_fd = os.open(base, dir_flags)
        try:
            for seg in parts:
                try:
                    os.mkdir(seg, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                next_fd = os.open(seg, step_flags, dir_fd=cur_fd)
                os.close(cur_fd)
                cur_fd = next_fd
        finally:
            try:
                os.close(cur_fd)
            except OSError:
                pass

    def ensure_cache_dir_present(self) -> None:
        """
        Checks for or creates a directory at :attr:`file_cache_path` without ever
        recreating a missing Dropbox root directory.

        :raises NoDropboxDirError: When the local Dropbox directory does not exist.
        :raises CacheDirError: When local cache directory cannot be created.
        """
        self.ensure_dropbox_folder_present()

        retries = 0
        max_retries = 10

        while not isdir(self.file_cache_path):
            try:
                # Create only the cache leaf so a vanished Dropbox root is never
                # recreated as an empty directory while retaining the sync index.
                os.mkdir(self.file_cache_path)
                return
            except FileExistsError:
                if isdir(self.file_cache_path):
                    return
                # Remove the non-directory file that's in our way, retry creation.
                self.clean_cache_dir()
            except (FileNotFoundError, NotADirectoryError):
                self.ensure_dropbox_folder_present()
                raise CacheDirError(
                    "Cannot create cache directory",
                    f"Parent directory for {self._file_cache_path} is not available.",
                )
            except OSError as err:
                raise CacheDirError(
                    f"Cannot create cache directory: {err.strerror}",
                    "Please check if you have write permissions for "
                    f"{self._file_cache_path}.",
                )

            if retries > max_retries:
                raise CacheDirError(
                    "Cannot create cache directory",
                    "Exceeded maximum number of retries",
                )

            time.sleep(0.01)
            retries += 1

    def clean_cache_dir(self, raise_error: bool = True) -> None:
        """
        Removes all items in the cache directory.

        :param raise_error: Whether errors should be raised or only logged.
        """
        if not self._dropbox_path or not self._file_cache_path:
            return
        with self._cache_lock:
            try:
                if isdir(self._file_cache_path):
                    keep_dir = False
                    with os.scandir(self._file_cache_path) as it:
                        for entry in it:
                            if entry.name == "excluded_cleanup":
                                if self._pending_excluded_deletions:
                                    keep_dir = True
                                    continue
                                try:
                                    os.rmdir(entry.path)
                                except OSError:
                                    keep_dir = True
                                continue
                            delete(entry.path, raise_error=True)
                    if not keep_dir:
                        delete(self._file_cache_path, raise_error=True)
                else:
                    delete(self._file_cache_path, raise_error=True)
            except (FileNotFoundError, IsADirectoryError):
                pass
            except OSError as err:
                exc = CacheDirError(
                    f"Cannot create cache directory: {err.strerror}",
                    "Please check if you have write permissions for "
                    f"{self._file_cache_path}.",
                )

                if raise_error:
                    raise exc

                self._logger.error(exc.title, exc_info=exc_info_tuple(exc))
                if self.desktop_notifier:
                    self.desktop_notifier.notify(
                        exc.title, exc.message, level=notify.ERROR
                    )

    def _new_tmp_file(self) -> str:
        """Creates a new temporary file in our cache directory and returns its path."""
        self.ensure_cache_dir_present()
        try:
            with NamedTemporaryFile(dir=self.file_cache_path, delete=False) as f:
                try:
                    os.chmod(f.fileno(), 0o666 & ~umask)
                except OSError as err:
                    # Can occur on file system's that don't support POSIX permissions
                    # such as NTFS mounted without the permissions option.
                    self._logger.debug("Cannot set permissions: %s", err.strerror)
                return f.name
        except OSError as err:
            raise CacheDirError(
                f"Cannot create cache directory: {err.strerror}",
                "Please check if you have write permissions for "
                f"{self._file_cache_path}.",
            )

    def correct_case(self, dbx_path_basename_cased: str) -> str:
        """
        Converts a Dropbox path with correctly cased basename to a fully cased path.

        This is useful because the Dropbox API guarantees the correct casing for the
        basename only. In practice, casing of parent directories is often incorrect.
        This method retrieves the correct casing of all ancestors in the path, either
        from our cache, our database, or from Dropbox servers.

        Performance may vary significantly with the number of parent folders and the
        method used to resolve the casing of all parent directory names:

        1) If the parent directory is already in our cache, performance is O(1).
        2) If the parent directory is already in our sync index, performance is slower
           because it requires a sqlite query but still O(1).
        3) If the parent directory is unknown to us, its metadata (including the correct
           casing of the directory's basename) is queried from Dropbox. This is used to
           construct a correctly cased path by calling :meth:`correct_case` again. At
           best, performance will be of O(2) if the parent directory is known to us, at
           worst it will be of order O(N) involving queries to Dropbox servers for each
           of the N parent directories.

        When calling :meth:`correct_case` repeatedly for paths from the same tree, it is
        therefore best to do so in top-down traversal.

        :param dbx_path_basename_cased: Dropbox path with correctly cased basename, as
            provided by :attr:`dropbox.files.Metadata.path_display` or
            :attr:`dropbox.files.Metadata.name`.
        :returns: Correctly cased Dropbox path.
        """
        dbx_path_lower = normalize(dbx_path_basename_cased)

        dirname, basename = osp.split(dbx_path_basename_cased)
        dirname_lower = osp.dirname(dbx_path_lower)

        dirname_cased = self._correct_case_helper(dirname, dirname_lower)
        path_cased = osp.join(dirname_cased, basename)

        # Add our result to the cache.
        self._case_conversion_cache.put(dbx_path_lower, path_cased)

        return path_cased

    def _correct_case_helper(self, dbx_path: str, dbx_path_lower: str) -> str:
        """
        :param dbx_path: Uncased or randomly cased Dropbox path.
        :param dbx_path_lower: Normalized fully lower cased Dropbox path.
        :returns: Correctly cased Dropbox path.
        """
        # Check for root folder.
        if dbx_path == "/":
            return dbx_path

        # Check in our conversion cache.
        dbx_path_cased = self._case_conversion_cache.get(dbx_path_lower)

        if dbx_path_cased:
            return dbx_path_cased

        # Try to get casing from our index, this is slower.
        with self._database_access():
            entry = self.get_index_entry(dbx_path_lower)

        if entry:
            dbx_path_cased = entry.dbx_path_cased
        else:
            # Fall back to querying from server.
            md = self.client.get_metadata(dbx_path)
            if md:
                # Recurse over parent directories.
                dbx_path_cased = self.correct_case(md.path_display)
            else:
                # Give up.
                dbx_path_cased = dbx_path

        # Add our result to the cache.
        self._case_conversion_cache.put(dbx_path_lower, dbx_path_cased)

        return dbx_path_cased

    def to_dbx_path(self, local_path: str | bytes) -> str:
        """
        Converts a local path to a path relative to the Dropbox folder. Casing of the
        given ``local_path`` will be preserved.

        :param local_path: Absolute path on local drive.
        :returns: Relative path with respect to Dropbox folder.
        :raises ValueError: When the path lies outside the local Dropbox folder.
        """
        path = os.fsdecode(local_path)

        if not is_equal_or_child(path, self.dropbox_path, self.is_fs_case_sensitive):
            raise ValueError(f'"{path}" is not in "{self.dropbox_path}"')
        return "/" + removeprefix(
            path, self.dropbox_path, self.is_fs_case_sensitive
        ).lstrip("/")

    def to_dbx_path_lower(self, local_path: str | bytes) -> str:
        """
        Converts a local path to a path relative to the Dropbox folder. The path will be
        normalized as on Dropbox servers (lower case and some additional
        normalisations).

        :param local_path: Absolute path on local drive.
        :returns: Relative path with respect to Dropbox folder.
        :raises ValueError: When the path lies outside the local Dropbox folder.
        """
        return normalize(self.to_dbx_path(local_path))

    def to_local_path_from_cased(self, dbx_path_cased: str) -> str:
        """
        Converts a correctly cased Dropbox path to the corresponding local path. This is
        more efficient than :meth:`to_local_path` which accepts uncased paths.

        :param dbx_path_cased: Path relative to Dropbox folder, correctly cased.
        :returns: Corresponding local path on drive.
        """
        return f"{self.dropbox_path}{dbx_path_cased}"

    def to_local_path(self, dbx_path: str) -> str:
        """
        Converts a Dropbox path to the corresponding local path. Only the basename must
        be correctly cased, as guaranteed by the Dropbox API for the ``display_path``
        attribute of file or folder metadata.

        This method slower than :meth:`to_local_path_from_cased`.

        :param dbx_path: Path relative to Dropbox folder, must be correctly cased in its
            basename.
        :returns: Corresponding local path on drive.
        """
        dbx_path_cased = self.correct_case(dbx_path)
        return self.to_local_path_from_cased(dbx_path_cased)

    def is_excluded(self, path: str | bytes) -> bool:
        """
        Checks if a file is excluded from sync. Certain file names are always excluded
        from syncing, following the Dropbox support article:

        https://help.dropbox.com/installs-integrations/sync-uploads/files-not-syncing

        This includes file system files such as 'desktop.ini' and '.DS_Store' and some
        temporary files as well as caches used by Dropbox or Maestral. `is_excluded`
        accepts both local and Dropbox paths.

        :param path: Can be an absolute path, a path relative to the Dropbox folder or
            just a file name. Does not need to be normalized.
        :returns: Whether the path is excluded from syncing.
        """
        path = os.fsdecode(path)
        dirname, basename = osp.split(path)

        # Is in excluded files?
        if basename in EXCLUDED_FILE_NAMES:
            return True

        # Is in excluded dirs?
        try:
            dbx_dirname = self.to_dbx_path(dirname)
        except ValueError:
            # Path is already relative to Dropbox.
            dbx_dirname = dirname

        root_dir = next(iter(part for part in dbx_dirname.split("/", 2) if part), "")

        if root_dir in EXCLUDED_DIR_NAMES:
            return True

        # Is temporary file?
        if "~" in basename:
            # 1) Office temporary files
            if basename.startswith("~$"):
                return True
            if basename.startswith(".~"):
                return True
            # 2) Other temporary files
            if basename.startswith("~") and basename.endswith(".tmp"):
                return True

        return False

    def is_excluded_by_user(self, dbx_path_lower: str) -> bool:
        """
        Check if file has been excluded through "selective sync" by the user.

        :param dbx_path_lower: Normalised lower case Dropbox path.
        :returns: Whether the path is excluded from download syncing by the user.
        """
        return any(is_equal_or_child(dbx_path_lower, p) for p in self.excluded_items)

    def is_mignore(self, event: SyncEvent) -> bool:
        """
        Check if local file change has been excluded by a mignore pattern.

        :param event: SyncEvent for local file event.
        :returns: Whether the path is excluded from upload syncing by the user.
        """
        if len(self.mignore_rules.patterns) == 0:
            return False

        return self._is_mignore_path(
            event.dbx_path, is_dir=event.is_directory
        ) and not self.get_local_rev(event.dbx_path_lower)

    def _is_mignore_path(self, dbx_path: str, is_dir: bool = False) -> bool:
        relative_path = dbx_path.lstrip("/")

        if is_dir:
            relative_path = f"{relative_path}/"
        return self.mignore_rules.match_file(relative_path)

    def _slow_down(self) -> None:
        """
        Pauses if CPU usage is too high if called from one of our thread pools.
        """
        if self._max_cpu_percent == 100 * CPU_CORE_COUNT:
            return

        cpu_usage = cpu_usage_percent()

        if cpu_usage > self._max_cpu_percent:
            thread_name = current_thread().name
            self._logger.debug(f"{thread_name}: {cpu_usage}% CPU usage - throttling")

            while cpu_usage > self._max_cpu_percent:
                cpu_usage = cpu_usage_percent(0.5 + 2 * random.random())

            self._logger.debug(
                f"{thread_name}: {cpu_usage}% CPU usage - end throttling"
            )

    @contextmanager
    def bind_cancel_event(self, cancel_event: Event) -> Iterator[None]:
        """Binds a generation-scoped cancellation event to the current worker thread."""
        prev = getattr(self._thread_cancel, "event", None)
        self._thread_cancel.event = cancel_event
        try:
            yield
        finally:
            if prev is None:
                try:
                    del self._thread_cancel.event
                except AttributeError:
                    pass
            else:
                self._thread_cancel.event = prev

    def _bind_current_cancel(self, func: Callable[P, T]) -> Callable[P, T]:
        """Wraps a callable so thread-pool workers inherit this thread's cancel event."""
        bound: Event | None = getattr(self._thread_cancel, "event", None)
        if bound is None:
            return func

        def _wrapped(*args: P.args, **kwargs: P.kwargs) -> T:
            with self.bind_cancel_event(bound):
                return func(*args, **kwargs)

        return _wrapped

    def _active_cancel_event(self) -> Event:
        bound: Event | None = getattr(self._thread_cancel, "event", None)
        return bound if bound is not None else self._cancel_requested

    def _is_cancelled(self) -> bool:
        bound: Event | None = getattr(self._thread_cancel, "event", None)
        return self._cancel_requested.is_set() or (
            bound is not None and bound.is_set()
        )

    def clear_cancel(self) -> None:
        """Clears the global fallback cancellation signal."""
        self._cancel_requested.clear()

    def cancel_sync(
        self, timeout: float = 10.0, *, cancel_event: Event | None = None
    ) -> None:
        """
        Raises a :exc:`maestral.exceptions.CancelledError` in active sync threads and
        waits up to ``timeout`` seconds for them to become idle.

        When ``cancel_event`` is provided (per-generation shutdown), that event is set
        permanently and never cleared, so any timed-out worker remains cancelled even
        after a newer generation starts.
        """
        if cancel_event is not None:
            cancel_event.set()
        else:
            self._cancel_requested.set()

        with self.fs_events.has_events:
            self.fs_events.has_events.notify_all()

        acquired = self.sync_lock.acquire(timeout=timeout)
        if acquired:
            self.sync_lock.release()
            if cancel_event is None:
                self._cancel_requested.clear()
            self._logger.info("Sync aborted")
        else:
            self._logger.warning(
                "Timed out waiting %.1fs for active sync cycle to abort", timeout
            )

    @property
    def upload_quota_paused(self) -> bool:
        """Whether file content uploads are paused due to Dropbox storage quota."""
        with self._quota_lock:
            return self._upload_quota_paused

    def pause_uploads_for_quota(self, message: str | None = None) -> None:
        """Pauses file content uploads after a remote Dropbox quota error."""
        with self._quota_lock:
            first_pause = not self._upload_quota_paused
            self._upload_quota_paused = True
            if message:
                self._upload_quota_message = message
        if first_pause:
            self._logger.warning(
                "Dropbox storage quota reached; pausing file uploads until space is "
                "available (deletions continue)"
            )

    def clear_upload_quota_pause(self) -> None:
        """Resumes file content uploads after Dropbox storage quota recovers."""
        with self._quota_lock:
            was_paused = self._upload_quota_paused
            self._upload_quota_paused = False
        if was_paused:
            self._logger.info("Dropbox storage space available; resuming file uploads")

    @property
    def last_full_local_scan_mono(self) -> float:
        """Monotonic timestamp of the most recent completed full local scan."""
        return self._last_full_local_scan_mono

    def busy(self) -> bool:
        """
        Checks if we are currently syncing.

        :returns: ``True`` if :attr:`sync_lock` cannot be acquired, ``False`` otherwise.
        """
        idle = self.sync_lock.acquire(blocking=False)
        if idle:
            self.sync_lock.release()

        return not idle

    def _handle_sync_error(self, err: SyncError, direction: SyncDirection) -> None:
        """
        Handles a sync error. Fills out any missing path information and adds the error
        to the persistent state for later resync.

        :param err: The sync error to handle.
        :param direction: The sync direction (up or down) for which the error occurred.
        """
        # Fill in missing dbx_path or local_path.
        if err.dbx_path and not err.local_path:
            err.local_path = self.to_local_path_from_cased(err.dbx_path)
        if err.local_path and not err.dbx_path:
            err.dbx_path = self.to_dbx_path(err.local_path)

        # Fill in missing dbx_path_from or local_path_from.
        if err.dbx_path_from and not err.local_path_from:
            err.local_path_from = self.to_local_path_from_cased(err.dbx_path_from)
        if err.local_path_from and not err.dbx_path_from:
            err.dbx_path_from = self.to_dbx_path(err.local_path_from)

        if not err.dbx_path:
            raise ValueError("Sync error has an unknown path")

        printable_file_name = sanitize_string(osp.basename(err.dbx_path))
        detail = f"{err.title}: {err.message}" if err.message else err.title

        # Log a single concise WARNING line; keep full tracebacks at DEBUG.
        # Do NOT log at ERROR with exc_info (Maestral.fatal_errors harvests those).
        self._logger.warning("Could not sync %s (%s)", printable_file_name, detail)
        self._logger.debug(
            "Sync error traceback for %s", printable_file_name, exc_info=True
        )

        def callback() -> None:
            if err.local_path:
                click.launch(err.local_path, locate=True)
            elif err.dbx_path:
                url_path = urllib.parse.quote(err.dbx_path)
                click.launch(f"https://www.dropbox.com/preview{url_path}")

        if self.desktop_notifier:
            self.desktop_notifier.notify(
                "Sync error",
                f"Could not {direction.value}load {printable_file_name}",
                level=notify.SYNCISSUE,
                actions={"Show": callback},
                on_click=callback,
            )

        # Save sync errors to retry later.

        dbx_path_lower = normalize(err.dbx_path)
        if err.dbx_path_from:
            dbx_path_from_lower = normalize(err.dbx_path_from)
        else:
            dbx_path_from_lower = None

        with self._database_access():
            self._sync_errors_table.update(
                SyncErrorEntry(
                    dbx_path=err.dbx_path,
                    dbx_path_lower=dbx_path_lower,
                    dbx_path_from=err.dbx_path_from,
                    dbx_path_from_lower=dbx_path_from_lower,
                    local_path=err.local_path,
                    local_path_from=err.local_path_from,
                    direction=direction,
                    title=err.title,
                    message=err.message,
                    type=err.__class__.__name__,
                )
            )

    @contextmanager
    def _database_access(self, raise_error: bool = True) -> Iterator[None]:
        """
        A context manager to synchronises access to the SQLite database. Catches
        exceptions raised by sqlite3 and converts them to a MaestralApiError if we know
        how to handle them.

        :param raise_error: Whether errors should be raised or logged.
        """
        title = ""
        msg = ""
        new_exc = None

        try:
            with self._db_lock:
                yield
        except sqlite3.OperationalError as exc:
            title = "Database transaction error"
            msg = (
                f'The index file at "{self._db_path}" cannot be read. '
                "Please check that you have sufficient permissions and "
                "restart Maestral to continue syncing."
            )
            new_exc = DatabaseError(
                title,
                msg,
                sqlite_errorcode=getattr(exc, "sqlite_errorcode", None),
            )
            new_exc.__cause__ = exc
            new_exc = new_exc.with_traceback(exc.__traceback__)
        except sqlite3.IntegrityError as exc:
            title = "Database integrity error"
            msg = "Please restart Maestral to continue syncing."
            new_exc = DatabaseError(
                title,
                msg,
                sqlite_errorcode=getattr(exc, "sqlite_errorcode", None),
            )
            new_exc.__cause__ = exc
            new_exc = new_exc.with_traceback(exc.__traceback__)
        except sqlite3.DatabaseError as exc:
            title = "Database transaction error"
            msg = (
                "Please restart Maestral to continue syncing. "
                "Rebuild the index if this issue persists."
            )
            new_exc = DatabaseError(
                title,
                msg,
                sqlite_errorcode=getattr(exc, "sqlite_errorcode", None),
            )
            new_exc.__cause__ = exc
            new_exc = new_exc.with_traceback(exc.__traceback__)

        if new_exc:
            if raise_error:
                raise new_exc
            self._logger.error(title, exc_info=exc_info_tuple(new_exc))
            if self.desktop_notifier:
                self.desktop_notifier.notify(title, msg, level=notify.ERROR)

    def _clear_caches(self) -> None:
        """
        Frees memory by clearing internal caches.
        """
        self._case_conversion_cache.clear()
        self.fs_events.expire_ignored_events()

    def _sync_event_from_fs_event(self, fs_event: FileSystemEvent) -> SyncEvent:
        return SyncEvent.from_file_system_event(fs_event, self)

    def _filter_fs_events_before_hashing(
        self, fs_events: list[FileSystemEvent]
    ) -> list[FileSystemEvent]:
        """
        Drops excluded, mignored, and ignored-symlink raw events before hashing so
        busy ignored files never incur full-file hash reads. Preserves the invariant
        that already-indexed paths are not ignored, and reloads ``.mignore`` first if
        the batch itself modifies ``.mignore``.
        """
        if not fs_events:
            return []

        mignore_dbx_path = f"/{MIGNORE_FILE}"
        for fs_event in fs_events:
            to_path = os.fsdecode(
                fs_event.dest_path if is_moved(fs_event) else fs_event.src_path
            )
            try:
                if self.to_dbx_path_lower(to_path) == mignore_dbx_path:
                    self._logger.info("Reloading %s rules", MIGNORE_FILE)
                    self.load_mignore_file()
                    self._prune_mignored_upload_errors()
                    break
            except ValueError:
                continue

        has_mignore = len(self.mignore_rules.patterns) > 0
        filtered: list[FileSystemEvent] = []
        for fs_event in fs_events:
            to_path = os.fsdecode(
                fs_event.dest_path if is_moved(fs_event) else fs_event.src_path
            )
            if self.is_excluded(to_path):
                continue
            try:
                dbx_path = self.to_dbx_path(to_path)
            except ValueError:
                filtered.append(fs_event)
                continue

            dbx_path_lower = normalize(dbx_path)
            if has_mignore and self._is_mignore_path(
                dbx_path, is_dir=fs_event.is_directory
            ):
                if not self.get_local_rev(dbx_path_lower):
                    continue

            if (
                self._ignore_symlinks
                and not is_deleted(fs_event)
                and osp.islink(to_path)
                and not self.get_local_rev(dbx_path_lower)
            ):
                continue

            filtered.append(fs_event)

        return filtered

    def _sync_events_from_fs_events(
        self, fs_events: list[FileSystemEvent]
    ) -> list[SyncEvent]:
        """Convert local file system events to sync events. This is done in a thread
        pool to parallelize content hashing."""
        filtered = self._filter_fs_events_before_hashing(fs_events)
        if not filtered:
            return []
        res = do_parallel(
            self._bind_current_cancel(self._sync_event_from_fs_event),
            filtered,
            thread_name_prefix="maestral-local-indexer",
        )
        return list(res)

    # ==== Upload sync =================================================================

    def upload_local_changes_while_inactive(
        self, *, extra_retry_paths_lower: Collection[str] = ()
    ) -> None:
        """
        Collects changes while sync has not been running and uploads them to Dropbox.
        Call this method when resuming sync or reconciling after watcher event loss.
        """
        with self.sync_lock:
            # Consume any pre-scan event-loss marker before walking the filesystem so
            # losses occurring DURING the walk remain armed for a follow-up pass.
            self.fs_events.clear_events_lost()

            # Finish or hold back any interrupted selective-sync exclusion cleanups
            # before scanning so surviving items are never renamed or re-uploaded.
            self.resume_pending_excluded_deletions()

            # Preserve existing upload errors and durable pending retries across restart
            # so failed/interrupted edits older than `local_cursor` are explicitly retried.
            prior_upload_errors = self.upload_errors
            prior_pending_uploads = set(self._pending_uploads)
            failed_upload_paths_lower = (
                {err.dbx_path_lower for err in prior_upload_errors}
                | prior_pending_uploads
                | set(extra_retry_paths_lower)
            )

            self._logger.info("Indexing local changes...")

            unreadable_dirs_lower: set[str] = set()
            try:
                events, local_cursor = self._get_local_changes_while_inactive(
                    retry_paths_lower=failed_upload_paths_lower,
                    unreadable_dirs_lower=unreadable_dirs_lower,
                )
            except OSError as err:
                if err.filename == self.dropbox_path:
                    self.ensure_dropbox_folder_present()

                raise os_to_maestral_error(err)

            events = self._clean_local_events(events)

            sync_events = self._sync_events_from_fs_events(events)
            del events

            if len(sync_events) > 0:
                self.apply_local_changes(sync_events)
                self._logger.debug("Uploaded local changes while inactive")
            else:
                self._logger.debug("No local changes while inactive")

            # Prune stale upload errors whose local items no longer exist (and are
            # not indexed), are now excluded / mignored, or were unreadable directories
            # that are now readable and already indexed.
            for upload_err in prior_upload_errors:
                local_path = upload_err.local_path
                still_exists = bool(local_path and exists(local_path))
                is_dir_local = bool(local_path and isdir(local_path))
                is_ignored_now = (
                    self.is_excluded_by_user(upload_err.dbx_path_lower)
                    or (bool(local_path) and self.is_excluded(local_path))
                    or self._is_mignore_path(upload_err.dbx_path, is_dir=is_dir_local)
                )
                dir_perm_resolved = (
                    upload_err.type == "InsufficientPermissionsError"
                    and is_dir_local
                    and not any(
                        is_equal_or_child(upload_err.dbx_path_lower, u)
                        for u in unreadable_dirs_lower
                    )
                    and self.get_index_entry(upload_err.dbx_path_lower) is not None
                )
                if (
                    is_ignored_now
                    or dir_perm_resolved
                    or (
                        not still_exists
                        and self.get_index_entry(upload_err.dbx_path_lower) is None
                        and not any(
                            is_equal_or_child(upload_err.dbx_path_lower, u)
                            for u in unreadable_dirs_lower
                        )
                    )
                ):
                    self.clear_sync_errors_for_path(
                        upload_err.dbx_path_lower, direction=SyncDirection.Up
                    )

            for pending_lower in prior_pending_uploads:
                if pending_lower not in self._pending_uploads:
                    continue
                pending_local = ""
                pending_dbx = pending_lower
                index_entry = self.get_index_entry(pending_lower)
                if index_entry is not None:
                    pending_dbx = index_entry.dbx_path_cased
                    pending_local = self.to_local_path_from_cased(
                        index_entry.dbx_path_cased
                    )
                if not pending_local or not exists(pending_local):
                    try:
                        pending_local = to_existing_unnormalized_path(
                            pending_lower,
                            root=self.dropbox_path,
                        )
                        pending_dbx = self.to_dbx_path(pending_local)
                    except (FileNotFoundError, NotADirectoryError, ValueError):
                        if not pending_local:
                            try:
                                pending_local = self.to_local_path(pending_lower)
                            except Exception:
                                pending_local = ""
                still_exists = bool(pending_local and exists(pending_local))
                is_dir_local = bool(pending_local and isdir(pending_local))
                is_ignored_now = (
                    self.is_excluded_by_user(pending_lower)
                    or (bool(pending_local) and self.is_excluded(pending_local))
                    or self._is_mignore_path(pending_dbx, is_dir=is_dir_local)
                )
                if is_ignored_now or not still_exists:
                    self._pending_uploads.discard(pending_lower)

            del sync_events
            gc.collect()

            if not self.fs_events.events_lost:
                self.local_cursor = local_cursor

            self._last_full_local_scan_mono = time.monotonic()
            self._clear_caches()

    def _has_untracked_file_replacement(
        self,
        local_path: str,
        stat: os.stat_result,
        index_entry: IndexEntry,
        hash_map: dict[
            int, tuple[int | None, int | None, int | None, int | None, str | None]
        ]
        | None = None,
    ) -> bool:
        """
        Detects files replaced in place (e.g. ``mv old new`` while offline) or
        edited in place with restored ``mtime``.

        - When ``hash_cache`` has a warm entry for ``stat.st_ino``, checks it in
          O(1) memory (using the bulk-loaded ``hash_map``) without per-file SQLite
          queries: detects both mismatched cached hashes and ``ctime_ns`` advances
          even under clock skew.
        - On a cold ``hash_cache`` (e.g. right after upgrading from ``v2.2.1``),
          skips untouched files whose ``st_ctime <= ctime_ref`` so upgrades never
          trigger a full-disk re-hash.
        """
        if S_ISLNK(stat.st_mode):
            return get_symlink_target(local_path) != index_entry.symlink_target
        if index_entry.symlink_target is not None:
            return True

        cached_tuple: (
            tuple[int | None, int | None, int | None, int | None, str | None] | None
        ) = None
        if hash_map is not None:
            cached_tuple = hash_map.get(stat.st_ino)
        else:
            with self._database_access():
                cached_row = self._hash_table.get(stat.st_ino)
            if cached_row is not None:
                cached_tuple = (
                    cached_row.device,
                    cached_row.size,
                    cached_row.mtime_ns,
                    cached_row.ctime_ns,
                    cached_row.hash_str,
                )

        if cached_tuple is not None:
            c_dev, c_size, c_mtime_ns, c_ctime_ns, c_hash = cached_tuple
            if c_hash is not None and c_ctime_ns is not None:
                if (c_dev, c_size, c_mtime_ns, c_ctime_ns) == (
                    stat.st_dev,
                    stat.st_size,
                    stat.st_mtime_ns,
                    stat.st_ctime_ns,
                ):
                    return c_hash != index_entry.content_hash
                local_hash = self.get_local_hash(local_path)
                return local_hash is not None and local_hash != index_entry.content_hash

        ctime_ref = (
            index_entry.last_sync if index_entry.last_sync else self.local_cursor
        )
        if stat.st_ctime <= ctime_ref:
            return False

        local_hash = self.get_local_hash(local_path)
        return local_hash is not None and local_hash != index_entry.content_hash

    def _record_unreadable_walk_path(
        self,
        failing_path: str,
        exc: OSError,
        unreadable_dirs_lower: set[str],
    ) -> None:
        """
        Records a per-path permission sync error during local walks and marks the
        subtree unreadable so deletion detection never removes inaccessible items
        from Dropbox. Re-raises when the root Dropbox directory itself is unreadable.
        """
        if normalize(osp.abspath(failing_path)) == normalize(
            osp.abspath(self.dropbox_path)
        ):
            raise exc

        try:
            dbx_path = self.to_dbx_path(failing_path)
        except ValueError:
            raise exc

        unreadable_dirs_lower.add(normalize(dbx_path))
        maestral_err = os_to_maestral_error(
            exc, dbx_path=dbx_path, local_path=failing_path
        )
        if isinstance(maestral_err, SyncError):
            self._handle_sync_error(maestral_err, direction=SyncDirection.Up)
        else:
            raise maestral_err

    def _get_local_changes_while_inactive(
        self,
        retry_paths_lower: Collection[str] = (),
        unreadable_dirs_lower: set[str] | None = None,
    ) -> tuple[list[FileSystemEvent], float]:
        """
        Retrieves all local changes since the last sync by performing a full scan of the
        local folder. Changes are detected by comparing the new directory snapshot to
        our index.

        Added items: Are present in the snapshot but not in our index.
        Deleted items: Are present in our index but not in the snapshot.
        Modified items: Are present in both and either have a mtime newer than the last
        sync, had a previously recorded upload failure in ``retry_paths_lower``, or
        show changed ctime/identity with a content hash differing from our index.

        :param retry_paths_lower: Normalized Dropbox paths with persisted upload errors
            that must be retried regardless of mtime vs ``local_cursor``.
        :param unreadable_dirs_lower: Optional output set populated with normalized
            Dropbox paths of unreadable subtrees encountered during the walk.
        :returns: Tuple containing local file system events and a cursor / timestamp
            for the changes.
        """
        self.ensure_relocation_reconciled()
        changes: list[FileSystemEvent] = []
        snapshot_time = time.time()
        retry_set = set(retry_paths_lower)
        observed_unicode_norm: set[str] = set()
        if unreadable_dirs_lower is None:
            unreadable_dirs_lower = set()
        self._refresh_pending_excluded_cache()
        with self._database_access():
            hash_map: dict[
                int, tuple[int | None, int | None, int | None, int | None, str | None]
            ] = {
                int(row[0]): (
                    int(row[1]) if row[1] is not None else None,
                    int(row[2]) if row[2] is not None else None,
                    int(row[3]) if row[3] is not None else None,
                    int(row[4]) if row[4] is not None else None,
                    row[5],
                )
                for row in self._db.execute(
                    "SELECT inode, device, size, mtime_ns, ctime_ns, hash_str "
                    "FROM hash_cache"
                )
            }

        # Get modified or added items.
        for local_path, stat in walk(
            self.dropbox_path,
            self._scandir_with_ignore,
            on_error=lambda p, exc: self._record_unreadable_walk_path(
                p, exc, unreadable_dirs_lower
            ),
        ):
            if self.is_pending_excluded_deletion(self.to_dbx_path_lower(local_path)):
                continue
            observed_unicode_norm.add(normalize_unicode(local_path))
            is_dir = S_ISDIR(stat.st_mode)
            index_entry = self.get_index_entry_for_local_path(local_path)

            if index_entry:
                is_new = False
                last_sync = index_entry.last_sync or 0.0
            else:
                is_new = True
                last_sync = 0.0

            last_sync = max(last_sync, self.local_cursor)

            # Check if item was created or modified since the last sync,
            # but before we started the FileEventHandler (~snapshot_time).
            mtime_check = snapshot_time > stat.st_mtime > last_sync
            has_pending_retry = (
                bool(retry_set) and self.to_dbx_path_lower(local_path) in retry_set
            )
            replaced_content = (
                not is_new
                and not is_dir
                and not mtime_check
                and not has_pending_retry
                and index_entry is not None
                and not index_entry.is_directory
                and self._has_untracked_file_replacement(
                    local_path, stat, index_entry, hash_map=hash_map
                )
            )

            # Always upload untracked items, persisted failed uploads, and replaced files.
            is_modified = (
                mtime_check or has_pending_retry or replaced_content
            ) and not is_new

            event: FileSystemEvent
            event0: FileSystemEvent
            event1: FileSystemEvent

            if is_new:
                if is_dir:
                    event = DirCreatedEvent(local_path)
                else:
                    event = FileCreatedEvent(local_path)
                changes.append(event)

            elif is_modified:
                if is_dir and index_entry.is_directory:  # type: ignore
                    # We don't emit `DirModifiedEvent`s.
                    pass
                elif not is_dir and not index_entry.is_directory:  # type: ignore
                    event = FileModifiedEvent(local_path)
                    changes.append(event)
                elif is_dir:
                    event0 = FileDeletedEvent(local_path)
                    event1 = DirCreatedEvent(local_path)
                    changes += [event0, event1]
                elif not is_dir:
                    event0 = DirDeletedEvent(local_path)
                    event1 = FileCreatedEvent(local_path)
                    changes += [event0, event1]

        # Do not emit events for directories that proved unreadable when descended into;
        # otherwise creating an unreadable new folder would clear its permission error.
        if unreadable_dirs_lower:
            changes = [
                ev
                for ev in changes
                if self.to_dbx_path_lower(ev.src_path) not in unreadable_dirs_lower
            ]

        # Get deleted items.
        for entry in self.iter_index():
            if unreadable_dirs_lower and any(
                is_equal_or_child(entry.dbx_path_lower, unreadable)
                for unreadable in unreadable_dirs_lower
            ):
                continue
            local_path_indexed = self.to_local_path_from_cased(entry.dbx_path_cased)
            is_mignore = self._is_mignore_path(entry.dbx_path_cased, entry.is_directory)
            exists_or_unicode_equiv = (
                self._exists_with_given_casing(local_path_indexed)
                or normalize_unicode(local_path_indexed) in observed_unicode_norm
            )

            if is_mignore or not exists_or_unicode_equiv:
                if entry.is_directory:
                    event = DirDeletedEvent(local_path_indexed)
                else:
                    event = FileDeletedEvent(local_path_indexed)
                changes.append(event)

        # Ensure that the local Dropbox folder still exists before returning changes.
        # This prevents a deletion of the Dropbox folder from being incorrectly
        # processed as individual file deletions.
        self.ensure_dropbox_folder_present()

        duration = time.time() - snapshot_time
        self._logger.debug("Local indexing completed in %s sec", round(duration, 4))
        self._logger.debug("Retrieved local changes:\n%s", pf_repr(changes))

        return changes, snapshot_time

    def _exists_with_given_casing(self, local_path: str) -> bool:
        """
        On case-insensitive but case preserving file systems, a `os.path.exists`
        call will return true even if the local casing differs from the
        indexed casing. This method returns False if the display casing differs from the
        given input, even if paths refer to the same file.
        """
        if self.is_fs_case_sensitive:
            return exists(local_path)

        if not exists(local_path):
            return False

        try:
            local_path_displayed = to_existing_unnormalized_path(local_path)
            return equal_but_for_unicode_norm(local_path_displayed, local_path)
        except (FileNotFoundError, NotADirectoryError):
            return False

    def wait_for_local_changes(self, timeout: float = 40) -> bool:
        """
        Blocks until local changes are available.

        :param timeout: Maximum time in seconds to wait.
        :returns: ``True`` if changes are available, ``False`` otherwise.
        """
        self._logger.debug(
            "Waiting for local changes since cursor: %s", self.local_cursor
        )
        return self.fs_events.wait_for_event(timeout)

    def _reconcile_after_events_lost(self) -> None:
        """
        Safely reconciles local changes against the existing sync index after the
        filesystem observer reports dropped events (e.g. Linux inotify queue overflow).
        """
        self._logger.warning(
            "Local filesystem watcher dropped events; reconciling local folder against sync index."
        )
        drained = self.fs_events.drain_queued_events()
        retry_paths_lower: set[str] = set()
        for event in drained:
            paths: tuple[str | bytes, ...] = (
                (event.src_path, event.dest_path)
                if isinstance(event, FileSystemMovedEvent)
                else (event.src_path,)
            )
            for raw_path in paths:
                if not raw_path:
                    continue
                try:
                    retry_paths_lower.add(self.to_dbx_path_lower(raw_path))
                except ValueError:
                    continue

        self.upload_local_changes_while_inactive(
            extra_retry_paths_lower=retry_paths_lower
        )
        if self._is_cancelled():
            raise CancelledError("Sync cancelled")

    def upload_sync_cycle(self) -> bool:
        """
        Performs a full upload sync cycle by calling in order:

            1) :meth:`list_local_changes`
            2) :meth:`apply_local_changes`

        Handles updating the local cursor for you. If monitoring for local file events
        was interrupted, call :meth:`upload_local_changes_while_inactive` instead.

        :returns: Whether any non-empty sync work was executed in this cycle.
        """
        with self.sync_lock:
            if self.fs_events.events_lost:
                self._logger.info(SYNCING)
                self._reconcile_after_events_lost()
                return True
            did_work = False
            if self._pending_excluded_deletions:
                self._logger.info(SYNCING)
                did_work = True
                self.resume_pending_excluded_deletions()
            changes, cursor = self.list_local_changes()
            if changes:
                if not did_work:
                    self._logger.info(SYNCING)
                did_work = True
                self.apply_local_changes(changes)

                conflicts = [e for e in changes if e.status is SyncStatus.Conflict]
                self.notify_user(conflicts)

            if not self.fs_events.events_lost:
                if did_work or (
                    time.monotonic() - self._last_cursor_save_mono >= 60.0
                ):
                    self.local_cursor = cursor
                else:
                    self._local_cursor = cursor

            # Free memory early to prevent fragmentation on non-empty batches.
            del changes
            if did_work:
                self._clear_caches()
                gc.collect()

            if self._is_cancelled():
                raise CancelledError("Sync cancelled")

            return did_work

    def list_local_changes(
        self,
        delay: float = 1,
        max_batch_size: int = 1000,
        max_batch_wait: float = 10.0,
    ) -> tuple[list[SyncEvent], float]:
        """
        Returns a bounded batch of local changes with at most one entry per path.

        :param delay: Delay in sec to wait for subsequent changes before returning.
        :param max_batch_size: Maximum raw events collected in a single batch so
            continuous file churn cannot starve uploads or stall shutdown.
        :param max_batch_wait: Hard wall-clock limit in sec for collecting a single
            batch so steady chatter cannot delay uploads indefinitely.
        :returns: (list of sync times events, time_stamp)
        """
        events: list[FileSystemEvent] = []
        prev_cursor = self.local_cursor
        local_cursor = time.time()
        poll_slice = min(0.2, max(0.01, delay))
        start_mono = time.monotonic()
        hard_deadline = start_mono + max(delay, max_batch_wait)
        deadline = start_mono + delay
        hit_batch_cap = False

        # Keep collecting events until idle for `delay`, hard limit reached,
        # cancelled, or batch capped.
        while len(events) < max_batch_size:
            if self._is_cancelled():
                raise CancelledError("Sync cancelled")
            remaining = min(deadline, hard_deadline) - time.monotonic()
            if remaining <= 0:
                break
            try:
                event = self.fs_events.local_file_event_queue.get(
                    timeout=min(poll_slice, remaining)
                )
                events.append(event)
                local_cursor = time.time()
                deadline = time.monotonic() + delay
            except Empty:
                continue
        else:
            hit_batch_cap = True

        self._logger.debug("Retrieved local file events:\n%s", pf_repr(events))

        events = self._clean_local_events(events)
        sync_events = self._sync_events_from_fs_events(events)

        # Do not advance the durable local_cursor if events remain queued past the
        # batch cap OR if watcher event loss / consolidation requires reconciliation;
        # pausing before the queue drains must still detect older modifications.
        if (
            hit_batch_cap
            or self.fs_events.events_lost
            or not self.fs_events.local_file_event_queue.empty()
        ):
            local_cursor = prev_cursor

        # Free memory early to prevent fragmentation on non-empty batches.
        del events
        if sync_events:
            gc.collect()

        return sync_events, local_cursor

    def apply_local_changes(
        self, sync_events: Collection[SyncEvent]
    ) -> list[SyncEvent]:
        """
        Applies locally detected changes to the remote Dropbox. Changes which should be
        ignored (mignore or always ignored files) are skipped.

        :param sync_events: List of local file system events.
        """
        self.ensure_relocation_reconciled()
        results: list[SyncEvent] = []

        if len(sync_events) == 0:
            return results

        # Auto-reload .mignore rules live when .mignore itself changes locally.
        mignore_dbx_path = f"/{MIGNORE_FILE}"
        if any(e.dbx_path_lower == mignore_dbx_path for e in sync_events):
            self._logger.info("Reloading %s rules", MIGNORE_FILE)
            self.load_mignore_file()
            self._prune_mignored_upload_errors()

        # Sort all sync events into deleted, dir_moved and other. Discard items
        # which are excluded by mignore or the internal exclusion list. Deleted and
        # dir_moved events will never be nested (we have already combined such nested
        # events) but all other events might be. We order and apply them hierarchically.

        deleted: list[SyncEvent] = []
        dir_moved: list[SyncEvent] = []
        other: defaultdict[int, list[SyncEvent]] = defaultdict(list)

        with self.activity.batch() as track:
            for event in sync_events:
                if self.is_excluded(event.local_path) or self.is_mignore(event):
                    continue
                if (
                    self._ignore_symlinks
                    and event.symlink_target is not None
                    and not event.is_deleted
                    and not self.get_local_rev(event.dbx_path_lower)
                ):
                    continue

                if event.is_deleted:
                    deleted.append(event)
                elif event.is_directory and event.is_moved:
                    dir_moved.append(event)
                else:
                    level = event.dbx_path.count("/")
                    other[level].append(event)

                track(event)

            self._logger.debug("Filtered deleted events:\n%s", pf_repr(deleted))
            self._logger.debug("Filtered dir moved events:\n%s", pf_repr(dir_moved))
            self._logger.debug("Filtered other events:\n%s", pf_repr(other))

            # Apply deleted events first, folder moved events second.
            # Neither event type requires an actual upload.
            if deleted:
                self._logger.info("Uploading deletions...")

            # Limit the entire batch. Metadata checks, folder creation and deletions
            # can all hit Dropbox before a file transfer acquires its upload slot.
            bound_create_remote = self._bind_current_cancel(self._create_remote_entry)

            res = do_parallel(
                bound_create_remote,
                deleted,
                on_progress=lambda x, y: self._logger.info(f"Deleting {x}/{y}"),
                thread_name_prefix="maestral-upload-pool",
                max_workers=self._max_parallel_uploads,
            )
            results.extend(res)

            if dir_moved:
                self._logger.info("Moving folders...")

            for event in dir_moved:
                self._logger.info(f"Moving {event.dbx_path_from}")
                r = self._create_remote_entry(event)
                results.append(r)

            # Apply other events in parallel, processing each hierarchy level successively.
            for level in sorted(other):
                res = do_parallel(
                    bound_create_remote,
                    other[level],
                    on_progress=lambda x, y: self._logger.info(f"Syncing ↑ {x}/{y}"),
                    thread_name_prefix="maestral-upload-pool",
                    max_workers=self._max_parallel_uploads,
                )
                results.extend(res)

        self._clean_history()

        return results

    def _clean_local_events(
        self, events: Collection[FileSystemEvent]
    ) -> list[FileSystemEvent]:
        """
        Takes local file events and cleans them up as follows:

        1) Keep only a single event per path, unless the item type changed (e.g., from
           file to folder).
        2) Collapses moved and deleted events of folders with those of their children.

        The order of events will be preserved according to the first event registered
        for that path.

        :param events: Iterable of :class:`watchdog.FileSystemEvent`.
        :returns: List of :class:`watchdog.FileSystemEvent`.
        """
        # COMBINE EVENTS TO ONE EVENT PER PATH

        # Move events are difficult to combine with other event types, we split them
        # into deleted and created events and recombine them later if neither the source
        # of the destination path of has other events associated with it or is excluded
        # from sync.

        # mapping of path -> event history
        events_for_path: defaultdict[str | bytes, list[FileSystemEvent]] = defaultdict(
            list
        )

        # mapping of source deletion event -> destination creation event
        moved_from_to: dict[FileSystemEvent, FileSystemEvent] = {}
        moved_events_to_recombine: list[FileSystemEvent] = []

        # Consolidate Unicode-only renames whenever multiple events (including
        # Unicode-only move chains such as NFC -> NFD -> NFC) touch the same
        # normalized path in the same batch so splitting moves never emits spurious
        # remote deletions or rescans.
        unicode_move_targets: dict[str, str | bytes] = {}
        norm_event_counts: defaultdict[str, int] = defaultdict(int)
        for event in events:
            src_norm = normalize_unicode(os.fsdecode(event.src_path))
            norm_event_counts[src_norm] += 1
            if is_moved(event):
                dest_norm = normalize_unicode(os.fsdecode(event.dest_path))
                if equal_but_for_unicode_norm(
                    os.fsdecode(event.src_path), os.fsdecode(event.dest_path)
                ):
                    unicode_move_targets[src_norm] = event.dest_path
                else:
                    norm_event_counts[dest_norm] += 1

        if unicode_move_targets:
            collapsed_norms = {
                norm for norm in unicode_move_targets if norm_event_counts[norm] > 1
            }
            if collapsed_norms:
                rewritten_events: list[FileSystemEvent] = []
                for event in events:
                    src_norm = normalize_unicode(os.fsdecode(event.src_path))
                    if is_moved(event) and equal_but_for_unicode_norm(
                        os.fsdecode(event.src_path), os.fsdecode(event.dest_path)
                    ):
                        if src_norm in collapsed_norms:
                            continue
                        rewritten_events.append(event)
                    elif is_moved(event):
                        dest_norm = normalize_unicode(os.fsdecode(event.dest_path))
                        new_src = (
                            unicode_move_targets[src_norm]
                            if src_norm in collapsed_norms
                            else event.src_path
                        )
                        new_dest = (
                            unicode_move_targets[dest_norm]
                            if dest_norm in collapsed_norms
                            else event.dest_path
                        )
                        if new_src != event.src_path or new_dest != event.dest_path:
                            ev_cls = DirMovedEvent if event.is_directory else FileMovedEvent
                            rewritten_events.append(ev_cls(new_src, new_dest))
                        else:
                            rewritten_events.append(event)
                    elif src_norm in collapsed_norms:
                        target_path = unicode_move_targets[src_norm]
                        if target_path != event.src_path:
                            rewritten_events.append(type(event)(target_path))
                        else:
                            rewritten_events.append(event)
                    else:
                        rewritten_events.append(event)
                events = rewritten_events

        for event in events:
            if is_moved(event):
                deleted, created = split_moved_event(event)
                moved_from_to[deleted] = created

                events_for_path[deleted.src_path].append(deleted)
                events_for_path[created.src_path].append(created)
            else:
                events_for_path[event.src_path].append(event)

        # For every path, keep only a single event which represents all changes,
        # unless we deal with a type change.
        for path in list(events_for_path):
            events = events_for_path[path]

            if len(events) == 1:
                event = events[0]
                # Mark moved events if there is a single event only at the src
                # and dest paths, to be recombined later.
                if event in moved_from_to:
                    dest_path = moved_from_to[event].src_path
                    if len(events_for_path[dest_path]) == 1:
                        moved_events_to_recombine.append(event)

            else:
                # Count how often the file / folder was created vs deleted.
                # Remember if it was first created or deleted.

                n_created = 0
                n_deleted = 0

                first_created_index = -1
                first_deleted_index = -1

                for i in reversed(range(len(events))):
                    event = events[i]

                    if is_created(event):
                        n_created += 1
                        first_created_index = i

                    if is_deleted(event):
                        n_deleted += 1
                        first_deleted_index = i

                if n_created > n_deleted:  # Item was created.
                    if events[-1].is_directory:
                        events_for_path[path] = [DirCreatedEvent(path)]
                    else:
                        events_for_path[path] = [FileCreatedEvent(path)]

                elif n_created < n_deleted:  # Item was deleted.
                    if events[0].is_directory:
                        events_for_path[path] = [DirDeletedEvent(path)]
                    else:
                        events_for_path[path] = [FileDeletedEvent(path)]

                else:  # Same number of deleted and created events.
                    if n_created == 0 or first_deleted_index < first_created_index:
                        # Item was modified.
                        if events[0].is_directory and events[-1].is_directory:
                            # Both first and last events are from folders.
                            events_for_path[path] = [DirModifiedEvent(path)]
                        elif not events[0].is_directory and not events[-1].is_directory:
                            # Both first and last events are from files.
                            events_for_path[path] = [FileModifiedEvent(path)]
                        elif events[0].is_directory:
                            # Type change folder -> file.
                            events_for_path[path] = [
                                DirDeletedEvent(path),
                                FileCreatedEvent(path),
                            ]
                        elif events[-1].is_directory:
                            # Type change file -> folder.
                            events_for_path[path] = [
                                FileDeletedEvent(path),
                                DirCreatedEvent(path),
                            ]
                    else:
                        # Item was likely only temporary. We still trigger a rescan of
                        # the path because some atomic modifications may be reported as
                        # out-of-order created and deleted events on macOS.
                        del events_for_path[path]
                        self.rescan(path)

        # Recombine moved events if we have retained both sides of event during the
        # above consolidation.
        for src_event in moved_events_to_recombine:
            src_path = src_event.src_path
            dest_path = moved_from_to[src_event].src_path

            new_event: DirMovedEvent | FileMovedEvent

            if src_event.is_directory:
                new_event = DirMovedEvent(src_path, dest_path)
            else:
                new_event = FileMovedEvent(src_path, dest_path)

            # Only recombine events if neither has an excluded path: We want to
            # treat renaming from / to an excluded path as a creation / deletion,
            # respectively.
            if not self._should_split_excluded(new_event):
                del events_for_path[src_path]
                events_for_path[dest_path] = [new_event]

        # At this point, `events_for_path` will contain a single event per path or
        # exactly two events (deleted and created) in case of a type change.

        # COMBINE MOVED AND DELETED EVENTS OF FOLDERS AND THEIR CHILDREN INTO ONE EVENT

        # Avoid nested iterations over all events here, they are on the order of O(n^2)
        # which becomes costly when the user moves or deletes folder with a large number
        # of children. Benchmark: aim to stay below 1 sec for 20,000 nested events on
        # representative laptop PCs.

        # 0) Collect all moved and deleted events in sets.

        dir_moved_paths: set[tuple[str | bytes, str | bytes]] = set()
        dir_deleted_paths: set[str | bytes] = set()

        for events in events_for_path.values():
            event = events[0]
            if isinstance(event, DirMovedEvent):
                dir_moved_paths.add((event.src_path, event.dest_path))
            elif isinstance(event, DirDeletedEvent):
                dir_deleted_paths.add(event.src_path)

        # 1) Combine moved events of folders and their children into one event.

        if len(dir_moved_paths) > 0:
            child_moved_dst_paths: set[str | bytes] = set()

            # For each event, check if it is a child of a moved event discard it if yes.
            for events in events_for_path.values():
                event = events[0]
                if is_moved(event):
                    dirnames = (
                        osp.dirname(event.src_path),
                        osp.dirname(event.dest_path),
                    )
                    if dirnames in dir_moved_paths:
                        child_moved_dst_paths.add(event.dest_path)

            for path in child_moved_dst_paths:
                del events_for_path[path]

        # 2) Combine deleted events of folders and their children to one event.

        if len(dir_deleted_paths) > 0:
            child_deleted_paths: set[str | bytes] = set()

            for events in events_for_path.values():
                event = events[0]
                if is_deleted(event):
                    dirname = osp.dirname(event.src_path)
                    if dirname in dir_deleted_paths:
                        child_deleted_paths.add(event.src_path)

            for path in child_deleted_paths:
                del events_for_path[path]

        # PREPARE RETURN VALUE AND FREE MEMORY

        cleaned_events = []

        for events in events_for_path.values():
            cleaned_events.extend(events)

        # Free memory early to prevent fragmentation on large bursts.
        large_batch = len(events_for_path) >= 100
        del events_for_path
        del moved_from_to
        del moved_events_to_recombine
        del dir_moved_paths
        del dir_deleted_paths
        if large_batch:
            gc.collect()

        return cleaned_events

    def _should_split_excluded(self, event: FileMovedEvent | DirMovedEvent) -> bool:
        dbx_src_path = self.to_dbx_path(event.src_path)
        dbx_dest_path = self.to_dbx_path(event.dest_path)

        if (
            self.is_excluded(event.src_path)
            or self.is_excluded(event.dest_path)
            or self.is_excluded_by_user(normalize(dbx_src_path))
            or self.is_excluded_by_user(normalize(dbx_dest_path))
        ):
            return True

        elif len(self.mignore_rules.patterns) == 0:
            return False
        else:
            src_is_mignore = self._is_mignore_path(dbx_src_path, event.is_directory)
            dest_is_mignore = self._is_mignore_path(dbx_dest_path, event.is_directory)

            return src_is_mignore or dest_is_mignore

    def _has_indexed_sibling(self, dbx_path: str, entry: IndexEntry | None) -> bool:
        """A different spelling still occupies the indexed Dropbox path."""
        if entry is None or entry.dbx_path_cased == dbx_path:
            return False
        indexed = self.to_local_path_from_cased(entry.dbx_path_cased)
        if not self._exists_with_given_casing(indexed):
            return False
        # Different Unicode spellings may still address the same item on APFS.
        local = self.to_local_path_from_cased(dbx_path)
        return self.get_index_entry_for_local_path(local) is None

    def _handle_normalization_conflict(self, event: SyncEvent) -> bool:
        """
        Checks for other items in the same directory with a different name but the same
        normalization.

        :param event: SyncEvent for local created, modified, or moved event.
        :returns: Whether a case conflict was detected and handled.
        """
        if not (event.is_added or event.is_changed or event.is_moved):
            return False

        # Never treat the canonical indexed item itself as a colliding sibling; this
        # also preserves the fast path for ordinary edits without scanning directories.
        if self.get_index_entry_for_local_path(event.local_path) is not None:
            return False

        # A parent conflict copy may already have moved the entire subtree.
        # Ignore stale child events rather than updating the indexed sibling.
        if not exists(event.local_path):
            return self._has_indexed_sibling(
                event.dbx_path, self.get_index_entry(event.dbx_path_lower)
            )

        dirname, basename = osp.split(event.local_path)
        equivalent_paths = get_existing_equivalent_paths(basename, root=dirname)

        if len(equivalent_paths) > 1 and event.local_path in equivalent_paths:
            # We have different file names that would map to the same normalized path!
            conflict_path = next(p for p in equivalent_paths if p != event.local_path)

            # Check if we have a case conflict or a unicode conflict.
            if normalize_case(event.local_path) == normalize_case(conflict_path):
                suffix = "case conflict"
            elif normalize_unicode(event.local_path) == normalize_unicode(
                conflict_path
            ):
                suffix = "unicode conflict"
            else:
                suffix = "normalization conflict"

            local_path_cc = generate_cc_name(
                event.local_path,
                suffix=suffix,
            )

            event_cls = DirMovedEvent if isdir(event.local_path) else FileMovedEvent
            with self.fs_events.ignore(event_cls(event.local_path, local_path_cc)):
                with convert_api_errors():
                    with self._preserve_exclusions_across_move(
                        event.local_path, local_path_cc
                    ):
                        move(
                            event.local_path,
                            local_path_cc,
                            raise_error=True,
                            overwrite=False,
                        )

                self.rescan(local_path_cc)
                if (
                    event.is_moved
                    and event.local_path_from
                    and event.dbx_path_from_lower != event.dbx_path_lower
                    and not exists(event.local_path_from)
                ):
                    self.rescan(event.local_path_from)

            self._logger.info(
                'Normalization conflict: renamed "%s" to "%s"',
                event.local_path,
                local_path_cc,
            )

            return True
        else:
            return False

    def _handle_selective_sync_conflict(self, event: SyncEvent) -> bool:
        """
        Checks for items in the local directory with same path as an item which is
        excluded by selective sync. Renames items if necessary.

        :param event: SyncEvent for local created or moved event.
        :returns: Whether a selective sync conflict was detected and handled.
        """
        if not (event.is_added or event.is_moved):
            return False

        if self.is_excluded_by_user(event.dbx_path_lower):
            if self.is_pending_excluded_deletion(event.dbx_path_lower):
                # Surviving tree from an incomplete exclusion cleanup must never be
                # renamed to a selective-sync conflict copy or re-uploaded.
                return True
            local_path_cc = generate_cc_name(
                event.local_path,
                suffix="selective sync conflict",
            )

            event_cls = DirMovedEvent if isdir(event.local_path) else FileMovedEvent
            with self.fs_events.ignore(event_cls(event.local_path, local_path_cc)):
                with convert_api_errors():
                    with self._preserve_exclusions_across_move(
                        event.local_path, local_path_cc
                    ):
                        move(event.local_path, local_path_cc, raise_error=True)

                self.rescan(local_path_cc)

            self._logger.info(
                'Selective sync conflict: renamed "%s" to "%s"',
                event.local_path,
                local_path_cc,
            )
            return True
        else:
            return False

    def _create_remote_entry(self, event: SyncEvent) -> SyncEvent:
        """
        Applies a local file system event to the remote Dropbox and clears any existing
        sync errors belonging to that path. Any :exc:`maestral.exception.SyncError` will
        be caught and logged as appropriate.

        This method always uses a new copy of client and closes the network session
        afterwards.

        :param event: SyncEvent for local file event.
        :returns: SyncEvent with updated status.
        """
        if self._is_cancelled():
            raise CancelledError("Sync cancelled")

        if self.is_pending_excluded_deletion(event.dbx_path_lower):
            event.status = SyncStatus.Skipped
            self.activity.discard(event)
            return event

        self._slow_down()

        event.status = SyncStatus.Syncing
        self._thread_cancel.upload_deferred = False

        try:
            if event.is_file and (event.is_added or event.is_changed):
                status = self._on_local_file_modified(event)
            elif event.is_directory and event.is_added:
                status = self._on_local_folder_created(event)
            elif event.is_moved:
                status = self._on_local_moved(event)
            elif event.is_deleted:
                status = self._on_local_deleted(event)
            else:
                status = SyncStatus.Skipped

            event.status = status

        except SyncError as err:
            if (
                isinstance(err, InsufficientSpaceError)
                and event.is_file
                and (event.is_added or event.is_changed)
            ):
                self.pause_uploads_for_quota(err.message)
            self._handle_sync_error(err, direction=SyncDirection.Up)
            event.status = SyncStatus.Failed
        else:
            upload_deferred = bool(
                getattr(self._thread_cancel, "upload_deferred", False)
            )
            if event.is_moved and event.status in (SyncStatus.Done, SyncStatus.Conflict):
                # Remapping and rescanning of unresolved upload retries already ran
                # in _on_local_moved against the resolved remote destination.
                pass
            elif not upload_deferred:
                # Clear upload errors directionally and only when the upload actually
                # resolved the item (not on skipped moves or deferred DataChangedError).
                upload_resolved = event.status is SyncStatus.Done or (
                    event.status is SyncStatus.Skipped
                    and not event.is_moved
                    and (event.is_file or event.is_deleted)
                )
                if upload_resolved:
                    self.clear_sync_errors_from_event(event, direction=SyncDirection.Up)
                    self._pending_uploads.discard(event.dbx_path_lower)
                    if event.dbx_path_from_lower is not None:
                        self._pending_uploads.discard(event.dbx_path_from_lower)
            self.activity.discard(event)

        self._record_history(event)

        return event

    def _prepare_pending_upload_move_remap(
        self, event: SyncEvent, md_to_new: Metadata, *, conflicted: bool = False
    ) -> tuple[
        list[SyncErrorEntry], list[str], set[str], set[str], str, str, str, bool
    ]:
        """Collects unresolved upload errors and pending retries to remap across a move."""
        src_lower = event.dbx_path_from_lower
        dst_lower = md_to_new.path_lower
        dst_dbx = md_to_new.path_display
        dst_local = self.to_local_path(dst_dbx)
        if not src_lower:
            return [], [], set(), set(), dst_lower, dst_dbx, dst_local, False

        src_errors = self.sync_errors_for_path(src_lower, direction=SyncDirection.Up)
        matching_pending = [
            p for p in list(self._pending_uploads) if is_equal_or_child(p, src_lower)
        ]

        to_remove: set[str] = set()
        to_add: set[str] = set()
        if not conflicted and dst_lower != src_lower:
            for p in list(self._pending_uploads):
                if is_equal_or_child(p, dst_lower):
                    to_remove.add(p)

        if dst_lower != src_lower and matching_pending:
            for pending_path in matching_pending:
                to_remove.add(pending_path)
                if pending_path == src_lower:
                    to_add.add(dst_lower)
                elif pending_path.startswith(src_lower + "/"):
                    to_add.add(dst_lower + pending_path[len(src_lower) :])
                else:
                    to_add.add(pending_path)

        should_clear_dst_errors = not conflicted and dst_lower != src_lower
        return (
            src_errors,
            matching_pending,
            to_remove,
            to_add,
            dst_lower,
            dst_dbx,
            dst_local,
            should_clear_dst_errors,
        )

    def _apply_pending_error_remap_in_tx(
        self,
        event: SyncEvent,
        src_errors: list[SyncErrorEntry],
        dst_lower: str,
        dst_dbx: str,
        dst_local: str,
        *,
        clear_dst_errors: bool,
    ) -> None:
        """Remaps upload error rows inside the caller's active database transaction."""
        src_lower = event.dbx_path_from_lower
        if not src_lower:
            return

        if clear_dst_errors:
            self.clear_sync_errors_for_path(
                dst_lower, recursive=True, direction=SyncDirection.Up
            )

        if not src_errors:
            return

        def _rewrite_path(path: str, old_prefix: str, new_prefix: str) -> str:
            if path == old_prefix:
                return new_prefix
            if path.startswith(old_prefix + "/"):
                return new_prefix + path[len(old_prefix) :]
            return path

        for err_entry in src_errors:
            self._sync_errors_table.delete_primary_key(err_entry.error_key)
            new_lower = _rewrite_path(err_entry.dbx_path_lower, src_lower, dst_lower)
            new_dbx = _rewrite_path(
                err_entry.dbx_path,
                event.dbx_path_from or src_lower,
                dst_dbx,
            )
            new_local = _rewrite_path(
                err_entry.local_path,
                event.local_path_from or "",
                dst_local,
            )
            self._sync_errors_table.update(
                SyncErrorEntry(
                    dbx_path=new_dbx,
                    dbx_path_lower=new_lower,
                    dbx_path_from=err_entry.dbx_path_from,
                    dbx_path_from_lower=err_entry.dbx_path_from_lower,
                    local_path=new_local,
                    local_path_from=err_entry.local_path_from,
                    direction=err_entry.direction,
                    title=err_entry.title,
                    message=err_entry.message,
                    type=err_entry.type,
                )
            )

    @staticmethod
    def _wait_for_creation(
        local_path: str,
        cancel_event: Event | None = None,
        timeout: float = 10.0,
    ) -> None:
        """
        Wait for a file at a path to stabilize in size, bounded by ``timeout`` and
        interruptible via ``cancel_event``.

        :param local_path: Absolute path to file on drive.
        :param cancel_event: Optional event signalling sync cancellation.
        :param timeout: Maximum seconds to wait for a continually growing file.
        """
        deadline = time.monotonic() + timeout
        try:
            while time.monotonic() < deadline:
                if cancel_event is not None and cancel_event.is_set():
                    raise CancelledError("Sync cancelled")
                size1 = getsize(local_path)
                wait_slice = min(0.2, max(0.0, deadline - time.monotonic()))
                if cancel_event is not None:
                    if cancel_event.wait(wait_slice):
                        raise CancelledError("Sync cancelled")
                else:
                    time.sleep(wait_slice)
                size2 = getsize(local_path)
                if size1 == size2:
                    return
        except OSError:
            return

    def _on_local_moved(self, event: SyncEvent) -> SyncStatus:
        """
        Call when a local item is moved.

        Keep in mind that we may be moving a whole tree of items. But its better deal
        with the complexity than to delete and re-uploading everything. Thankfully, in
        case of directories, we always process the top-level first. Trying to move the
        children will then be delegated to `on_create` (because the old item no longer
        lives on Dropbox) and that won't upload anything because file contents have
        remained the same.

        :param event: SyncEvent for local moved event.
        :returns: Metadata for created remote item at destination.
        :raises MaestralApiError: For any issues when syncing the item.
        """
        check_change_type(event, {ChangeType.Moved})
        check_encoding(event.local_path)

        if event.local_path_from == self.dropbox_path:
            self.ensure_dropbox_folder_present()

        if self._handle_selective_sync_conflict(event):
            return SyncStatus.Skipped
        if self._handle_normalization_conflict(event):
            return SyncStatus.Skipped

        dbx_path_from = cast(str, event.dbx_path_from)
        local_path_from = cast(str, event.local_path_from)

        # Ignore changes in unicode normalization only. This avoids deleting and
        # recreating files on Dropbox which always normalizes to composed (NFC).
        if equal_but_for_unicode_norm(local_path_from, event.local_path):
            self._logger.debug(
                "Ignoring rename in unicode norm only: %s -> %s",
                local_path_from.encode(),
                event.local_path.encode(),
            )
            return SyncStatus.Skipped

        assert event.dbx_path_from_lower is not None

        # A newly created sibling can be renamed before its creation is
        # processed. Moving its shared Dropbox key would move the original.
        source = self.get_index_entry(event.dbx_path_from_lower)
        if self._has_indexed_sibling(dbx_path_from, source):
            self.rescan(event.local_path)
            return SyncStatus.Skipped

        # Journal destination retry intent BEFORE destructive remote operations
        # (including upload-error-only sources) so a mid-move state-save or SQLite
        # commit failure over an indexed destination never loses the forced retry.
        pre_src_errors = self.sync_errors_for_path(
            event.dbx_path_from_lower, direction=SyncDirection.Up
        )
        pre_matching_pending = [
            p
            for p in list(self._pending_uploads)
            if is_equal_or_child(p, event.dbx_path_from_lower)
        ]
        pre_journal_paths: set[str] = set()
        if pre_src_errors or pre_matching_pending:
            src_prefix = event.dbx_path_from_lower
            dst_prefix = event.dbx_path_lower
            for p in {e.dbx_path_lower for e in pre_src_errors} | set(
                pre_matching_pending
            ):
                if p == src_prefix:
                    pre_journal_paths.add(dst_prefix)
                elif p.startswith(src_prefix + "/"):
                    pre_journal_paths.add(dst_prefix + p[len(src_prefix) :])
                else:
                    pre_journal_paths.add(p)
            if pre_journal_paths:
                self._pending_uploads.update(pre_journal_paths)

        # If a distinct file at the destination should be replaced, remove it first,
        # but only if its rev matches the rev of the local overwritten file.
        # Never delete when source and destination share the same normalized key
        # (case-only rename like `Doc -> doc`), as that would delete the source itself.
        if event.dbx_path_from_lower != event.dbx_path_lower:
            local_entry = self.get_index_entry(event.dbx_path_lower)

            if local_entry and local_entry.is_file:
                if self._is_cancelled():
                    raise CancelledError("Sync cancelled")
                try:
                    self.client.remove(
                        local_entry.dbx_path_lower, parent_rev=local_entry.rev
                    )
                except (NotFoundError, FileConflictError):
                    pass
                else:
                    self._logger.debug(
                        'Replacing existing file "%s" by move',
                        local_entry.dbx_path_lower,
                    )

        if self._is_cancelled():
            raise CancelledError("Sync cancelled")

        # Perform the move.
        try:
            md_to_new = self.client.move(dbx_path_from, event.dbx_path, autorename=True)
        except NotFoundError:
            # If not on Dropbox, e.g., because its old name was invalid,
            # create it instead of moving it.
            self._logger.debug(
                'Could not move "%s" -> "%s" on Dropbox, source does not exists. '
                'Creating "%s" instead',
                event.dbx_path_from,
                event.dbx_path,
                event.dbx_path,
            )

            self.rescan(event.local_path)
            return SyncStatus.Skipped

        # Fetch all replacement subtree metadata BEFORE any local rename or index
        # mutation so a listing failure leaves the existing index subtree untouched.
        descendants: list[Metadata] = []
        if isinstance(md_to_new, FolderMetadata):
            descendants = self.client.list_folder(
                md_to_new.path_lower, recursive=True
            ).entries

        conflicted = self._handle_upload_conflict(
            md_to_new, event, remove_from_index=False
        )
        if conflicted:
            status = SyncStatus.Conflict
        else:
            status = SyncStatus.Done
            self._logger.debug(
                'Moved "%s" to "%s" on Dropbox', dbx_path_from, event.dbx_path
            )

        (
            src_errors,
            matching_pending,
            pending_to_remove,
            pending_to_add,
            dst_lower,
            dst_dbx,
            dst_local,
            clear_dst_errors,
        ) = self._prepare_pending_upload_move_remap(
            event, md_to_new, conflicted=conflicted
        )

        # Ensure the final resolved destination retry paths (including autorename
        # conflicts and error-only retries) are durably persisted BEFORE SQLite commit,
        # without removing source recovery entries until after SQLite commits.
        durable_dst_retries: set[str] = set(pending_to_add)
        if src_errors:
            src_prefix = event.dbx_path_from_lower
            for err_entry in src_errors:
                ep = err_entry.dbx_path_lower
                if ep == src_prefix:
                    durable_dst_retries.add(dst_lower)
                elif ep.startswith(src_prefix + "/"):
                    durable_dst_retries.add(dst_lower + ep[len(src_prefix) :])
                else:
                    durable_dst_retries.add(ep)
        if durable_dst_retries:
            self._pending_uploads.update(durable_dst_retries)

        # Prepare all index entries (casing + hash verification) OUTSIDE _db_lock so
        # moving large folders never blocks concurrent status/UI database reads.
        known_cased_dirs: dict[str, str] = {}
        prepared_entries: list[
            tuple[IndexEntry, tuple[str, os.stat_result] | None]
        ] = []
        removed_descendants: list[str] = []

        if isinstance(md_to_new, (FileMetadata, FolderMetadata)):
            prepared_entries.append(
                self._prepare_index_entry_from_metadata(
                    md_to_new,
                    known_cased_dirs=known_cased_dirs,
                    use_hash_cache=True,
                )
            )
        elif isinstance(md_to_new, DeletedMetadata):
            removed_descendants.append(md_to_new.path_lower)
        else:
            raise RuntimeError(f"Unknown metadata type: {md_to_new}")

        for desc in sorted(descendants, key=lambda d: d.path_lower.count("/")):
            if isinstance(desc, DeletedMetadata):
                removed_descendants.append(desc.path_lower)
            elif isinstance(desc, (FileMetadata, FolderMetadata)):
                prepared_entries.append(
                    self._prepare_index_entry_from_metadata(
                        desc,
                        known_cased_dirs=known_cased_dirs,
                        use_hash_cache=True,
                    )
                )
            else:
                raise RuntimeError(f"Unknown metadata type: {desc}")

        with self._database_access():
            with self._db.transaction():
                self.remove_node_from_index(event.dbx_path_from_lower)
                if conflicted:
                    self.remove_node_from_index(event.dbx_path_lower)
                for rem_path in removed_descendants:
                    self.remove_node_from_index(rem_path)
                for entry, verified_hash_stat in prepared_entries:
                    self._write_prepared_index_entry(entry, verified_hash_stat)
                self._apply_pending_error_remap_in_tx(
                    event,
                    src_errors,
                    dst_lower,
                    dst_dbx,
                    dst_local,
                    clear_dst_errors=clear_dst_errors,
                )

        # Only prune superseded source/overwritten/pre-journal pending entries AFTER
        # both remote move and SQLite transaction have committed.
        cleanup_remove = set(pending_to_remove)
        if conflicted and pre_journal_paths:
            cleanup_remove |= pre_journal_paths - durable_dst_retries
        cleanup_remove -= durable_dst_retries
        if cleanup_remove or durable_dst_retries:
            self._pending_uploads.replace(cleanup_remove, durable_dst_retries)

        if (src_errors or matching_pending) and exists(dst_local):
            self.rescan(dst_local)

        return status

    def _update_index_recursive(self, md: Metadata) -> None:
        descendants: list[Metadata] = []
        if isinstance(md, FolderMetadata):
            descendants = self.client.list_folder(md.path_lower, recursive=True).entries

        known_cased_dirs: dict[str, str] = {}
        prepared: list[tuple[IndexEntry, tuple[str, os.stat_result] | None]] = []
        removed: list[str] = []

        items = [md] + sorted(descendants, key=lambda d: d.path_lower.count("/"))
        for item in items:
            if isinstance(item, DeletedMetadata):
                removed.append(item.path_lower)
            elif isinstance(item, (FileMetadata, FolderMetadata)):
                prepared.append(
                    self._prepare_index_entry_from_metadata(
                        item,
                        known_cased_dirs=known_cased_dirs,
                        use_hash_cache=True,
                    )
                )
            else:
                raise RuntimeError(f"Unknown metadata type: {item}")

        with self._database_access():
            with self._db.transaction():
                for rem_path in removed:
                    self.remove_node_from_index(rem_path)
                for entry, verified_hash_stat in prepared:
                    self._write_prepared_index_entry(entry, verified_hash_stat)

    def _on_local_file_modified(self, event: SyncEvent) -> SyncStatus:
        """
        Call when a local file is created or modified.

        :param event: SyncEvent corresponding to local created event.
        :returns: Metadata for created item or None if no remote item is created.
        :raises MaestralApiError: For any issues when syncing the item.
        :raises ValueError: If the ChangeType is not Added or Modified.
        """
        check_change_type(event, {ChangeType.Added, ChangeType.Modified})
        check_encoding(event.local_path)

        if self._handle_selective_sync_conflict(event):
            return SyncStatus.Conflict
        if self._handle_normalization_conflict(event):
            return SyncStatus.Conflict

        if self.upload_quota_paused:
            with self._quota_lock:
                quota_msg = self._upload_quota_message
            raise InsufficientSpaceError(
                "Could not upload file",
                quota_msg,
                dbx_path=event.dbx_path,
                local_path=event.local_path,
            )

        self._wait_for_creation(
            event.local_path, cancel_event=self._active_cancel_event()
        )

        # Check if item already exists with identical content.
        if not self._check_requires_upload(event):
            return SyncStatus.Skipped

        local_entry = self.get_index_entry(event.dbx_path_lower)
        local_rev: str | None = None

        if not local_entry:
            # File is new to us, let Dropbox rename it if something is in the way.
            mode = WriteMode.Add
            event.change_type = ChangeType.Added
        elif local_entry.is_directory:
            # Try to overwrite the destination, this will fail...
            mode = WriteMode.Overwrite
        else:
            # File has been modified, update remote if matching rev,
            # create conflict otherwise.
            mode = WriteMode.Update
            event.change_type = ChangeType.Modified
            local_rev = local_entry.rev

        try:
            with self._parallel_up_semaphore:
                md_new = self.client.upload(
                    event.local_path,
                    event.dbx_path,
                    autorename=True,
                    write_mode=mode,
                    update_rev=local_rev,
                    sync_event=event,
                )
        except (NotFoundError, NotAFolderError, IsAFolderError):
            # Note: NotAFolderError can be raised when a parent in the local path
            # refers to a file instead of a folder.
            self._logger.debug(
                'Could not upload "%s": the file does not exist', event.local_path
            )
            return SyncStatus.Skipped
        except DataChangedError:
            self._logger.debug(
                'Could not upload "%s": the file was modified during upload',
                event.local_path,
            )
            self._pending_uploads.add(event.dbx_path_lower)
            self.rescan(event.local_path)
            self._thread_cancel.upload_deferred = True
            return SyncStatus.Skipped

        if self._handle_upload_conflict(md_new, event):
            status = SyncStatus.Conflict
        else:
            status = SyncStatus.Done
            if event.change_type is ChangeType.Added:
                self._logger.debug('Created "%s" on Dropbox', event.dbx_path)
            else:
                self._logger.debug('Uploaded modified "%s" to Dropbox', event.dbx_path)

        self.update_index_from_dbx_metadata(md_new)

        return status

    def _on_local_folder_created(self, event: SyncEvent) -> SyncStatus:
        """
        Call when a local folder is created.

        :param event: SyncEvent corresponding to local created event.
        :returns: Metadata for created item or None if no remote item is created.
        :raises MaestralApiError: For any issues when syncing the item.
        """
        check_change_type(event, {ChangeType.Added})
        check_encoding(event.local_path)

        if self._handle_selective_sync_conflict(event):
            return SyncStatus.Conflict
        if self._handle_normalization_conflict(event):
            return SyncStatus.Conflict

        self._wait_for_creation(
            event.local_path, cancel_event=self._active_cancel_event()
        )

        try:
            if self.client.is_team_space and event.dbx_path.count("/") == 1:
                md_new = self.client.share_dir(event.dbx_path)

                if not md_new:
                    # Do not delete the local directory when share_dir() cannot confirm
                    # metadata — it may contain unsynced local children. Treat as a
                    # retryable sync error instead.
                    raise SyncError(
                        "Could not confirm shared folder creation",
                        f'Dropbox did not return metadata for "{event.dbx_path}". '
                        "Local folder was preserved and will be retried.",
                        dbx_path=event.dbx_path,
                        local_path=event.local_path,
                    )
            else:
                md_new = self.client.make_dir(event.dbx_path)
        except FolderConflictError:
            self._logger.debug(
                'No conflict for "%s": the folder already exists', event.local_path
            )
            try:
                md = self.client.get_metadata(event.dbx_path)
                if isinstance(md, FolderMetadata):
                    self.update_index_from_dbx_metadata(md)
            except NotFoundError:
                pass

            return SyncStatus.Skipped
        except FileConflictError:
            md_new = self.client.make_dir(event.dbx_path, autorename=True)

        if self._handle_upload_conflict(md_new, event):
            status = SyncStatus.Conflict
        else:
            status = SyncStatus.Done
            self._logger.debug('Created "%s" on Dropbox', event.dbx_path)

        self.update_index_from_dbx_metadata(md_new)

        return status

    def _on_local_deleted(self, event: SyncEvent) -> SyncStatus:
        """
        Call when a local item is deleted. We try not to delete remote items which have
        been modified since the last sync.

        :param event: SyncEvent for local deletion.
        :returns: Metadata for deleted item or None if no remote item is deleted.
        :raises MaestralApiError: For any issues when syncing the item.
        """
        check_change_type(event, {ChangeType.Removed})
        try:
            check_encoding(event.local_path)
        except PathError:
            # Don't raise an error here because the file cannot exist on the server.
            self._logger.debug(
                'Could not delete "%s": the item does not exist on Dropbox',
                event.dbx_path,
            )
            return SyncStatus.Skipped

        # We intercept any attempts to delete the home folder here instead of waiting
        # for an error from the Dropbox API. This allows us to provide a better error
        # message.

        home_path = self._state.get("account", "home_path")

        if event.dbx_path == home_path:
            raise SyncError(
                title="Could not delete item",
                message="Cannot delete the user's home folder",
                dbx_path=event.dbx_path,
                local_path=event.local_path,
            )

        if event.local_path == self.dropbox_path:
            self.ensure_dropbox_folder_present()

        if self.is_excluded_by_user(event.dbx_path_lower):
            self._logger.debug(
                'Not deleting "%s": is excluded by selective sync', event.dbx_path
            )
            return SyncStatus.Skipped

        index_entry = self.get_index_entry(event.dbx_path_lower)
        if index_entry is None:
            # Never propagate an unindexed deletion event to Dropbox; it may stem from
            # a transient, ignored, or never-synced local artifact.
            self._logger.debug(
                'Skipping deletion of unindexed local path "%s"', event.dbx_path
            )
            return SyncStatus.Skipped

        if self._has_indexed_sibling(event.dbx_path, index_entry):
            # Deleting an unindexed colliding sibling must never delete the surviving
            # indexed item on Dropbox or clear its pending upload state.
            self._logger.debug(
                'Skipping deletion of colliding sibling "%s": indexed item "%s" still exists',
                event.dbx_path,
                index_entry.dbx_path_cased,
            )
            self._thread_cancel.upload_deferred = True
            return SyncStatus.Skipped

        local_rev = index_entry.rev

        md = self.client.get_metadata(event.dbx_path, include_deleted=True)

        if not md or isinstance(md, DeletedMetadata):
            self._logger.debug(
                'Could not delete "%s": the item does not exist on Dropbox',
                event.dbx_path,
            )
            self.remove_node_from_index(event.dbx_path_lower)
            return SyncStatus.Skipped

        # Verify remote item identity matches our indexed item before deleting, so a
        # replacement file or folder created remotely at the same path is never lost.
        if (
            isinstance(md, (FileMetadata, FolderMetadata))
            and index_entry.dbx_id
            and md.id
            and md.id != index_entry.dbx_id
        ):
            self._logger.debug(
                'Skipping deletion of "%s": remote Dropbox ID %s differs from indexed %s',
                event.dbx_path,
                md.id,
                index_entry.dbx_id,
            )
            self.remove_node_from_index(event.dbx_path_lower)
            return SyncStatus.Skipped

        if (event.is_directory or index_entry.is_directory) and isinstance(
            md, FileMetadata
        ):
            self._logger.debug(
                'Expected folder at "%s" but found a file instead; skipping deletion',
                md.path_display,
            )
            self.remove_node_from_index(event.dbx_path_lower)
            return SyncStatus.Skipped

        if (event.is_file or index_entry.is_file) and isinstance(md, FolderMetadata):
            # Don't delete a remote folder if we were expecting a file.
            self._logger.debug(
                'Skipping deletion: expected file at "%s" but found a '
                "folder instead",
                md.path_display,
            )
            # Mark local file as untracked.
            self.remove_node_from_index(event.dbx_path_lower)

            return SyncStatus.Skipped

        if event.is_directory and isinstance(md, FolderMetadata):
            # Dropbox's parent_rev precondition does not apply to folders; inspect all
            # remote descendants (including non-downloadable cloud docs) so newer,
            # replacement, or remote-only content is not destroyed.
            try:
                for page in self.client.list_folder_iterator(
                    event.dbx_path,
                    recursive=True,
                    include_non_downloadable_files=True,
                ):
                    if self._is_cancelled():
                        raise CancelledError("Sync cancelled")
                    for child in page.entries:
                        if child.path_lower == event.dbx_path_lower:
                            continue
                        if isinstance(child, DeletedMetadata):
                            continue
                        child_entry = self.get_index_entry(child.path_lower)
                        if child_entry is None:
                            self._logger.debug(
                                'Skipping folder deletion "%s": unindexed or '
                                'remote-only descendant "%s"',
                                event.dbx_path,
                                child.path_display,
                            )
                            self.remove_node_from_index(event.dbx_path_lower)
                            return SyncStatus.Skipped
                        if isinstance(child, FileMetadata) and (
                            not child_entry.is_file
                            or child_entry.rev != child.rev
                            or (
                                bool(child_entry.dbx_id)
                                and bool(child.id)
                                and child_entry.dbx_id != child.id
                            )
                        ):
                            self._logger.debug(
                                'Skipping folder deletion "%s": remote file "%s" '
                                "changed or replaced since last sync",
                                event.dbx_path,
                                child.path_display,
                            )
                            self.remove_node_from_index(event.dbx_path_lower)
                            return SyncStatus.Skipped
                        if isinstance(child, FolderMetadata) and (
                            not child_entry.is_directory
                            or (
                                bool(child_entry.dbx_id)
                                and bool(child.id)
                                and child_entry.dbx_id != child.id
                            )
                        ):
                            self._logger.debug(
                                'Skipping folder deletion "%s": remote folder "%s" '
                                "changed or replaced since last sync",
                                event.dbx_path,
                                child.path_display,
                            )
                            self.remove_node_from_index(event.dbx_path_lower)
                            return SyncStatus.Skipped
            except NotFoundError:
                self.remove_node_from_index(event.dbx_path_lower)
                return SyncStatus.Skipped

        if self._is_cancelled():
            raise CancelledError("Sync cancelled")

        try:
            # Will only perform delete if Dropbox remote rev matches `local_rev`.
            self.client.remove(
                event.dbx_path,
                parent_rev=local_rev if (event.is_file and local_rev != "folder") else None,
            )
            status = SyncStatus.Done
        except NotFoundError:
            self._logger.debug(
                'Could not delete "%s": the item no longer exists on Dropbox',
                event.dbx_path,
            )
            status = SyncStatus.Skipped
        except PathError:
            self._logger.debug(
                'Could not delete "%s": the item has been changed since last sync',
                event.dbx_path,
            )
            status = SyncStatus.Skipped

        # Remove revision metadata.
        self.remove_node_from_index(event.dbx_path_lower)

        return status

    def _handle_upload_conflict(
        self, md_new: Metadata, event: SyncEvent, *, remove_from_index: bool = True
    ) -> bool:
        """
        If a conflicting copy was created by Dropbox during the upload, we mirror the
        remote changes locally. This method can only be used for added, changed and
        moved events.

        :param md_new: Metadata of item after upload.
        :param event: Original upload sync event which triggered the upload.
        :returns: Whether a conflicting copy was created.
        """
        if event.is_deleted:
            raise ValueError("Cannot process deleted event.")

        if self.is_fs_case_sensitive:
            # Compare un-normalized file names. This ensures that we mirror locally any
            # unicode or case normalization performed by Dropbox servers.
            if md_new.name == osp.basename(event.local_path):
                # No conflicting copy was created.
                return False
        else:
            # Compare normalized paths. Mirroring any normalization changes locally is
            # not required on normalising file systems.
            if md_new.path_lower == event.dbx_path_lower:
                # No conflicting copy was created.
                return False

        # Get new local path corresponding to created entry.
        local_path_cc = self.to_local_path(md_new.path_display)

        # Move the local item.
        event_cls = DirMovedEvent if isdir(event.local_path) else FileMovedEvent
        with self.fs_events.ignore(event_cls(event.local_path, local_path_cc)):
            with convert_api_errors():
                with self._preserve_exclusions_across_move(
                    event.local_path, local_path_cc
                ):
                    move(event.local_path, local_path_cc, raise_error=True)

        # Delete entry of old path unless caller handles it inside a transaction.
        if remove_from_index:
            self.remove_node_from_index(event.dbx_path_lower)
        self._logger.debug(
            'Upload conflict: renamed "%s" to "%s"',
            event.dbx_path,
            md_new.path_display,
        )

        return True

    def _check_requires_upload(self, event: SyncEvent) -> bool:
        """
        Checks if a local file needs to be uploaded. This is determined by checking for
        equal file contents. If no upload is required, the local index is updated with
        the remote metadata. Note that conflict resolution in case of different content
        will be handled by the server.

        :param event: Local sync event of a file creation or modification.
        :return: Whether the remote item has the same content as the local sync event.
        """
        if not (event.is_file and (event.is_changed or event.is_added)):
            raise ValueError("Can only be called with added or modified files")

        md_old = self.client.get_metadata(event.dbx_path)

        if isinstance(md_old, FileMetadata):
            if (
                event.content_hash == md_old.content_hash
                and event.symlink_target == md_old.symlink_target
            ):
                # Re-verify directly from disk bytes before skipping an upload and
                # clearing any retry protection (defeats same-jiffy mtime-restored
                # in-place edits where cached metadata could appear unchanged).
                if exists(event.local_path):
                    fresh_hash = self.get_local_hash(
                        event.local_path, ignore_cache=True
                    )
                    fresh_symlink = get_symlink_target(event.local_path)
                    if (
                        fresh_hash != md_old.content_hash
                        or fresh_symlink != md_old.symlink_target
                    ):
                        if fresh_hash is not None:
                            event.content_hash = fresh_hash
                        return True
                # File contents are identical, do not upload.
                change_type = "Modification" if event.is_changed else "Creation"
                self._logger.debug(
                    '%s of "%s" detected but file content is the same as on Dropbox',
                    change_type,
                    event.dbx_path,
                )
                self.update_index_from_dbx_metadata(md_old)
                return False
            else:
                return True

        return True

    # ==== Download sync ===============================================================

    def get_remote_item(self, dbx_path: str) -> bool:
        """
        Downloads a remote file or folder and updates its local rev. If the remote item
        does not exist, any corresponding local items will be deleted. If ``dbx_path``
        refers to a folder, the download will be handled by :meth:`_get_remote_folder`.
        If it refers to a single file, the download will be performed by
        :meth:`_create_local_entry`.

        This method can be used to fetch individual items outside the regular sync
        cycle, for instance when including a previously excluded file or folder.

        :param dbx_path: Path relative to Dropbox folder.
        :returns: Whether download was successful.
        """
        self._logger.info(f"Syncing ↓ {dbx_path}")

        with self.sync_lock:
            md = self.client.get_metadata(dbx_path, include_deleted=True)

            dbx_path_lower = normalize(dbx_path)

            if md is None:
                # Create a fake deleted event.
                index_entry = self.get_index_entry(dbx_path_lower)
                cased_path = index_entry.dbx_path_cased if index_entry else dbx_path

                md = DeletedMetadata(
                    name=osp.basename(dbx_path),
                    path_lower=dbx_path_lower,
                    path_display=cased_path,
                )

            event = SyncEvent.from_metadata(md, self)

            if event.is_directory:
                success = self._get_remote_folder(dbx_path)
            else:
                with self.activity.batch() as track:
                    track(event)
                    e = self._create_local_entry(event)
                success = e.status in (SyncStatus.Done, SyncStatus.Skipped)

            self._clear_caches()

            return success

    def _get_remote_folder(self, dbx_path: str) -> bool:
        """
        Gets all files/folders from a Dropbox folder and writes them to the local folder
        :attr:`dropbox_path`.

        :param dbx_path: Path relative to Dropbox folder.
        :returns: Whether download was successful.
        """
        with self.sync_lock:
            success = True
            try:
                idx = 0

                # Iterate over index and download results.
                list_iter = self.client.list_folder_iterator(dbx_path, recursive=True)

                for res in list_iter:
                    idx += len(res.entries)

                    if idx > 0:
                        self._logger.info(f"Indexing {idx}...")

                    res.entries.sort(key=lambda x: x.path_lower.count("/"))

                    # Convert metadata to sync_events.
                    sync_events = [
                        SyncEvent.from_metadata(md, self) for md in res.entries
                    ]
                    download_res = self.apply_remote_changes(sync_events)

                    success = all(
                        e.status in (SyncStatus.Done, SyncStatus.Skipped)
                        for e in download_res
                    )

                    if self._is_cancelled():
                        raise CancelledError("Sync cancelled")

            except SyncError as e:
                self._handle_sync_error(e, direction=SyncDirection.Down)
                return False

            return success

    def wait_for_remote_changes(
        self,
        last_cursor: str,
        timeout: int = 40,
    ) -> bool:
        """
        Blocks until changes to the remote Dropbox are available.

        :param last_cursor: Cursor form last sync.
        :param timeout: Timeout in seconds before returning even if there are no
            changes. Dropbox adds random jitter of up to 90 sec to this value.
        :returns: ``True`` if changes are available, ``False`` otherwise.
        """
        self._logger.debug("Waiting for remote changes since cursor:\n%s", last_cursor)
        has_changes = self.client.wait_for_remote_changes(last_cursor, timeout=timeout)

        # Wait for 2 sec. This delay is typically only necessary folders are shared /
        # un-shared with other Dropbox accounts.
        time.sleep(2)

        self._logger.debug("Detected remote changes: %s", has_changes)
        return has_changes

    def download_sync_cycle(self) -> None:
        """
        Performs a full download sync cycle by calling in order:

            1) :meth:`list_remote_changes_iterator`
            2) :meth:`apply_remote_changes`

        Handles updating the remote cursor and resuming interrupted syncs for you.
        Calling this method will perform a full indexing if this is the first download.
        """
        with self.sync_lock:
            if self.remote_cursor == "":
                self._state.set_many(
                    [
                        ("sync", "last_reindex", time.time()),
                        ("sync", "did_finish_indexing", False),
                        ("sync", "indexing_counter", 0),
                    ]
                )

            idx = self._state.get("sync", "indexing_counter")
            is_indexing = not self._state.get("sync", "did_finish_indexing")

            if is_indexing and idx == 0:
                self._logger.info("Indexing remote Dropbox")
            elif is_indexing:
                self._logger.info("Resuming indexing")
            else:
                self._logger.info("Fetching remote changes")

            changes_iter = self.list_remote_changes_iterator(self.remote_cursor)

            # Download changes in chunks to reduce memory usage.
            for changes, cursor in changes_iter:
                idx += len(changes)

                if idx > 0:
                    self._logger.info(f"Indexing {idx}...")

                downloaded = self.apply_remote_changes(changes)

                # Save (incremental) remote cursor in a single state write.
                if is_indexing:
                    self._state.set_many(
                        [("sync", "cursor", cursor), ("sync", "indexing_counter", idx)]
                    )
                else:
                    self._state.set_many(
                        [("sync", "cursor", cursor)], skip_if_unchanged=True
                    )

                # Send desktop notifications when not indexing.
                if not is_indexing:
                    self.notify_user(downloaded)

                if self._is_cancelled():
                    raise CancelledError("Sync cancelled")

                # Free memory early to prevent fragmentation.
                del changes
                del downloaded
                gc.collect()

            self._state.set_many(
                [
                    ("sync", "did_finish_indexing", True),
                    ("sync", "indexing_counter", 0),
                ],
                skip_if_unchanged=True,
            )

            if idx > 0:
                self._logger.info(IDLE)

            self._clear_caches()

    def list_remote_changes_iterator(
        self, last_cursor: str
    ) -> Iterator[tuple[list[SyncEvent], str]]:
        """
        Get remote changes since the last download sync, as specified by
        ``last_cursor``. If the ``last_cursor`` is from paginating through a previous
        set of changes, continue where we left off. If ``last_cursor`` is an empty
        string, perform a full indexing of the Dropbox folder.

        :param last_cursor: Cursor from last download sync.
        :returns: Iterator yielding tuples with remote changes and corresponding cursor.
        """
        if last_cursor == "":
            # We are starting from the beginning, do a full indexing.
            changes_iter = self.client.list_folder_iterator("/", recursive=True)
        else:
            # Pick up where we left off. This may be an interrupted indexing /
            # pagination through changes or a completely new set of changes.
            self._logger.debug("Fetching remote changes since cursor: %s", last_cursor)
            changes_iter = self.client.list_remote_changes_iterator(last_cursor)

        for changes in changes_iter:
            changes = self._clean_remote_changes(changes)
            changes.entries.sort(key=lambda x: x.path_lower.count("/"))

            self._logger.debug("Remote changes:\n%s", pf_repr(changes.entries))

            sync_events = [SyncEvent.from_metadata(md, self) for md in changes.entries]

            self._logger.debug("Converted remote changes to SyncEvents")

            yield sync_events, changes.cursor

    def apply_remote_changes(
        self, sync_events: Collection[SyncEvent]
    ) -> list[SyncEvent]:
        """
        Applies remote changes to local folder. Call this on the result of
        :meth:`list_remote_changes`. The saved cursor is updated after a set of changes
        has been successfully applied. Entries in the local index are created after
        successful completion.

        :param sync_events: List of remote changes.
        :returns: List of changes that were made to local files and bool indicating if
            all download syncs were successful.
        """
        self.ensure_relocation_reconciled()
        results: list[SyncEvent] = []

        if len(sync_events) == 0:
            return results

        # Sort changes into folders, files and deleted items. Discard excluded items
        # and remove and deleted items from our excluded list.
        # Sort according to path hierarchy:
        # - Do not create sub-folder / file before parent exists.
        # - Delete parents before deleting children to save some work.

        files: list[SyncEvent] = []
        folders: defaultdict[int, list[SyncEvent]] = defaultdict(list)
        deleted: defaultdict[int, list[SyncEvent]] = defaultdict(list)

        new_excluded = self.excluded_items

        with self.activity.batch() as track:
            for event in sync_events:
                is_excluded = self.is_excluded_by_user(
                    event.dbx_path_lower
                ) or self.is_excluded(event.dbx_path)

                if is_excluded:
                    if event.is_deleted:
                        # Remove deleted item and its children from the excluded list,
                        # except paths covered by active exclusion cleanup or
                        # preserve_local protection so remote deletions never restore
                        # staged private trees or silently un-exclude local siblings.
                        new_excluded = {
                            path
                            for path in new_excluded
                            if not is_equal_or_child(path, event.dbx_path_lower)
                            or self.has_pending_excluded_cleanup_covering(path)
                        }

                else:
                    level = event.dbx_path.count("/")

                    if event.is_deleted:
                        deleted[level].append(event)
                    elif event.is_file:
                        files.append(event)
                    elif event.is_directory:
                        folders[level].append(event)

                    track(event)

            removed_exclusions = self.excluded_items - new_excluded
            if removed_exclusions:
                self.excluded_items = new_excluded
                self.update_pending_exclusions_for_include(new_excluded, removed_exclusions)

            bound_create_local = self._bind_current_cancel(self._create_local_entry)

            # Apply deleted items.
            if deleted:
                self._logger.info("Applying deletions...")

            for level in sorted(deleted):
                res = do_parallel(
                    bound_create_local,
                    deleted[level],
                    on_progress=lambda x, y: self._logger.info(f"Deleting {x}/{y}"),
                    thread_name_prefix="maestral-download-pool",
                )
                results.extend(res)

            # Create local folders, start with top-level and work your way down.
            if folders:
                self._logger.info("Creating folders...")

            for level in sorted(folders):
                res = do_parallel(
                    bound_create_local,
                    folders[level],
                    on_progress=lambda x, y: self._logger.info(f"Creating folder {x}/{y}"),
                    thread_name_prefix="maestral-download-pool",
                )
                results.extend(res)

            # Prepare cache dir on the coordinating thread before dispatching parallel
            # file downloads.
            if files:
                self.ensure_cache_dir_present()

            # Apply created files.
            res = do_parallel(
                bound_create_local,
                files,
                on_progress=lambda x, y: self._logger.info(f"Syncing ↓ {x}/{y}"),
                thread_name_prefix="maestral-download-pool",
            )
            results.extend(res)

            # Auto-reload .mignore rules live when .mignore changes remotely.
            mignore_dbx_path = f"/{MIGNORE_FILE}"
            if any(e.dbx_path_lower == mignore_dbx_path for e in results):
                self._logger.info("Reloading %s rules after remote update", MIGNORE_FILE)
                self.load_mignore_file()
                self._prune_mignored_upload_errors()

        self._clean_history()

        return results

    def notify_user(self, sync_events: Sequence[SyncEvent]) -> None:
        """
        Shows a desktop notification for the given file changes.

        :param sync_events: List of SyncEvents from download sync.
        """
        if not self.desktop_notifier:
            return

        changes: list[SyncEvent] = []
        events_conflict: list[SyncEvent] = []

        for event in sync_events:
            if event.status is not SyncStatus.Skipped:
                changes.append(event)
            if event.status is SyncStatus.Conflict:
                events_conflict.append(event)

        # Get number of remote changes.
        n_changed = len(changes)

        if n_changed == 0:
            return

        # Find out who changed the item(s).
        user_name: str | None
        dbid_set = {e.change_dbid for e in changes}
        if len(dbid_set) == 1:
            # All files have been modified by the same user
            dbid = dbid_set.pop()
            if dbid == self.client.account_info.account_id:
                user_name = "You"
            else:
                user_name = self._display_name_for_account(dbid)
        else:
            # Don't display multiple usernames in notification.
            user_name = None

        buttons: dict[str, Callable[[], None]]

        if n_changed == 1:
            # Display the username, file name, and type of change in notification.
            event = changes[0]
            file_name = osp.basename(event.dbx_path)
            change_type = event.change_type.value

            def callback() -> None:
                click.launch(event.local_path, locate=True)

            buttons = {"Show": callback}

        else:
            # Display the number of files changed and potentially the type of change in
            # notification.

            if all(e.change_type == sync_events[0].change_type for e in sync_events):
                change_type = sync_events[0].change_type.value
            else:
                change_type = "changed"

            if all(e.is_file for e in sync_events):
                file_name = f"{n_changed} files"
            elif all(e.is_directory for e in sync_events):
                file_name = f"{n_changed} folders"
            else:
                file_name = f"{n_changed} items"

            def callback() -> None:
                pass

            buttons = {}

        if change_type == ChangeType.Removed.value:

            def callback() -> None:
                # Show Dropbox website with deleted files.
                click.launch("https://www.dropbox.com/deleted_files")

            buttons = {"Show": callback}

        if user_name:
            msg = f"{user_name} {change_type} {file_name}"
        else:
            msg = f"{file_name} {change_type}"

        # Notify in bulk for all batched changes.
        self.desktop_notifier.notify(
            "Items synced", msg, actions=buttons, on_click=callback
        )

        # Notify separately for each sync conflict.
        for event in events_conflict:
            conflict_name = osp.basename(event.local_path)

            def conflict_callback(path: str = event.local_path) -> None:
                click.launch(path, locate=True)

            self.desktop_notifier.notify(
                "Sync conflict",
                f"Conflicting copy for {conflict_name}",
                actions={"Show": conflict_callback},
                on_click=conflict_callback,
            )

    def _display_name_for_account(self, dbid: str | None) -> str | None:
        """
        Returns the display name corresponding to a Dropbox ID.
        """
        if dbid is None:
            return None
        if dbid == self.client.account_info.account_id:
            # Return cached display name
            return self.client.account_info.display_name

        try:
            account_info = self.client.get_account_info(dbid)
        except InvalidDbidError:
            return None
        else:
            return account_info.display_name

    def _check_download_conflict(self, event: SyncEvent) -> Conflict:
        """
        Check if a local item is conflicting with remote change. The equivalent check
        when uploading and a change will be carried out by Dropbox itself.

        Checks are carried out against our index, reflecting the latest sync state.
        We compare the following values:

        1) Local vs remote rev: 'folder' for folders, actual revision for files and None
           for deleted or not present items.
        2) Local vs remote content hash: 'folder' for folders, actual hash for files and
           None for deletions.
        3) Local ctime vs last sync time: This is calculated recursively for folders.

        :param event: Download SyncEvent.
        :returns: Conflict check result.
        """
        local_rev = self.get_local_rev(event.dbx_path_lower)

        with convert_api_errors(event.dbx_path, event.local_path):
            local_symlink_target = get_symlink_target(event.local_path)

        has_upload_errors = (
            len(
                self.sync_errors_for_path(
                    event.dbx_path_lower, direction=SyncDirection.Up
                )
            )
            > 0
            or any(
                is_equal_or_child(pending_path, event.dbx_path_lower)
                for pending_path in self._pending_uploads
            )
        )

        if event.is_deleted and has_upload_errors:
            # Preserve local files/folders with unresolved upload errors even across
            # repeated tombstones where the index entry was already dropped.
            self._logger.debug(
                'Unresolved upload error for "%s" on remote deletion: conflict',
                event.dbx_path,
            )
            return Conflict.Conflict

        if event.rev == local_rev:
            # Local change has the same rev. The local item (or deletion) must be newer
            # and not yet synced or identical to the remote state. Don't overwrite.
            self._logger.debug(
                'Equal revs for "%s": local item is the same or newer '
                "than on Dropbox",
                event.dbx_path,
            )
            return Conflict.LocalNewerOrIdentical

        elif (
            event.content_hash
            == self.get_local_hash(event.local_path, ignore_cache=has_upload_errors)
            and event.symlink_target == local_symlink_target
        ):
            # Content hashes are equal, therefore items are identical. Folders will
            # have a content hash of 'folder'.
            self._logger.debug(
                'Equal content hashes for "%s": no conflict', event.dbx_path
            )
            return Conflict.Identical
        elif has_upload_errors:
            # Local version could not be uploaded due to a sync error. Do not
            # over-write unsynced changes but declare a conflict.
            self._logger.debug(
                'Unresolved upload error for "%s": conflict', event.dbx_path
            )
            return Conflict.Conflict
        elif not self._ctime_newer_than_last_sync(event.local_path):
            # Last change time of local item (recursive for folders) is older than
            # the last time the item was synced. Remote must be newer.
            self._logger.debug(
                'Local item "%s" has no unsynced changes: remote item is newer',
                event.dbx_path,
            )
            return Conflict.RemoteNewer
        elif event.is_deleted:
            # Remote item was deleted but local item has been modified since then.
            self._logger.debug(
                'Local item "%s" has unsynced changes and remote was '
                "deleted: local item is newer",
                event.dbx_path,
            )
            return Conflict.LocalNewerOrIdentical
        else:
            # Both remote and local items have unsynced changes: conflict.
            self._logger.debug(
                'Local item "%s" has unsynced local changes: conflict',
                event.dbx_path,
            )
            return Conflict.Conflict

    def _has_ambiguous_path_segment(self, local_path: str) -> bool:
        """
        Checks every path component from ``dropbox_path`` down to ``local_path`` for
        multiple physical sibling entries sharing the same Dropbox-normalized key
        (e.g. NFC + NFD directories/files or case-variant siblings on Linux).

        Fails closed (returns ``True``) if sibling enumeration fails with an OSError
        other than ``FileNotFoundError`` / ``NotADirectoryError`` so ambiguous or
        unverifiable local items are preserved rather than deleted.
        """
        if not self.dropbox_path:
            return False
        try:
            rel = osp.relpath(local_path, self.dropbox_path)
        except ValueError:
            return False
        if rel == "." or rel == ".." or rel.startswith(".." + osp.sep):
            return False

        cur_parent = self.dropbox_path
        for seg in rel.split(osp.sep):
            target_norm = normalize(seg)
            matches = 0
            try:
                with os.scandir(cur_parent) as pit:
                    for entry in pit:
                        if self.is_excluded(entry.path):
                            continue
                        if normalize(entry.name) == target_norm:
                            matches += 1
                            if matches > 1:
                                return True
            except (FileNotFoundError, NotADirectoryError):
                return False
            except OSError:
                return True
            cur_parent = osp.join(cur_parent, seg)

        return False

    def _file_has_unsynced_changes(
        self, local_path: str, stat: os.stat_result, index_entry: IndexEntry
    ) -> bool:
        """
        Returns True if an indexed local file/symlink differs from its last synced
        state. Verifies live symlink targets and content hashes whenever recorded,
        falling back to per-file ``last_sync`` comparison only when no content hash
        is available.
        """
        if S_ISLNK(stat.st_mode):
            return get_symlink_target(local_path) != index_entry.symlink_target
        if index_entry.symlink_target is not None:
            return True
        if index_entry.content_hash is not None:
            live_hash, _ = content_hash_with_stat(local_path)
            return live_hash != index_entry.content_hash
        file_last_sync = index_entry.last_sync or 0.0
        return stat.st_ctime > file_last_sync

    def _ctime_newer_than_last_sync(
        self, local_path: str, *, check_ancestors: bool = True
    ) -> bool:
        """
        Checks if a local item has any unsynced changes. This is by comparing its ctime
        to the ``last_sync`` time saved in our index. In case of folders, we recursively
        check the ctime of children.

        :param local_path: Local path of item to check.
        :param check_ancestors: Whether to verify uniqueness of ``local_path`` and its
            ancestor segments against normalized-name siblings.
        :returns: Whether the local item has unsynced changes.
        """
        if self.is_excluded(local_path):
            # Excluded names such as .DS_Store etc. never count as unsynced changes.
            return False

        dbx_path_lower = self.to_dbx_path_lower(local_path)
        if self.is_pending_excluded_deletion(dbx_path_lower):
            return True
        index_entry = self.get_index_entry(dbx_path_lower)

        with convert_api_errors(local_path=local_path):  # Catch OSErrors.
            try:
                stat = os.lstat(local_path)
            except (FileNotFoundError, NotADirectoryError):
                # Don't check ctime for deleted items (os won't give stat info)
                # but confirm absence from index.
                return index_entry is not None

            if check_ancestors and self._has_ambiguous_path_segment(local_path):
                return True

            if S_ISDIR(stat.st_mode):
                # Don't check ctime for folders but compare to index entry type
                # (and exact casing on case-sensitive filesystems).
                if index_entry is None or index_entry.is_file:
                    return True
                if self.is_fs_case_sensitive and not equal_but_for_unicode_norm(
                    self.to_local_path_from_cased(index_entry.dbx_path_cased),
                    local_path,
                ):
                    return True

                # Recurse over children. Track normalized Dropbox keys so distinct
                # NFC/NFD (or case-variant) physical siblings sharing one Dropbox key
                # are never silently deleted by a remote folder tombstone.
                seen_dbx_keys: set[str] = set()
                with os.scandir(local_path) as it:
                    for entry in it:
                        if self.is_excluded(entry.path):
                            continue
                        child_dbx_path_lower = self.to_dbx_path_lower(entry.path)
                        if self.is_pending_excluded_deletion(child_dbx_path_lower):
                            continue
                        if child_dbx_path_lower in seen_dbx_keys:
                            return True
                        seen_dbx_keys.add(child_dbx_path_lower)
                        if entry.is_dir(follow_symlinks=False):
                            if self._ctime_newer_than_last_sync(
                                entry.path, check_ancestors=False
                            ):
                                return True
                        else:
                            child_entry = self.get_index_entry(child_dbx_path_lower)
                            if child_entry is None or child_entry.is_directory:
                                return True
                            if self.is_fs_case_sensitive and not equal_but_for_unicode_norm(
                                self.to_local_path_from_cased(
                                    child_entry.dbx_path_cased
                                ),
                                entry.path,
                            ):
                                return True
                            child_st = entry.stat(follow_symlinks=False)
                            if self._file_has_unsynced_changes(
                                entry.path, child_st, child_entry
                            ):
                                return True

                return False

            else:
                # An unindexed local file, type mismatch, or case-distinct / NFC+NFD
                # sibling on a case-sensitive filesystem must be treated as unsynced.
                if index_entry is None or index_entry.is_directory:
                    return True
                if self.is_fs_case_sensitive and not equal_but_for_unicode_norm(
                    self.to_local_path_from_cased(index_entry.dbx_path_cased),
                    local_path,
                ):
                    return True
                return self._file_has_unsynced_changes(local_path, stat, index_entry)

    def _get_ctime(self, local_path: str) -> float:
        """
        Returns the ctime of a local item or -1.0 if there is nothing at the path. If
        the item is a directory, return the largest ctime of it and its children. Items
        which are excluded from syncing (e.g., .DS_Store files) are ignored.

        :param local_path: Absolute path on local drive.
        :returns: Ctime or -1.0.
        """
        try:
            stat = os.lstat(local_path)
            if S_ISDIR(stat.st_mode):
                ctime = stat.st_ctime
                with os.scandir(local_path) as it:
                    for entry in it:
                        if entry.is_dir(follow_symlinks=False):
                            child_ctime = self._get_ctime(entry.path)
                        elif not self.is_excluded(entry.path):
                            child_ctime = entry.stat(follow_symlinks=False).st_ctime
                        else:
                            child_ctime = -1.0

                        ctime = max(ctime, child_ctime)

                return ctime
            else:
                return stat.st_ctime
        except (FileNotFoundError, NotADirectoryError):
            return -1.0
        except OSError as exc:
            raise os_to_maestral_error(exc, local_path=local_path)

    def _clean_remote_changes(self, changes: ListFolderResult) -> ListFolderResult:
        """
        Takes remote file events since last sync and cleans them up so that there is
        only a single event per path.

        Dropbox will sometimes report multiple changes per path. Once such instance is
        when sharing a folder: ``files/list_folder/continue`` will report the shared
        folder and its children as deleted and then created because the folder *is*
        actually deleted from the user's Dropbox and recreated as a shared folder which
        then gets mounted to the user's Dropbox. Ideally, we want to deal with this
        without re-downloading all its contents.

        :param changes: Result from Dropbox API call to retrieve remote changes.
        :returns: Cleaned up changes with a single Metadata entry per path.
        """
        # Note: we won't have to deal with modified or moved events,
        # Dropbox only reports DeletedMetadata or FileMetadata / FolderMetadata
        histories: defaultdict[str, list[Metadata]] = defaultdict(list)

        for entry in changes.entries:
            histories[entry.path_lower].append(entry)

        new_entries = []

        for h in histories.values():
            if len(h) == 1:
                new_entries.extend(h)
            else:
                last_event = h[-1]
                local_entry = self.get_index_entry(last_event.path_lower)
                was_dir = local_entry and local_entry.is_directory

                # Dropbox guarantees that applying events in the provided order will
                # reproduce the state in the cloud. We therefore keep only the last
                # event, unless there is a change in item type.
                if (
                    was_dir
                    and isinstance(last_event, FileMetadata)
                    or not was_dir
                    and isinstance(last_event, FolderMetadata)
                ):
                    deleted_event = DeletedMetadata(
                        name=last_event.name,
                        path_lower=last_event.path_lower,
                        path_display=last_event.path_display,
                    )
                    new_entries.append(deleted_event)
                    new_entries.append(last_event)
                else:
                    new_entries.append(last_event)

        changes.entries = new_entries

        return changes

    def _create_local_entry(self, event: SyncEvent) -> SyncEvent:
        """
        Applies a file / folder change from Dropbox servers to the local Dropbox folder.
        Any :exc:`maestral.exception.MaestralApiError` will be caught and logged as
        appropriate. Entries in the local index are created after successful completion.

        :param event: Dropbox metadata.
        :returns: Copy of the Dropbox metadata if the change was applied successfully,
            ``True`` if the change already existed, ``False`` in case of a sync error
            and ``None`` if cancelled.
        """
        if self._is_cancelled():
            raise CancelledError("Sync cancelled")

        self._slow_down()

        event.status = SyncStatus.Syncing

        try:
            if event.is_deleted:
                status = self._on_remote_deleted(event)
            elif event.is_file:
                status = self._on_remote_file(event)
            elif event.is_directory:
                status = self._on_remote_folder(event)
            else:
                status = SyncStatus.Skipped

            event.status = status

        except SyncError as e:
            self._handle_sync_error(e, direction=SyncDirection.Down)
            event.status = SyncStatus.Failed
        else:
            # Always clear download errors directionally; only clear upload errors
            # when a non-deletion remote change cleanly replaced local content.
            self.clear_sync_errors_from_event(event, direction=SyncDirection.Down)
            if not event.is_deleted and event.status is SyncStatus.Done:
                self.clear_sync_errors_from_event(event, direction=SyncDirection.Up)
            self.activity.discard(event)

        self._record_history(event)

        return event

    def _ensure_parent(self, event: SyncEvent) -> None:
        """
        Ensures that all parent folders for a sync event exist locally. This is used to
        prevent children from being downloaded before their parents. In the most cases,
        we will automatically sync parents before their children but this is not always
        guaranteed. See https://github.com/SamSchott/maestral/issues/452.

        :param event: SyncEvent for target file.
        """
        dbx_path_lower_dirname = osp.dirname(event.dbx_path_lower)

        if dbx_path_lower_dirname == "/":
            return

        with self._tree_traversal:
            if not self.get_index_entry(dbx_path_lower_dirname):
                self._logger.debug(
                    f"Parent folder {dbx_path_lower_dirname} is not in index. "
                    f"Syncing it now before syncing any children."
                )

                parent_md = self.client.get_metadata(dbx_path_lower_dirname)

                if parent_md:  # If the parent no longer exists, we don't do anything.
                    parent_event = SyncEvent.from_metadata(parent_md, self)
                    self._on_remote_folder(parent_event)

    def _local_cc_filename(self, local_path: str, dbid: str | None) -> str:
        change_owner = self._display_name_for_account(dbid)
        date = datetime.now().strftime("%Y-%m-%d")
        if change_owner:
            suffix = f"{change_owner}'s conflicted copy {date}"
        else:
            suffix = f"conflicted copy {date}"
        return generate_cc_name(local_path, suffix)

    @contextmanager
    def _preserve_exclusions_across_move(
        self, src_path: str, dest_path: str
    ) -> Iterator[None]:
        """
        Persists ``preserve_local`` exclusions at ``dest_path`` for any excluded
        descendants under ``src_path`` BEFORE executing the local move, rolling
        back if the move fails. Uses ``_excluded_lock`` (never ``sync_lock``)
        so worker threads inside ``do_parallel()`` cannot deadlock.
        """
        src_lower = self.to_dbx_path_lower(src_path)
        dst_lower = self.to_dbx_path_lower(dest_path)
        suffixes: list[str] = []
        seen: set[str] = set()
        for ex_path in self.excluded_items:
            if is_equal_or_child(ex_path, src_lower):
                suf = removeprefix(ex_path, src_lower)
                if suf not in seen:
                    seen.add(suf)
                    suffixes.append(suf)
        for _, rec in self._iter_pending_exclusions():
            rec_dbx = rec.get("dbx_path")
            if isinstance(rec_dbx, str) and is_equal_or_child(rec_dbx, src_lower):
                if rec.get("preserve_local") or self.is_excluded_by_user(rec_dbx):
                    suf = removeprefix(rec_dbx, src_lower)
                    if suf not in seen:
                        seen.add(suf)
                        suffixes.append(suf)
        if not suffixes:
            yield
            return
        moved_protected = [dst_lower + suf for suf in suffixes]
        with self._excluded_lock:
            old_ex = self.excluded_items
            new_ex = old_ex | set(moved_protected)
            added_exclusions = new_ex - old_ex
            added_markers = self.register_preserved_local_exclusions(
                moved_protected, new_ex
            )
            try:
                self.excluded_items = new_ex
            except Exception:
                for raw_m in added_markers:
                    try:
                        self.discard_pending_excluded_deletion(raw_m)
                    except Exception:
                        pass
                raise
        try:
            yield
        except Exception:
            with self._excluded_lock:
                if added_exclusions:
                    try:
                        self.excluded_items = self.excluded_items - added_exclusions
                    except Exception:
                        pass
                for raw_m in added_markers:
                    try:
                        self.discard_pending_excluded_deletion(raw_m)
                    except Exception:
                        pass
            raise

    def _move_to_conflict_copy(
        self,
        src_path: str,
        base_local_path: str,
        change_dbid: str | None,
        *,
        dbx_path: str | None = None,
    ) -> str:
        """
        Atomically moves ``src_path`` to a non-colliding conflicted-copy path
        based on ``base_local_path``, retrying with fresh names if a concurrent
        process occupies the chosen destination.
        """
        ev_cls = DirMovedEvent if isdir(src_path) else FileMovedEvent
        for attempt in range(16):
            if attempt < 8:
                cc_local_path = self._local_cc_filename(base_local_path, change_dbid)
            else:
                cc_local_path = generate_cc_name(
                    base_local_path,
                    suffix=f"conflicted copy {uuid.uuid4().hex[:8]}",
                )
            try:
                with self.fs_events.ignore(ev_cls(src_path, cc_local_path)):
                    with self._preserve_exclusions_across_move(src_path, cc_local_path):
                        move(
                            src_path,
                            cc_local_path,
                            raise_error=True,
                            overwrite=False,
                        )
                return cc_local_path
            except FileExistsError:
                continue
            except OSError as err:
                raise os_to_maestral_error(
                    err, dbx_path=dbx_path, local_path=base_local_path
                ) from err
        raise os_to_maestral_error(
            FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), base_local_path),
            dbx_path=dbx_path,
            local_path=base_local_path,
        )

    @contextmanager
    def _best_effort_read_lease(self, fd: int) -> Iterator[bool]:
        """
        Best-effort acquires a Linux ``F_SETLEASE(F_RDLCK)`` on ``fd`` for the
        duration of the ``with`` block.

        Yields ``True`` ONLY when ``F_SETLEASE`` returns ``EAGAIN`` (proving
        another process holds the file open for writing). Yields ``False`` when
        the lease is acquired OR when leases are unavailable (macOS, foreign-owned
        files returning ``EACCES``/``EPERM``, or unsupported filesystems).
        """
        lease_acquired = False
        active_writer = False
        if (
            fcntl is not None
            and _F_SETLEASE is not None
            and _F_RDLCK is not None
            and _ensure_lease_signal_safe(self._logger)
        ):
            try:
                fcntl.fcntl(fd, _F_SETLEASE, _F_RDLCK)
                lease_acquired = True
            except OSError as err:
                if err.errno == errno.EAGAIN:
                    active_writer = True
                # EACCES/EPERM/EINVAL/EOPNOTSUPP/ENOSYS -> lease unavailable;
                # fall through to stat/hash verification without blocking deletion.
        try:
            yield active_writer
        finally:
            if (
                lease_acquired
                and fcntl is not None
                and _F_SETLEASE is not None
                and _F_UNLCK is not None
            ):
                try:
                    fcntl.fcntl(fd, _F_SETLEASE, _F_UNLCK)
                except OSError:
                    pass

    def _has_active_writer(self, local_path: str) -> bool:
        """
        Best-effort probe returning ``True`` ONLY if another process currently
        holds ``local_path`` open for writing (Linux ``F_SETLEASE`` -> ``EAGAIN``).
        Returns ``False`` when leases are unavailable (macOS, foreign-owned files).
        """
        if (
            fcntl is None
            or _F_SETLEASE is None
            or _F_RDLCK is None
            or not _ensure_lease_signal_safe(self._logger)
        ):
            return False
        flags = (
            os.O_RDONLY
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
        )
        try:
            fd = os.open(local_path, flags)
        except OSError:
            return False
        try:
            st = os.fstat(fd)
            if not S_ISREG(st.st_mode):
                return False
            with self._best_effort_read_lease(fd) as active_writer:
                return active_writer
        except OSError:
            return False
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def _verify_local_file_stat_matches_index(
        self, local_path: str, index_entry: IndexEntry | None
    ) -> os.stat_result | None:
        """
        Verifies ``local_path`` against ``index_entry`` directly against disk
        bytes (without writing to SQLite ``hash_cache``) and returns the exact
        verified ``os.stat_result``, or ``None`` if anything differs or an active
        open writer is detected.
        """
        if index_entry is None or index_entry.is_directory:
            return None
        if self.is_fs_case_sensitive and not equal_but_for_unicode_norm(
            self.to_local_path_from_cased(index_entry.dbx_path_cased), local_path
        ):
            return None
        try:
            st = os.lstat(local_path)
        except OSError:
            return None
        if S_ISLNK(st.st_mode):
            try:
                if (
                    index_entry.symlink_target is not None
                    and get_symlink_target(local_path) == index_entry.symlink_target
                ):
                    return st
                return None
            except OSError:
                return None
        if not S_ISREG(st.st_mode) or index_entry.symlink_target is not None:
            return None
        if index_entry.content_hash is not None:
            try:
                live_hash, hashed_st = content_hash_with_stat(local_path)
            except OSError:
                return None
            if (
                live_hash != index_entry.content_hash
                or hashed_st is None
                or not S_ISREG(hashed_st.st_mode)
            ):
                return None
            verified_st = hashed_st
        else:
            if index_entry.last_sync is None or st.st_ctime > index_entry.last_sync:
                return None
            verified_st = st
        if self._has_active_writer(local_path):
            return None
        try:
            post_st = os.lstat(local_path)
        except OSError:
            return None
        if not S_ISREG(post_st.st_mode) or (
            post_st.st_dev,
            post_st.st_ino,
            post_st.st_size,
            post_st.st_mtime_ns,
            post_st.st_ctime_ns,
        ) != (
            verified_st.st_dev,
            verified_st.st_ino,
            verified_st.st_size,
            verified_st.st_mtime_ns,
            verified_st.st_ctime_ns,
        ):
            return None
        return verified_st

    def _verify_local_file_matches_index(
        self, local_path: str, index_entry: IndexEntry | None
    ) -> bool:
        """
        Returns True ONLY if ``local_path`` matches ``index_entry`` in type,
        case-sensitive path spelling, symlink target or content hash, and has no
        active open writer detected via best-effort lease probe.
        """
        return (
            self._verify_local_file_stat_matches_index(local_path, index_entry)
            is not None
        )

    def _verify_and_unlink_indexed_file(
        self, local_path: str, index_entry: IndexEntry | None
    ) -> bool:
        """
        Verifies ``local_path`` against ``index_entry`` and unlinks it while
        briefly holding a best-effort Linux read lease (when available). Never
        writes to SQLite between hashing and unlinking, and re-validates against
        the exact ``stat`` captured during hashing.
        """
        pre_st = self._verify_local_file_stat_matches_index(local_path, index_entry)
        if pre_st is None:
            return False

        if S_ISLNK(pre_st.st_mode):
            try:
                if (
                    index_entry is None
                    or index_entry.symlink_target is None
                    or get_symlink_target(local_path) != index_entry.symlink_target
                ):
                    return False
                os.unlink(local_path)
                return True
            except FileNotFoundError:
                return True
            except OSError:
                return False

        if (
            not S_ISREG(pre_st.st_mode)
            or index_entry is None
            or index_entry.symlink_target is not None
        ):
            return False

        flags = (
            os.O_RDONLY
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
        )
        try:
            fd = os.open(local_path, flags)
        except FileNotFoundError:
            return True
        except OSError:
            return False

        try:
            fd_st = os.fstat(fd)
            if not S_ISREG(fd_st.st_mode) or (
                fd_st.st_dev,
                fd_st.st_ino,
                fd_st.st_size,
                fd_st.st_mtime_ns,
                fd_st.st_ctime_ns,
            ) != (
                pre_st.st_dev,
                pre_st.st_ino,
                pre_st.st_size,
                pre_st.st_mtime_ns,
                pre_st.st_ctime_ns,
            ):
                return False
            with self._best_effort_read_lease(fd) as active_writer:
                if active_writer:
                    return False
                cur_st = os.lstat(local_path)
                if (
                    cur_st.st_dev,
                    cur_st.st_ino,
                    cur_st.st_size,
                    cur_st.st_mtime_ns,
                    cur_st.st_ctime_ns,
                ) != (
                    fd_st.st_dev,
                    fd_st.st_ino,
                    fd_st.st_size,
                    fd_st.st_mtime_ns,
                    fd_st.st_ctime_ns,
                ):
                    return False
                os.unlink(local_path)
                return True
        except FileNotFoundError:
            return True
        except OSError:
            return False
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def _delete_verified_team_entry(self, entry_path: str) -> bool:
        """
        Post-order removes a synced file or directory ONLY when every node matches
        its index entry and has no active open writer. Works cleanly on both Linux
        and macOS. Returns ``True`` if completely removed, ``False`` if anything
        was preserved.
        """

        def _delete_node(path: str) -> bool:
            node_lower = self.to_dbx_path_lower(path)
            if self.is_pending_excluded_deletion(node_lower):
                return False
            try:
                st = os.lstat(path)
            except FileNotFoundError:
                return True
            except OSError:
                return False
            idx_entry = self.get_index_entry_for_local_path(path)
            if idx_entry is None:
                return False
            if S_ISDIR(st.st_mode):
                if not idx_entry.is_directory:
                    return False
                if self.is_fs_case_sensitive and not equal_but_for_unicode_norm(
                    self.to_local_path_from_cased(idx_entry.dbx_path_cased), path
                ):
                    return False
                all_removed = True
                try:
                    with os.scandir(path) as it:
                        children = list(it)
                except FileNotFoundError:
                    return True
                except OSError:
                    return False
                seen_keys: set[str] = set()
                for child in children:
                    ckey = self.to_dbx_path_lower(child.path)
                    if self.is_pending_excluded_deletion(ckey) or self.is_excluded(
                        child.path
                    ):
                        continue
                    if ckey in seen_keys:
                        return False
                    seen_keys.add(ckey)
                for child in children:
                    child_lower = self.to_dbx_path_lower(child.path)
                    if self.is_pending_excluded_deletion(child_lower):
                        all_removed = False
                        continue
                    if self.is_excluded(child.path):
                        if (
                            self._delete_excluded_tree_best_effort(child.path)
                            is not None
                            or exists(child.path)
                        ):
                            all_removed = False
                        continue
                    if self.is_excluded_by_user(child_lower):
                        all_removed = False
                        continue
                    if not _delete_node(child.path):
                        all_removed = False
                if not all_removed:
                    return False
                try:
                    os.rmdir(path)
                    self.remove_node_from_index(idx_entry.dbx_path_lower)
                    return True
                except FileNotFoundError:
                    self.remove_node_from_index(idx_entry.dbx_path_lower)
                    return True
                except OSError:
                    return False
            removed_file = self._verify_and_unlink_indexed_file(path, idx_entry)
            if removed_file:
                self.remove_node_from_index(idx_entry.dbx_path_lower)
            return removed_file

        return _delete_node(entry_path)

    def _on_remote_file(self, event: SyncEvent) -> SyncStatus:
        """
        Applies a remote file change or creation locally.

        :param event: SyncEvent for file download.
        :returns: SyncEvent corresponding to local item or None if no local changes
            are made.
        """
        self._apply_case_change(event)

        conflict_check = self._check_download_conflict(event)

        if conflict_check is Conflict.Identical:
            self.update_index_from_sync_event(event)
            return SyncStatus.Skipped
        elif conflict_check is Conflict.LocalNewerOrIdentical:
            return SyncStatus.Skipped

        # Ensure that parent folders are synced.
        self._ensure_parent(event)

        if event.symlink_target is not None:
            # Reproduce symlink locally without overwriting unsynced content.
            if conflict_check == Conflict.Conflict:
                cc_local_path = self._move_to_conflict_copy(
                    event.local_path,
                    event.local_path,
                    event.change_dbid,
                    dbx_path=event.dbx_path,
                )
                self.rescan(cc_local_path)
                status = SyncStatus.Conflict
            else:
                status = SyncStatus.Done
            if isdir(event.local_path):
                with self.fs_events.ignore(DirDeletedEvent(event.local_path)):
                    removed = self._delete_verified_team_entry(event.local_path)
                if not removed and exists(event.local_path):
                    cc_local_path = self._move_to_conflict_copy(
                        event.local_path,
                        event.local_path,
                        event.change_dbid,
                        dbx_path=event.dbx_path,
                    )
                    self.rescan(cc_local_path)
                    status = SyncStatus.Conflict
            elif exists(event.local_path):
                old_entry = self.get_index_entry(event.dbx_path_lower)
                with self.fs_events.ignore(FileDeletedEvent(event.local_path)):
                    removed = self._verify_and_unlink_indexed_file(
                        event.local_path, old_entry
                    )
                if not removed and exists(event.local_path):
                    cc_local_path = self._move_to_conflict_copy(
                        event.local_path,
                        event.local_path,
                        event.change_dbid,
                        dbx_path=event.dbx_path,
                    )
                    self.rescan(cc_local_path)
                    status = SyncStatus.Conflict

            with self.fs_events.ignore(
                FileCreatedEvent(event.local_path), recursive=False
            ):
                with convert_api_errors(dbx_path=event.dbx_path):
                    for _sym_attempt in range(5):
                        try:
                            os.symlink(event.symlink_target, event.local_path)
                            break
                        except FileExistsError:
                            cc_local_path = self._move_to_conflict_copy(
                                event.local_path,
                                event.local_path,
                                event.change_dbid,
                                dbx_path=event.dbx_path,
                            )
                            self.rescan(cc_local_path)
                            status = SyncStatus.Conflict
                            if _sym_attempt == 4:
                                raise
                    stat = os.lstat(event.local_path)
        else:
            # Download to a temporary file first (client.download stream-verifies hash).
            tmp_fname = self._new_tmp_file()

            try:
                with self._parallel_down_semaphore:
                    md = self.client.download(
                        f"rev:{event.rev}", tmp_fname, sync_event=event
                    )
                event = SyncEvent.from_metadata(md, self)
            except SyncError as err:
                err.dbx_path = event.dbx_path
                raise err

            # Re-check for conflict and move local item aside if anything diverged.
            if self._check_download_conflict(event) == Conflict.Conflict:
                cc_local_path = self._move_to_conflict_copy(
                    event.local_path,
                    event.local_path,
                    event.change_dbid,
                    dbx_path=event.dbx_path,
                )
                self._logger.debug(
                    'Download conflict: renamed "%s" to "%s"',
                    event.local_path,
                    cc_local_path,
                )
                self.rescan(cc_local_path)
                status = SyncStatus.Conflict
            else:
                status = SyncStatus.Done

            # If a local directory still occupies the target, verify and remove or preserve it.
            if isdir(event.local_path):
                with self.fs_events.ignore(DirDeletedEvent(event.local_path)):
                    removed_dir = self._delete_verified_team_entry(event.local_path)
                if not removed_dir and exists(event.local_path):
                    cc_local_path = self._move_to_conflict_copy(
                        event.local_path,
                        event.local_path,
                        event.change_dbid,
                        dbx_path=event.dbx_path,
                    )
                    self.rescan(cc_local_path)
                    status = SyncStatus.Conflict

            old_entry = self.get_index_entry(event.dbx_path_lower)
            preserve_metadata = bool(old_entry and event.dbx_id == old_entry.dbx_id)

            # Decide whether atomic in-place replace is safe (existing verified indexed
            # file/symlink) vs non-overwriting install (fresh path or preserved conflict).
            can_atomic_replace = False
            verified_replace_st: os.stat_result | None = None
            if exists(event.local_path) and not isdir(event.local_path):
                if preserve_metadata:
                    copy_file_metadata(event.local_path, tmp_fname)
                verified_replace_st = self._verify_local_file_stat_matches_index(
                    event.local_path, old_entry
                )
                if verified_replace_st is not None:
                    can_atomic_replace = True
                else:
                    cc_local_path = self._move_to_conflict_copy(
                        event.local_path,
                        event.local_path,
                        event.change_dbid,
                        dbx_path=event.dbx_path,
                    )
                    self.rescan(cc_local_path)
                    status = SyncStatus.Conflict

            ignore_events: list[FileSystemEvent] = [
                FileMovedEvent(tmp_fname, event.local_path)
            ]
            if can_atomic_replace:
                ignore_events.append(FileDeletedEvent(event.local_path))

            with self.fs_events.ignore(*ignore_events, recursive=False):
                with convert_api_errors(
                    dbx_path=event.dbx_path, local_path=event.local_path
                ):
                    tmp_stat = os.lstat(tmp_fname)
                    if can_atomic_replace and verified_replace_st is not None:
                        try:
                            cur_rep_st = os.lstat(event.local_path)
                            if (
                                cur_rep_st.st_dev,
                                cur_rep_st.st_ino,
                                cur_rep_st.st_size,
                                cur_rep_st.st_mtime_ns,
                                cur_rep_st.st_ctime_ns,
                            ) != (
                                verified_replace_st.st_dev,
                                verified_replace_st.st_ino,
                                verified_replace_st.st_size,
                                verified_replace_st.st_mtime_ns,
                                verified_replace_st.st_ctime_ns,
                            ):
                                can_atomic_replace = False
                        except OSError:
                            can_atomic_replace = False
                    if can_atomic_replace:
                        # Atomic replace eliminates any ENOENT window for live readers.
                        try:
                            move(
                                tmp_fname,
                                event.local_path,
                                raise_error=True,
                                overwrite=True,
                            )
                        except OSError as mv_err:
                            if mv_err.errno == errno.EXDEV:
                                sibling_tmp = osp.join(
                                    osp.dirname(event.local_path),
                                    f".maestral.tmp.{uuid.uuid4().hex}",
                                )
                                try:
                                    shutil.copy2(tmp_fname, sibling_tmp)
                                    tmp_stat = os.lstat(sibling_tmp)
                                    # Re-verify target directly against disk bytes right
                                    # after cross-FS copy so edits during copy2 are preserved.
                                    ex_verified_st = (
                                        self._verify_local_file_stat_matches_index(
                                            event.local_path, old_entry
                                        )
                                        if exists(event.local_path)
                                        else None
                                    )
                                    ex_still_matches = False
                                    if ex_verified_st is not None:
                                        try:
                                            cur_ex_st = os.lstat(event.local_path)
                                            ex_still_matches = (
                                                cur_ex_st.st_dev,
                                                cur_ex_st.st_ino,
                                                cur_ex_st.st_size,
                                                cur_ex_st.st_mtime_ns,
                                                cur_ex_st.st_ctime_ns,
                                            ) == (
                                                ex_verified_st.st_dev,
                                                ex_verified_st.st_ino,
                                                ex_verified_st.st_size,
                                                ex_verified_st.st_mtime_ns,
                                                ex_verified_st.st_ctime_ns,
                                            )
                                        except OSError:
                                            ex_still_matches = False
                                    if not ex_still_matches and exists(event.local_path):
                                        cc_local_path = self._move_to_conflict_copy(
                                            event.local_path,
                                            event.local_path,
                                            event.change_dbid,
                                            dbx_path=event.dbx_path,
                                        )
                                        self.rescan(cc_local_path)
                                        status = SyncStatus.Conflict
                                        for _ex_attempt in range(5):
                                            try:
                                                rename_noreplace(
                                                    sibling_tmp, event.local_path
                                                )
                                                break
                                            except FileExistsError:
                                                cc2 = self._move_to_conflict_copy(
                                                    event.local_path,
                                                    event.local_path,
                                                    event.change_dbid,
                                                    dbx_path=event.dbx_path,
                                                )
                                                self.rescan(cc2)
                                                status = SyncStatus.Conflict
                                                if _ex_attempt == 4:
                                                    raise
                                    else:
                                        os.replace(sibling_tmp, event.local_path)
                                    os.unlink(tmp_fname)
                                finally:
                                    if exists(sibling_tmp):
                                        try:
                                            os.unlink(sibling_tmp)
                                        except OSError:
                                            pass
                            else:
                                raise
                    else:
                        installed = False
                        for _install_attempt in range(5):
                            try:
                                move(
                                    tmp_fname,
                                    event.local_path,
                                    raise_error=True,
                                    overwrite=False,
                                )
                                installed = True
                                break
                            except FileExistsError:
                                cc_local_path = self._move_to_conflict_copy(
                                    event.local_path,
                                    event.local_path,
                                    event.change_dbid,
                                    dbx_path=event.dbx_path,
                                )
                                self.rescan(cc_local_path)
                                status = SyncStatus.Conflict
                                if _install_attempt == 4:
                                    raise
                            except OSError as rn_err:
                                if rn_err.errno == errno.EXDEV:
                                    sibling_tmp = osp.join(
                                        osp.dirname(event.local_path),
                                        f".maestral.tmp.{uuid.uuid4().hex}",
                                    )
                                    collided = False
                                    try:
                                        shutil.copy2(tmp_fname, sibling_tmp)
                                        sibling_stat = os.lstat(sibling_tmp)
                                        rename_noreplace(sibling_tmp, event.local_path)
                                        tmp_stat = sibling_stat
                                        os.unlink(tmp_fname)
                                        installed = True
                                        break
                                    except FileExistsError:
                                        collided = True
                                        try:
                                            os.unlink(sibling_tmp)
                                        except OSError:
                                            pass
                                    finally:
                                        if exists(sibling_tmp):
                                            try:
                                                os.unlink(sibling_tmp)
                                            except OSError:
                                                pass
                                    if collided:
                                        cc_local_path = self._move_to_conflict_copy(
                                            event.local_path,
                                            event.local_path,
                                            event.change_dbid,
                                            dbx_path=event.dbx_path,
                                        )
                                        self.rescan(cc_local_path)
                                        status = SyncStatus.Conflict
                                        if _install_attempt == 4:
                                            raise FileExistsError(
                                                errno.EEXIST,
                                                os.strerror(errno.EEXIST),
                                                event.local_path,
                                            )
                                        continue
                                raise
                        if not installed:
                            raise FileExistsError(
                                errno.EEXIST,
                                os.strerror(errno.EEXIST),
                                event.local_path,
                            )

                    dest_stat = os.lstat(event.local_path)

            identity_matches = (
                dest_stat.st_dev == tmp_stat.st_dev
                and dest_stat.st_ino == tmp_stat.st_ino
                and dest_stat.st_size == tmp_stat.st_size
                and dest_stat.st_mtime_ns == tmp_stat.st_mtime_ns
            )
            if identity_matches and event.content_hash is not None:
                # Verify installed bytes still match the downloaded content hash
                # to catch same-size in-place edits with restored mtime even when
                # they occur within the same kernel timestamp tick.
                verified_hash, verified_st = content_hash_with_stat(event.local_path)
                if (
                    verified_hash == event.content_hash
                    and verified_st is not None
                    and verified_st.st_dev == tmp_stat.st_dev
                    and verified_st.st_ino == tmp_stat.st_ino
                ):
                    dest_stat = verified_st
                else:
                    identity_matches = False
            if identity_matches:
                self.update_index_from_sync_event(event)
                self._save_local_hash(
                    dest_stat.st_ino,
                    event.local_path,
                    event.content_hash,
                    dest_stat.st_mtime,
                    device=dest_stat.st_dev,
                    size=dest_stat.st_size,
                    mtime_ns=dest_stat.st_mtime_ns,
                    ctime_ns=dest_stat.st_ctime_ns,
                )
            else:
                # A local process replaced or modified the file immediately after
                # installation; never attribute the remote hash to the new file.
                self._logger.debug(
                    'Local file "%s" changed during download installation; rescanning',
                    event.local_path,
                )
                self._save_local_hash(dest_stat.st_ino, event.local_path, None, None)
                self._save_local_hash(tmp_stat.st_ino, event.local_path, None, None)
                self._pending_uploads.add(event.dbx_path_lower)
                self.update_index_from_sync_event(event)
                with self._database_access():
                    entry = self.get_index_entry(event.dbx_path_lower)
                    if entry is not None:
                        entry.last_sync = (
                            min(tmp_stat.st_ctime, dest_stat.st_ctime) - 1.0
                        )
                        self._index_table.update(entry)
                self.rescan(event.local_path)

            self._logger.debug('Created local file "%s"', event.dbx_path)
            return status

        self.update_index_from_sync_event(event)
        self._save_local_hash(
            stat.st_ino,
            event.local_path,
            event.content_hash,
            stat.st_mtime,
            device=stat.st_dev,
            size=stat.st_size,
            mtime_ns=stat.st_mtime_ns,
            ctime_ns=stat.st_ctime_ns,
        )
        self._logger.debug('Created local file "%s"', event.dbx_path)
        return status

    def _on_remote_folder(self, event: SyncEvent) -> SyncStatus:
        """
        Applies a remote folder creation locally.

        :param event: SyncEvent for folder download.
        :returns: SyncEvent corresponding to local item or None if no local changes
            are made.
        """
        self._apply_case_change(event)

        conflict_check = self._check_download_conflict(event)

        if conflict_check is Conflict.Identical:
            self.update_index_from_sync_event(event)
            return SyncStatus.Skipped
        elif conflict_check is Conflict.LocalNewerOrIdentical:
            return SyncStatus.Skipped

        if conflict_check == Conflict.Conflict:
            cc_local_path = self._move_to_conflict_copy(
                event.local_path,
                event.local_path,
                event.change_dbid,
                dbx_path=event.dbx_path,
            )
            self._logger.debug(
                'Download conflict: renamed "%s" to "%s"',
                event.local_path,
                cc_local_path,
            )
            self.rescan(cc_local_path)
            status = SyncStatus.Conflict
        else:
            status = SyncStatus.Done

        self._ensure_parent(event)

        if isfile(event.local_path) or osp.islink(event.local_path):
            old_entry = self.get_index_entry(event.dbx_path_lower)
            with self.fs_events.ignore(FileDeletedEvent(event.local_path)):
                removed = self._verify_and_unlink_indexed_file(
                    event.local_path, old_entry
                )
            if not removed and exists(event.local_path):
                cc_local_path = self._move_to_conflict_copy(
                    event.local_path,
                    event.local_path,
                    event.change_dbid,
                    dbx_path=event.dbx_path,
                )
                self.rescan(cc_local_path)
                status = SyncStatus.Conflict

        for _mkdir_attempt in range(5):
            try:
                with self.fs_events.ignore(
                    DirCreatedEvent(event.local_path), recursive=False
                ):
                    os.mkdir(event.local_path)
                break
            except FileExistsError:
                if isdir(event.local_path):
                    status = SyncStatus.Skipped
                    break
                cc_local_path = self._move_to_conflict_copy(
                    event.local_path,
                    event.local_path,
                    event.change_dbid,
                    dbx_path=event.dbx_path,
                )
                self.rescan(cc_local_path)
                status = SyncStatus.Conflict
                if _mkdir_attempt == 4:
                    raise os_to_maestral_error(
                        FileExistsError(
                            errno.EEXIST, os.strerror(errno.EEXIST), event.local_path
                        ),
                        dbx_path=event.dbx_path,
                    )
            except OSError as err:
                self.ensure_dropbox_folder_present()
                raise os_to_maestral_error(err, dbx_path=event.dbx_path)

        self.update_index_from_sync_event(event)
        self._logger.debug('Created local folder "%s"', event.dbx_path)
        return status

    def _on_remote_deleted(self, event: SyncEvent) -> SyncStatus:
        """
        Applies a remote deletion locally.

        Preserves local files/directories on conflicts, unresolved upload errors,
        modifications, case/Unicode ambiguity, or active open writers (best-effort
        Linux ``F_SETLEASE`` probe), while unlinking verified unmodified files
        cleanly on both Linux and macOS with zero cache retention leak.
        """
        self._apply_case_change(event)

        conflict_check = self._check_download_conflict(event)

        if conflict_check is Conflict.Identical:
            self.update_index_from_sync_event(event)
            return SyncStatus.Skipped
        elif conflict_check is Conflict.LocalNewerOrIdentical:
            return SyncStatus.Skipped
        elif conflict_check is Conflict.Conflict:
            # Preserve local file or non-empty directory that has an unresolved upload
            # failure or unsynced conflict; drop only the stale remote index entry so
            # upload reconciliation can re-sync it safely.
            self._logger.debug(
                'Preserving local item "%s" on remote deletion due to conflict',
                event.local_path,
            )
            self.remove_node_from_index(event.dbx_path_lower)
            return SyncStatus.Conflict

        try:
            st = os.lstat(event.local_path)
        except (FileNotFoundError, NotADirectoryError):
            self.update_index_from_sync_event(event)
            self._logger.debug('Deletion failed: "%s" not found', event.dbx_path)
            return SyncStatus.Skipped
        except OSError as err:
            raise os_to_maestral_error(err, dbx_path=event.dbx_path)

        if not self.is_fs_case_sensitive:
            try:
                actual_cased = to_existing_unnormalized_path(event.local_path)
            except (FileNotFoundError, NotADirectoryError):
                self.update_index_from_sync_event(event)
                return SyncStatus.Skipped
            if actual_cased != event.local_path:
                self.update_index_from_sync_event(event)
                return SyncStatus.Skipped

        is_target_dir = S_ISDIR(st.st_mode)
        ev_cls = DirDeletedEvent if is_target_dir else FileDeletedEvent

        with convert_api_errors(dbx_path=event.dbx_path, local_path=event.local_path):
            with self.fs_events.ignore(ev_cls(event.local_path)):
                if is_target_dir:
                    removed = self._delete_verified_team_entry(event.local_path)
                else:
                    index_entry = self.get_index_entry(event.dbx_path_lower)
                    removed = self._verify_and_unlink_indexed_file(
                        event.local_path, index_entry
                    )

        if not removed and exists(event.local_path):
            # A child or file was modified, unindexed, or held open for writing:
            # keep it in place, drop stale index entry, and rescan so it uploads.
            self.remove_node_from_index(event.dbx_path_lower)
            self.rescan(event.local_path)
            self._logger.debug(
                'Preserved local item "%s" during remote deletion', event.local_path
            )
            return SyncStatus.Conflict

        self.update_index_from_sync_event(event)
        self._logger.debug('Deleted local item "%s"', event.dbx_path)
        return SyncStatus.Done

    def _apply_case_change(self, event: SyncEvent) -> None:
        """
        Applies any changes in casing of the remote item locally. This should be called
        before any system calls using ``local_path`` because the actual path on the file
        system may have a different casing on case-sensitive file systems. On case-
        insensitive file systems, this causes only a cosmetic change.

        :param event: Download SyncEvent.
        """
        with self._database_access():
            entry = self.get_index_entry(event.dbx_path_lower)

        if entry and entry.dbx_path_cased != event.dbx_path:
            local_path_old = self.to_local_path_from_cased(entry.dbx_path_cased)
            if not exists(local_path_old):
                return

            # On case-sensitive filesystems, if a distinct local file/folder already
            # occupies event.local_path, preserve it as a conflicted copy before
            # renaming so os.rename() cannot silently overwrite unsynced work.
            def _is_same_target() -> bool:
                try:
                    st_old = os.lstat(local_path_old)
                    st_dest = os.lstat(event.local_path)
                    return (
                        st_old.st_dev == st_dest.st_dev
                        and st_old.st_ino == st_dest.st_ino
                    )
                except OSError:
                    return False

            event_cls = DirMovedEvent if isdir(local_path_old) else FileMovedEvent
            if self.is_fs_case_sensitive:
                for _attempt in range(5):
                    if exists(event.local_path) and not _is_same_target():
                        cc_local_path = self._move_to_conflict_copy(
                            event.local_path,
                            event.local_path,
                            event.change_dbid,
                            dbx_path=event.dbx_path,
                        )
                        self._logger.debug(
                            'Case-change conflict: preserved "%s" as "%s"',
                            event.local_path,
                            cc_local_path,
                        )
                        self.rescan(cc_local_path)
                    with self.fs_events.ignore(
                        event_cls(local_path_old, event.local_path)
                    ):
                        err = move(
                            local_path_old,
                            event.local_path,
                            raise_error=False,
                            overwrite=False,
                        )
                    if err is None:
                        break
                    if isinstance(err, FileExistsError) and _attempt < 4:
                        continue
                    raise os_to_maestral_error(
                        err, dbx_path=event.dbx_path, local_path=event.local_path
                    )
            else:
                with self.fs_events.ignore(
                    event_cls(local_path_old, event.local_path)
                ):
                    err = move(local_path_old, event.local_path, raise_error=False)
                if err is not None:
                    raise os_to_maestral_error(
                        err, dbx_path=event.dbx_path, local_path=event.local_path
                    )

            if not exists(event.local_path):
                raise SyncError(
                    "Could not apply case change",
                    f'Failed to rename "{local_path_old}" to "{event.local_path}".',
                    dbx_path=event.dbx_path,
                    local_path=event.local_path,
                )

            with self._database_access():
                entry.dbx_path_cased = event.dbx_path
                self._index_table.update(entry)

            self._logger.debug('Renamed "%s" to "%s"', local_path_old, event.local_path)

    def queue_upload_error_retries(self) -> int:
        """
        Queues local rescans for stored upload errors so transient failures (such as
        server errors, quota recovery, or resolved directory permissions) recover
        without waiting for a disconnect or restart. Prunes errors for items that
        no longer exist (and are not indexed) or are now excluded/mignored.

        :returns: Number of stored upload errors queued for retry.
        """
        errors = self.upload_errors
        if not errors:
            return 0

        retried = 0
        for err in errors:
            local_path = err.local_path or self.to_local_path_from_cased(err.dbx_path)
            still_exists = bool(local_path and exists(local_path))
            is_dir_local = bool(local_path and isdir(local_path))
            is_ignored_now = (
                self.is_excluded_by_user(err.dbx_path_lower)
                or (bool(local_path) and self.is_excluded(local_path))
                or self._is_mignore_path(err.dbx_path, is_dir=is_dir_local)
            )
            if is_ignored_now or (
                not still_exists and self.get_index_entry(err.dbx_path_lower) is None
            ):
                self.clear_sync_errors_for_path(
                    err.dbx_path_lower, direction=SyncDirection.Up
                )
                continue

            self.rescan(local_path)
            retried += 1

        return retried

    def rescan(self, local_path: str | bytes) -> None:
        """
        Forces a rescan of a local path: schedules created events for every folder,
        modified events for every file and deleted events for every deleted item
        (compared to our index).

        :param local_path: Path to rescan.
        """
        self._logger.debug('Rescanning "%s"', local_path)

        if isfile(local_path):
            self.fs_events.queue_event(FileModifiedEvent(local_path))

        elif isdir(local_path):
            unreadable_dirs_lower: set[str] = set()
            readable_dirs_lower: set[str] = set()
            child_events: list[FileSystemEvent] = []

            # Add created and modified events for children as appropriate.

            for path, stat in walk(
                local_path,
                self._scandir_with_ignore,
                on_error=lambda p, exc: self._record_unreadable_walk_path(
                    p, exc, unreadable_dirs_lower
                ),
            ):
                if S_ISDIR(stat.st_mode):
                    readable_dirs_lower.add(self.to_dbx_path_lower(path))
                    child_events.append(DirCreatedEvent(path))
                else:
                    child_events.append(FileModifiedEvent(path))

            dbx_path_lower = self.to_dbx_path_lower(local_path)
            if dbx_path_lower not in unreadable_dirs_lower:
                self.fs_events.queue_event(DirCreatedEvent(local_path))
                readable_dirs_lower.add(dbx_path_lower)
            for ev in child_events:
                if (
                    not unreadable_dirs_lower
                    or self.to_dbx_path_lower(ev.src_path) not in unreadable_dirs_lower
                ):
                    self.fs_events.queue_event(ev)

            # Clear previously recorded directory permission errors once readable.
            for err in self.sync_errors_for_path(
                dbx_path_lower, direction=SyncDirection.Up
            ):
                if (
                    err.type == "InsufficientPermissionsError"
                    and err.dbx_path_lower in readable_dirs_lower
                    and err.dbx_path_lower not in unreadable_dirs_lower
                    and self.get_index_entry(err.dbx_path_lower) is not None
                ):
                    self.clear_sync_errors_for_path(
                        err.dbx_path_lower, direction=SyncDirection.Up
                    )

            # Add deleted events for children, suppressing unreadable subtrees.

            with self._database_access():
                query = PathTreeQuery(IndexEntry.dbx_path_lower, dbx_path_lower)
                entries = self._index_table.select(query)

            for entry in entries:
                if unreadable_dirs_lower and any(
                    is_equal_or_child(entry.dbx_path_lower, unreadable)
                    for unreadable in unreadable_dirs_lower
                ):
                    continue
                child_path = self.to_local_path_from_cased(entry.dbx_path_cased)
                if not exists(child_path):
                    if entry.is_directory:
                        self.fs_events.queue_event(DirDeletedEvent(child_path))
                    else:
                        self.fs_events.queue_event(FileDeletedEvent(child_path))

        elif not exists(local_path):
            dbx_path_lower = self.to_dbx_path_lower(local_path)
            local_entry = self.get_index_entry(dbx_path_lower)

            if local_entry:
                if local_entry.is_directory:
                    self.fs_events.queue_event(DirDeletedEvent(local_path))
                else:
                    self.fs_events.queue_event(FileDeletedEvent(local_path))

    def _record_history(self, event: SyncEvent) -> None:
        if event.status is SyncStatus.Done:
            with self._database_access():
                # Workers can finish long after a batch was queued, in any order.
                event.sync_time = time.time()
                self._history_table.save(event)

    def _clean_history(self) -> None:
        """Commits new events and removes all events older than ``_keep_history`` from
        history."""
        with self._database_access():
            # Drop all entries older than keep_history.
            now = time.time()
            keep_history = self._conf.get("sync", "keep_history")

            self._db.execute(
                "DELETE FROM history WHERE sync_time < ?",
                now - keep_history,
            )
            self._history_table.clear_cache()

    def _scandir_with_ignore(
        self, path: str | os.PathLike[str]
    ) -> Iterator[os.DirEntry[str]]:
        with os.scandir(path) as it:
            for entry in it:
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError as exc:
                    if exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.EINVAL):
                        continue
                    raise
                if not is_supported_item_mode(st.st_mode):
                    continue
                if self._ignore_symlinks and S_ISLNK(st.st_mode):
                    continue
                dbx_path = self.to_dbx_path(entry.path)
                if self.is_pending_excluded_deletion(normalize(dbx_path)):
                    # Prune pending excluded directories BEFORE walk() descends into
                    # them so unreadable surviving directories never abort startup.
                    continue
                if not self.is_excluded(entry.path) and not self._is_mignore_path(
                    dbx_path, S_ISDIR(st.st_mode)
                ):
                    yield entry


# ======================================================================================
# Helper functions
# ======================================================================================


def do_parallel(
    func: Callable[P, T],
    *iterables: list[Any],
    thread_name_prefix: str = "",
    max_workers: int | None = None,
    on_progress: Callable[[int, int], Any] | None = None,
) -> Iterable[T]:
    """
    Similar to ``ThreadPoolExecutor.map()`` but yields results as they become available
    while bounding the number of in-flight futures to limit peak memory usage.

    :param func: A callable that will take as many arguments as there are passed iterables.
    :param iterables: Arguments to pass to ``func``. All iterables must have the same size.
    :param thread_name_prefix: Used for internal ThreadPoolExecutor.
    :param max_workers: Optional cap on the default worker count.
    :param on_progress: Callback when each task is completed. Takes the number of
        completed items and the total number of items as arguments.
    """
    total = len(iterables[0]) if iterables else 0
    if total == 0:
        return

    workers = (
        NUM_THREADS
        if max_workers is None
        else max(1, min(NUM_THREADS, int(max_workers)))
    )
    max_in_flight = max(workers * 4, 16)
    args_iter = iter(zip(*iterables))

    with ThreadPoolExecutor(
        max_workers=workers, thread_name_prefix=thread_name_prefix
    ) as thread_pool_executor:
        pending: set[Future[T]] = set()
        for _ in range(min(max_in_flight, total)):
            pending.add(thread_pool_executor.submit(func, *next(args_iter)))  # type:ignore[call-arg]

        n_done = 0
        try:
            while pending:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    result = future.result()
                    try:
                        next_args = next(args_iter)
                    except StopIteration:
                        pass
                    else:
                        pending.add(
                            thread_pool_executor.submit(func, *next_args)  # type:ignore[call-arg]
                        )
                    n_done += 1
                    if on_progress:
                        on_progress(n_done, total)
                    yield result
        finally:
            for future in pending:
                future.cancel()


def is_moved(event: FileSystemEvent) -> TypeGuard[FileMovedEvent | DirMovedEvent]:
    return event.event_type == EVENT_TYPE_MOVED


def is_deleted(event: FileSystemEvent) -> TypeGuard[FileDeletedEvent | DirDeletedEvent]:
    return event.event_type == EVENT_TYPE_DELETED


def is_created(event: FileSystemEvent) -> TypeGuard[FileCreatedEvent | DirCreatedEvent]:
    return event.event_type == EVENT_TYPE_CREATED


@overload
def split_moved_event(
    event: FileMovedEvent,
) -> tuple[FileDeletedEvent, FileCreatedEvent]: ...


@overload
def split_moved_event(
    event: DirMovedEvent,
) -> tuple[DirDeletedEvent, DirCreatedEvent]: ...


def split_moved_event(
    event: FileMovedEvent | DirMovedEvent,
) -> tuple[FileSystemEvent, FileSystemEvent]:
    """
    Splits a FileMovedEvent or DirMovedEvent into "deleted" and "created" events of the
    same type. A new attribute ``move_id`` is added to both instances.

    :param event: Original event.
    :returns: Tuple of deleted and created events.
    """
    created_event_cls: type[FileSystemEvent]
    deleted_event_cls: type[FileSystemEvent]
    if event.is_directory:
        created_event_cls = DirCreatedEvent
        deleted_event_cls = DirDeletedEvent
    else:
        created_event_cls = FileCreatedEvent
        deleted_event_cls = FileDeletedEvent

    deleted_event = deleted_event_cls(event.src_path)
    created_event = created_event_cls(event.dest_path)

    return deleted_event, created_event


class pf_repr:
    """
    Class that wraps an object and creates a pretty formatted representation for it.
    This can be used to get pretty formatting in log messages while deferring the actual
    formatting until the message is created.

    :param obj: Object to wrap.
    """

    def __init__(self, obj: Any) -> None:
        self.obj = obj

    def __repr__(self) -> str:
        return pformat(self.obj)


def check_encoding(local_path: str) -> None:
    """
    Validate that the path contains only characters in the reported file system
    encoding. On Unix, paths are fundamentally bytes and some platforms do not enforce
    a uniform encoding of file names despite reporting a file system encoding. Such
    paths will be handed to us in Python with "surrogate escapes" in place of the
    unknown characters.

    Since the Dropbox API and our database both require utf-8 encoded paths, we use this
    method to check and fail early on unknown characters.

    :param local_path: Path to check.
    :raises PathError: if the path contains characters with an unknown encoding.
    """
    try:
        local_path.encode()
    except UnicodeEncodeError:
        fs_encoding = sys.getfilesystemencoding()
        error = PathError(
            "Could not upload item",
            f"The file name contains characters outside the "
            f"{fs_encoding} encoding of your file system",
        )
        error.local_path = local_path
        raise error


def check_change_type(event: SyncEvent, allowed_change_types: set[ChangeType]) -> None:
    """
    Check if the sync event has one of passed allowed_change_types.

    :param event: SyncEvent to check.
    :param allowed_change_types: Set of allowed change types.
    :raises ValueError: If the change type is not in the allow list.
    """
    if event.change_type not in allowed_change_types:
        raise ValueError(
            f"Require change_type in {allowed_change_types} but "
            f"found {event.change_type}"
        )
