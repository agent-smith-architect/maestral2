"""Local filesystem event handling and in-flight sync activity tracking."""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from queue import Empty, Queue
from stat import S_ISLNK
from threading import Condition, RLock
from typing import TypeGuard, overload

from watchdog import events as _watchdog_events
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

from .models import SyncEvent, SyncStatus
from .utils.path import is_equal_or_child, is_supported_item_mode

__all__ = [
    "_Ignore",
    "FSEventHandler",
    "ActivityNode",
    "ActivityTree",
    "is_moved",
    "is_deleted",
    "is_created",
    "split_moved_event",
]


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
    same type.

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
