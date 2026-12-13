"""
This module defines functions to start and stop the sync daemon and retrieve proxy
objects for a running daemon.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import enum
import fcntl

# system imports
import inspect
import os
import re
import signal
import struct
import subprocess
import sys
import threading
import time
from collections.abc import Iterable
from contextlib import AbstractContextManager
from pprint import pformat
from types import TracebackType
from typing import TYPE_CHECKING, Any, ClassVar

# external imports
import Pyro5
from fasteners import InterProcessLock
from Pyro5.api import (
    Daemon,
    Proxy,
    expose,
    register_class_to_dict,
    register_dict_to_class,
)
from Pyro5.errors import CommunicationError

from . import core, exceptions, models
from .constants import ENV, IS_MACOS
from .database.orm import Model

# local imports
from .utils import exc_info_tuple
from .utils.appdirs import get_runtime_path
from .utils.integration import SystemdNotifier

if TYPE_CHECKING:
    from .main import Maestral


__all__ = [
    "Stop",
    "Start",
    "Lock",
    "maestral_lock",
    "get_maestral_pid",
    "sockpath_for_config",
    "lockpath_for_config",
    "wait_for_startup",
    "is_running",
    "freeze_support",
    "start_maestral_daemon",
    "start_maestral_daemon_process",
    "stop_maestral_daemon_process",
    "MaestralProxy",
    "CommunicationError",
    "SystemdNotifier",
]


# systemd environment
NOTIFY_SOCKET = os.getenv("NOTIFY_SOCKET")
WATCHDOG_USEC = os.getenv("WATCHDOG_USEC")
WATCHDOG_PID = os.getenv("WATCHDOG_PID")
IS_WATCHDOG = WATCHDOG_PID is None or WATCHDOG_PID == str(os.getpid())


URI = "PYRO:maestral.{0}@{1}"
Pyro5.config.THREADPOOL_SIZE_MIN = 2


def freeze_support() -> None:
    """
    Call this as early as possible in the main entry point of a frozen executable.
    This call will start the sync daemon if a matching command line arguments are
    detected and do nothing otherwise.
    """
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("-c")
    parsed_args, _ = parser.parse_known_args()

    if parsed_args.c:
        template = r'.*start_maestral_daemon\("(?P<config_name>\S+)"\).*'
        match = re.match(template, parsed_args.c)

        if match:
            start_maestral_daemon(match["config_name"])
            sys.exit()


class Stop(enum.Enum):
    """Enumeration of daemon exit results"""

    Ok = 0
    Killed = 1
    NotRunning = 2
    Failed = 3


class Start(enum.Enum):
    """Enumeration of daemon start results"""

    Ok = 0
    AlreadyRunning = 1
    Failed = 2
    Uninitialized = 3


# ==== typed IPC serialization =========================================================

_SAFE_DEBUG_ENV_KEYS: tuple[str, ...] = (
    "PATH",
    "HOME",
    "USER",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
    "DISPLAY",
    "WAYLAND_DISPLAY",
    "NOTIFY_SOCKET",
    "WATCHDOG_USEC",
    "WATCHDOG_PID",
    "PYTHONUNBUFFERED",
)

_ALLOWED_ENUMS: dict[str, type[enum.Enum]] = {}
_ALLOWED_DATACLASSES: dict[str, type[Any]] = {}
_ALLOWED_MODELS: dict[str, type[Model]] = {}
_ALLOWED_EXCEPTIONS: dict[str, type[exceptions.MaestralApiError]] = {}


def _register_allowed_ipc_types() -> None:
    for module in (core, models, exceptions):
        for klass_name, klass in inspect.getmembers(module, inspect.isclass):
            if klass.__module__ != module.__name__:
                continue
            if issubclass(klass, enum.Enum):
                _ALLOWED_ENUMS[klass_name] = klass
            elif dataclasses.is_dataclass(klass):
                _ALLOWED_DATACLASSES[klass_name] = klass
            elif issubclass(klass, Model) and klass is not Model:
                _ALLOWED_MODELS[klass_name] = klass
            elif issubclass(klass, exceptions.MaestralApiError):
                _ALLOWED_EXCEPTIONS[klass_name] = klass


_register_allowed_ipc_types()


def _encode_ipc_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, dt.datetime):
        return {"__maestral_type__": "datetime", "iso": value.isoformat()}
    if isinstance(value, (list, tuple)):
        return [_encode_ipc_value(item) for item in value]
    if isinstance(value, dict):
        return {str(k): _encode_ipc_value(v) for k, v in value.items()}
    if (
        isinstance(value, enum.Enum)
        or dataclasses.is_dataclass(value)
        or isinstance(value, (Model, exceptions.MaestralApiError))
    ):
        return serialize_api_types(value)
    raise TypeError(f"Unsupported IPC value type: {type(value).__name__}")


def _decode_ipc_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, dt.datetime):
        return value
    if isinstance(value, (enum.Enum, Model, exceptions.MaestralApiError)):
        return value
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return value
    if isinstance(value, list):
        return [_decode_ipc_value(item) for item in value]
    if isinstance(value, dict):
        if value.get("__maestral_type__") == "datetime":
            iso = value.get("iso")
            if not isinstance(iso, str):
                raise ValueError("Invalid datetime payload in IPC message")
            return dt.datetime.fromisoformat(iso)
        if "__class__" in value and isinstance(value["__class__"], str):
            return deserialize_api_types(value["__class__"], value)
        return {k: _decode_ipc_value(v) for k, v in value.items()}
    raise ValueError(f"Unsupported IPC payload value type: {type(value).__name__}")


def serialize_api_types(obj: Any) -> dict[str, Any]:
    """
    Serializes an explicitly allowed Maestral API object (enum, dataclass, ORM model,
    or MaestralApiError subclass) into a plain field dictionary without pickle.

    :param obj: Object to serialize.
    :returns: Serialized dictionary.
    """
    cls = type(obj)
    class_name = cls.__name__

    if class_name in _ALLOWED_ENUMS and isinstance(obj, _ALLOWED_ENUMS[class_name]):
        return {"__class__": class_name, "value": obj.value}

    if class_name in _ALLOWED_DATACLASSES and isinstance(
        obj, _ALLOWED_DATACLASSES[class_name]
    ):
        fields = {
            f.name: _encode_ipc_value(getattr(obj, f.name))
            for f in dataclasses.fields(cls)
        }
        return {"__class__": class_name, "fields": fields}

    if class_name in _ALLOWED_MODELS and isinstance(obj, _ALLOWED_MODELS[class_name]):
        fields = {
            col.name: _encode_ipc_value(getattr(obj, col.name))
            for col in cls.__columns__
        }
        return {"__class__": class_name, "fields": fields}

    if class_name in _ALLOWED_EXCEPTIONS and isinstance(
        obj, _ALLOWED_EXCEPTIONS[class_name]
    ):
        payload: dict[str, Any] = {
            "__class__": class_name,
            "title": obj.title,
            "message": obj.message,
            "dbx_path": obj.dbx_path,
            "dbx_path_from": obj.dbx_path_from,
            "local_path": obj.local_path,
            "local_path_from": obj.local_path_from,
        }
        if isinstance(obj, exceptions.DatabaseError):
            payload["sqlite_errorcode"] = obj.sqlite_errorcode
        return payload

    raise TypeError(f"Refusing to serialize unregistered IPC class: {class_name}")


def deserialize_api_types(class_name: str, d: dict[str, Any]) -> Any:
    """
    Deserializes an explicitly allowlisted Maestral API type from a field dictionary.
    Rejects unregistered classes, unknown fields, and legacy pickle payloads.

    :param class_name: Name of class to deserialize.
    :param d: Dictionary of serialized class fields.
    :returns: Deserialized object.
    """
    if not isinstance(d, dict):
        raise ValueError(f"Invalid IPC payload for {class_name}")

    if class_name in _ALLOWED_ENUMS:
        if "value" not in d:
            raise ValueError(f"Missing enum value for {class_name}")
        return _ALLOWED_ENUMS[class_name](d["value"])

    if class_name in _ALLOWED_DATACLASSES:
        cls = _ALLOWED_DATACLASSES[class_name]
        raw_fields = d.get("fields")
        if not isinstance(raw_fields, dict):
            raise ValueError(f"Missing dataclass fields for {class_name}")
        expected = {f.name for f in dataclasses.fields(cls)}
        if set(raw_fields.keys()) != expected:
            raise ValueError(
                f"Unexpected fields for {class_name}: {sorted(raw_fields.keys())}"
            )
        decoded = {k: _decode_ipc_value(v) for k, v in raw_fields.items()}
        return cls(**decoded)

    if class_name in _ALLOWED_MODELS:
        model_cls = _ALLOWED_MODELS[class_name]
        raw_fields = d.get("fields")
        if not isinstance(raw_fields, dict):
            raise ValueError(f"Missing model fields for {class_name}")
        allowed_cols = {col.name for col in model_cls.__columns__}
        if not set(raw_fields.keys()).issubset(allowed_cols):
            raise ValueError(
                f"Unexpected columns for {class_name}: {sorted(raw_fields.keys())}"
            )
        decoded = {k: _decode_ipc_value(v) for k, v in raw_fields.items()}
        return model_cls(**decoded)

    if class_name in _ALLOWED_EXCEPTIONS:
        exc_cls = _ALLOWED_EXCEPTIONS[class_name]
        title = d.get("title")
        message = d.get("message", "")
        if not isinstance(title, str) or not isinstance(message, str):
            raise ValueError(f"Invalid exception fields for {class_name}")
        for path_key in ("dbx_path", "dbx_path_from", "local_path", "local_path_from"):
            val = d.get(path_key)
            if val is not None and not isinstance(val, str):
                raise ValueError(f"Invalid {path_key} field for {class_name}")
        kwargs: dict[str, Any] = {
            "title": title,
            "message": message,
            "dbx_path": d.get("dbx_path"),
            "dbx_path_from": d.get("dbx_path_from"),
            "local_path": d.get("local_path"),
            "local_path_from": d.get("local_path_from"),
        }
        if issubclass(exc_cls, exceptions.DatabaseError):
            code = d.get("sqlite_errorcode")
            if code is not None and (isinstance(code, bool) or not isinstance(code, int)):
                raise ValueError("Invalid sqlite_errorcode for DatabaseError")
            kwargs["sqlite_errorcode"] = code
        return exc_cls(**kwargs)

    raise ValueError(f"Refusing to deserialize unregistered IPC class: {class_name}")


for _registry in (
    _ALLOWED_ENUMS,
    _ALLOWED_DATACLASSES,
    _ALLOWED_MODELS,
    _ALLOWED_EXCEPTIONS,
):
    for _klass_name, _klass in _registry.items():
        register_class_to_dict(_klass, serialize_api_types)
        register_dict_to_class(_klass_name, deserialize_api_types)


_MAESTRAL_RPC_EXPOSED_NAMES: frozenset[str] = frozenset(
    {
        "account_profile_pic_path",
        "bandwidth_limit_down",
        "bandwidth_limit_up",
        "check_for_updates",
        "clear_fatal_errors",
        "complete_startup_sync",
        "config_name",
        "connected",
        "create_dropbox_directory",
        "create_shared_link",
        "dropbox_path",
        "exclude_items",
        "excluded_items",
        "excluded_status",
        "fatal_errors",
        "get_account_info",
        "get_activity",
        "get_auth_url",
        "get_conf",
        "get_file_diff",
        "get_file_status",
        "get_history",
        "get_metadata",
        "get_profile_pic",
        "get_space_usage",
        "get_state",
        "get_status_summary",
        "include_items",
        "link",
        "list_folder",
        "list_folder_iterator",
        "list_revisions",
        "list_shared_links",
        "log_level",
        "move_dropbox_directory",
        "notification_level",
        "notification_snooze",
        "paused",
        "pausing",
        "pending_dropbox_folder",
        "pending_first_download",
        "pending_link",
        "rebuild_index",
        "reset_sync_state",
        "restore",
        "revoke_shared_link",
        "running",
        "set_conf",
        "set_state",
        "shutdown_daemon",
        "start_sync",
        "status",
        "status_change_longpoll",
        "stop_sync",
        "sync_errors",
        "to_local_path",
        "unlink",
        "version",
        "wait_for_startup_preflight",
    }
)


def _coerce_rpc_args(
    method_name: str, args: tuple[Any, ...], kwargs: dict[str, Any]
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """
    Reconstructs enum/datetime arguments that Pyro5 Serpent encodes as plain strings
    (notably ``create_shared_link``'s ``visibility``, ``access_level``, and ``expires``).
    """
    if method_name != "create_shared_link":
        return args, kwargs

    arg_list = list(args)
    kw = dict(kwargs)

    # Signature: (dbx_path, visibility=..., access_level=..., allow_download=None, password=None, expires=None)
    if len(arg_list) > 1 and isinstance(arg_list[1], str):
        arg_list[1] = core.LinkAudience(arg_list[1])
    if "visibility" in kw and isinstance(kw["visibility"], str):
        kw["visibility"] = core.LinkAudience(kw["visibility"])

    if len(arg_list) > 2 and isinstance(arg_list[2], str):
        arg_list[2] = core.LinkAccessLevel(arg_list[2])
    if "access_level" in kw and isinstance(kw["access_level"], str):
        kw["access_level"] = core.LinkAccessLevel(kw["access_level"])

    if len(arg_list) > 5 and isinstance(arg_list[5], str):
        arg_list[5] = dt.datetime.fromisoformat(arg_list[5])
    if "expires" in kw and isinstance(kw["expires"], str):
        kw["expires"] = dt.datetime.fromisoformat(kw["expires"])

    return tuple(arg_list), kw


def _create_rpc_facade(target: Maestral) -> Any:
    """
    Wraps ``target`` in an object that exposes only the explicit allowlisted RPC
    methods and properties to Pyro5, hiding internal components (``cred_storage``,
    ``client``, ``sync``, ``manager``, ``close``, etc.).
    """
    cls_attrs: dict[str, Any] = {}
    target_cls = type(target)

    for name in _MAESTRAL_RPC_EXPOSED_NAMES:
        attr = getattr(target_cls, name, None)
        if attr is None:
            continue
        if isinstance(attr, property):
            def _make_prop(prop_name: str, has_setter: bool) -> property:
                def fget(self: Any) -> Any:
                    return getattr(self._target, prop_name)

                fget.__name__ = prop_name
                expose(fget)

                if has_setter:
                    def fset(self: Any, val: Any) -> None:
                        setattr(self._target, prop_name, val)

                    fset.__name__ = prop_name
                    expose(fset)
                    return property(fget, fset)
                return property(fget)

            cls_attrs[name] = _make_prop(name, attr.fset is not None)
        elif callable(attr):
            def _make_method(method_name: str) -> Any:
                def method(self: Any, *args: Any, **kwargs: Any) -> Any:
                    coerced_args, coerced_kwargs = _coerce_rpc_args(
                        method_name, args, kwargs
                    )
                    return getattr(self._target, method_name)(
                        *coerced_args, **coerced_kwargs
                    )

                method.__name__ = method_name
                return expose(method)

            cls_attrs[name] = _make_method(name)

    def _init(self: Any, wrapped: Maestral) -> None:
        self._target = wrapped

    cls_attrs["__init__"] = _init
    facade_cls = type("_MaestralRPCFacade", (), cls_attrs)
    return facade_cls(target)


# ==== interprocess locking ============================================================


class Lock:
    """An inter-process and inter-thread lock

    This internally uses :class:`fasteners.InterProcessLock` but provides non-blocking
    acquire. It also guarantees thread-safety when using the :meth:`singleton` class
    method to create / retrieve a lock instance.

    :param path: Path of the lock file to use / create.
    """

    _instances: ClassVar[dict[str, Lock]] = {}
    _singleton_lock = threading.Lock()

    @classmethod
    def singleton(cls, path: str) -> Lock:
        """
        Retrieve an existing lock object with a given 'name' or create a new one. Use
        this method for thread-safe locks.

        :param path: Path of the lock file to use / create.
        """
        with cls._singleton_lock:
            path = os.path.abspath(path)

            if path not in cls._instances:
                cls._instances[path] = cls(path)

            return cls._instances[path]

    def __init__(self, path: str) -> None:
        self.path = path
        self.pid = os.getpid()
        self._external_lock = InterProcessLock(self.path)
        self._lock = threading.RLock()

    def acquire(self) -> bool:
        """
        Attempts to acquire the given lock.

        :returns: Whether the acquisition succeeded.
        """
        with self._lock:
            if self._external_lock.acquired:
                return False
            return self._external_lock.acquire(blocking=False)

    def release(self) -> None:
        """Release the previously acquired lock."""
        with self._lock:
            if not self._external_lock.acquired:
                raise RuntimeError(
                    "Cannot release a lock, it was acquired by a different process"
                )

            self._external_lock.release()

    def locked(self) -> bool:
        """
        Checks if the lock is currently held by any thread or process.

        :returns: Whether the lock is acquired.
        """
        with self._lock:
            gotten = self.acquire()
            if gotten:
                self.release()
            return not gotten

    def locking_pid(self) -> int | None:
        """
        Returns the PID of the process which currently holds the lock or ``None``. This
        should work on macOS, OpenBSD and Linux but may fail on some platforms. Always
        use :meth:`locked` to check if the lock is held by any process.

        :returns: The PID of the process which currently holds the lock or ``None``.
        """
        with self._lock:
            if self._external_lock.acquired:
                return self.pid

            try:
                with open(self._external_lock.path, "a") as fh:
                    if IS_MACOS:
                        fmt = "qqihh"
                        pid_index = 2
                        flock = struct.pack(fmt, 0, 0, 0, fcntl.F_WRLCK, 0)
                    else:
                        fmt = "hhqqih"
                        pid_index = 4
                        flock = struct.pack(fmt, fcntl.F_WRLCK, 0, 0, 0, 0, 0)

                    lockdata = fcntl.fcntl(fh.fileno(), fcntl.F_GETLK, flock)
            except OSError:
                return None

            lockdata_list = struct.unpack(fmt, lockdata)
            pid = lockdata_list[pid_index]

            if pid > 0:
                return pid

            return None


# ==== helpers for daemon management ===================================================


def _send_signal(pid: int, sig: int) -> None:
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        pass


def maestral_lock(config_name: str) -> Lock:
    """
    Returns an inter-process and inter-thread lock for Maestral. This is a wrapper
    around :class:`Lock` which fills out the appropriate lockfile path for the given
    config name.

    :param config_name: The name of the Maestral configuration.
    :returns: Lock instance for the config name
    """
    name = f"{config_name}.lock"
    path = get_runtime_path("maestral")
    return Lock.singleton(os.path.join(path, name))


def sockpath_for_config(config_name: str) -> str:
    """
    Returns the unix socket location to be used for the config. This should default to
    the apps runtime directory + 'CONFIG_NAME.sock'.

    :param config_name: The name of the Maestral configuration.
    :returns: Socket path.
    """
    return get_runtime_path("maestral", f"{config_name}.sock")


def lockpath_for_config(config_name: str) -> str:
    """
    Returns the lock file location to be used for the config. This will be the apps
    runtime directory + 'CONFIG_NAME.lock'.

    :param config_name: The name of the Maestral configuration.
    :returns: Path of lock file to use.
    """
    return get_runtime_path("maestral", f"{config_name}.lock")


def get_maestral_pid(config_name: str) -> int | None:
    """
    Returns the PID of the daemon if it is running, ``None`` otherwise.

    :param config_name: The name of the Maestral configuration.
    :returns: The daemon's PID.
    """
    return maestral_lock(config_name).locking_pid()


def is_running(config_name: str) -> bool:
    """
    Checks if a daemon is currently running.

    :param config_name: The name of the Maestral configuration.
    :returns: Whether the daemon is running.
    """
    return maestral_lock(config_name).locked()


def wait_for_startup(config_name: str, timeout: float = 30) -> None:
    """
    Waits until we can communicate with the maestral daemon for ``config_name``.

    :param config_name: Configuration to connect to.
    :param timeout: Timeout it seconds until we raise an error.
    :raises CommunicationError: if we cannot communicate with the daemon within the
        given timeout.
    """
    sock_name = sockpath_for_config(config_name)
    maestral_daemon = Proxy(URI.format(config_name, "./u:" + sock_name))

    t0 = time.time()

    while True:
        try:
            maestral_daemon._pyroBind()
            return
        except Exception as exc:
            if time.time() - t0 > timeout:
                raise exc
            else:
                time.sleep(0.2)
        finally:
            maestral_daemon._pyroRelease()


# ==== main functions to manage daemon =================================================


def start_maestral_daemon(
    config_name: str = "maestral",
    log_to_stderr: bool = False,
    *,
    defer_ready: bool = False,
    shutdown_event: threading.Event | None = None,
) -> None:
    """
    Starts the Maestral daemon with event loop in the current thread.

    Startup is race free: there will never be more than one daemon running with the same
    config name. The daemon is a :class:`maestral.main.Maestral` instance which is
    exposed as Pyro daemon object and listens for requests on a unix domain socket. This
    call starts an asyncio event loop to process client requests and blocks until the
    event loop shuts down. On macOS, the event loop is integrated with Cocoa's
    CFRunLoop. This allows processing Cocoa events and callbacks, for instance for
    desktop notifications.

    :param config_name: The name of the Maestral configuration to use.
    :param log_to_stderr: If ``True``, write logs to stderr.
    :raises RuntimeError: if a daemon for the given ``config_name`` is already running.
    """

    import asyncio

    from .logging import scoped_logger, setup_logging
    from .main import Maestral

    early_handlers = setup_logging(config_name, stderr=log_to_stderr)
    dlogger = scoped_logger(__name__, config_name)
    root_logger = scoped_logger("maestral", config_name)
    sd_notifier = SystemdNotifier()

    dlogger.info("Starting daemon")

    # ==== Process and thread management ===========================================

    if threading.current_thread() is not threading.main_thread():
        msg = "Must run daemon in main thread"
        dlogger.error(msg)
        for handler in early_handlers:
            root_logger.removeHandler(handler)
            handler.close()
        raise RuntimeError(msg)

    safe_env = {k: os.environ[k] for k in _SAFE_DEBUG_ENV_KEYS if k in os.environ}
    dlogger.debug("Diagnostic environment:\n%s", pformat(safe_env))

    # Acquire PID lock file.
    lock = maestral_lock(config_name)

    if lock.acquire():
        dlogger.debug("Acquired daemon lock: %r", lock.path)
    else:
        dlogger.error("Could not acquire lock, daemon is already running")
        for handler in early_handlers:
            root_logger.removeHandler(handler)
            handler.close()
        return

    maestral_daemon: Maestral | None = None
    loop: asyncio.AbstractEventLoop | None = None
    watchdog_task: asyncio.Task[None] | None = None
    try:
        # ==== System integration ======================================================
        # Integrate with CFRunLoop on macOS using RubiconEventLoop directly (avoids
        # deprecated asyncio event loop policy APIs on Python 3.14+ / rubicon-objc 0.6+).
        if IS_MACOS:
            dlogger.debug("Integrating with CFEventLoop")

            from rubicon.objc import eventloop as rubicon_eventloop

            if hasattr(rubicon_eventloop, "RubiconEventLoop"):
                loop = rubicon_eventloop.RubiconEventLoop()
            else:
                loop = rubicon_eventloop.EventLoopPolicy().new_event_loop()
        else:
            loop = asyncio.new_event_loop()

        # ==== Run Maestral as Pyro server =============================================
        # Get socket for config name.
        sockpath = sockpath_for_config(config_name)
        dlogger.debug("Socket path: %r", sockpath)

        # Clean up old socket.
        try:
            os.remove(sockpath)
        except (FileNotFoundError, NotADirectoryError):
            pass

        # Expose maestral as Pyro server.
        dlogger.debug("Creating Pyro daemon")

        shutdown_future = loop.create_future()
        maestral_daemon = Maestral(
            config_name,
            log_to_stderr=log_to_stderr,
            event_loop=loop,
            shutdown_future=shutdown_future,
            awaiting_startup=defer_ready,
        )
        rpc_facade = _create_rpc_facade(maestral_daemon)

        dlogger.debug("Starting event loop")

        with Daemon(unixsocket=sockpath) as daemon:
            try:
                os.chmod(sockpath, 0o600)
            except OSError:
                dlogger.warning("Could not tighten permissions on socket %r", sockpath)
            daemon.register(rpc_facade, f"maestral.{config_name}")

            # Reduce Pyro's housekeeping frequency from 2 sec to 20 sec.
            # This avoids constantly waking the CPU when we are idle.
            if daemon.transportServer.housekeeper:
                daemon.transportServer.housekeeper.waittime = 20

            for socket in daemon.sockets:
                loop.add_reader(socket.fileno(), daemon.events, daemon.sockets)

            # Handle sigterm gracefully.
            signals = (signal.SIGHUP, signal.SIGTERM, signal.SIGINT)
            for s in signals:
                loop.add_signal_handler(s, maestral_daemon.shutdown_daemon)

            # Notify systemd only after initialization, socket binding, and signal
            # handlers are in place.
            if NOTIFY_SOCKET:
                dlogger.debug("Running as systemd notify service")
                dlogger.debug("NOTIFY_SOCKET = %s", NOTIFY_SOCKET)

            if not defer_ready:
                sd_notifier.notify("READY=1")

            # Notify systemd periodically if alive.
            if IS_WATCHDOG and WATCHDOG_USEC:
                async def periodic_watchdog() -> None:
                    if WATCHDOG_USEC:
                        sleep = int(WATCHDOG_USEC)
                        while True:
                            sd_notifier.notify("WATCHDOG=1")
                            await asyncio.sleep(sleep / (2 * 10**6))

                dlogger.debug("Running as systemd watchdog service")
                dlogger.debug("WATCHDOG_USEC = %s", WATCHDOG_USEC)
                dlogger.debug("WATCHDOG_PID = %s", WATCHDOG_PID)
                watchdog_task = loop.create_task(periodic_watchdog())

            loop.run_until_complete(shutdown_future)

            if shutdown_event is not None:
                shutdown_event.set()

            for socket in daemon.sockets:
                loop.remove_reader(socket.fileno())

            # Prevent Pyro housekeeping from blocking shutdown.
            daemon.transportServer.housekeeper = None

    except Exception as exc:
        err_msg = str(exc) or type(exc).__name__
        dlogger.error(err_msg, exc_info=True)
        raise
    finally:
        # Notify systemd that we are shutting down.
        sd_notifier.notify("STOPPING=1")

        if watchdog_task is not None and not watchdog_task.done():
            watchdog_task.cancel()
            if loop is not None and not loop.is_closed():
                loop.run_until_complete(
                    asyncio.gather(watchdog_task, return_exceptions=True)
                )

        if maestral_daemon is not None:
            maestral_daemon.close()
        else:
            for handler in early_handlers:
                root_logger.removeHandler(handler)
                handler.close()
        if loop is not None and not loop.is_closed():
            loop.close()

        lock.release()


def _spawn_detached_process(args: list[str], env: dict[str, str]) -> int:
    """
    Spawns a detached background process in a new session while preserving
    ``close_fds=True`` semantics cleanly on both Linux and macOS, without leaving an
    unwaited ``Popen`` handle, inherited caller stdio pipes, or per-fd
    ``POSIX_SPAWN_CLOSE`` races (which fail with ``EBADF`` on macOS non-inherited
    descriptors such as ``kqueue``).
    """
    r_fd, w_fd = os.pipe()
    try:
        launcher = (
            "import os\n"
            f"os.set_inheritable({w_fd}, False)\n"
            f"pid = os.posix_spawn({args[0]!r}, {args!r}, os.environ)\n"
            f"os.write({w_fd}, str(pid).encode())\n"
        )
        subprocess.run(
            [sys.executable, "-S", "-c", launcher],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
            pass_fds=(w_fd,),
            start_new_session=True,
            check=True,
        )
        os.close(w_fd)
        w_fd = -1
        chunks: list[bytes] = []
        while chunk := os.read(r_fd, 64):
            chunks.append(chunk)
        return int(b"".join(chunks).decode().strip())
    finally:
        if w_fd != -1:
            os.close(w_fd)
        os.close(r_fd)


def start_maestral_daemon_process(
    config_name: str = "maestral", timeout: float = 30
) -> Start:
    """
    Starts the Maestral daemon in a new process by calling :func:`start_maestral_daemon`.

    Startup is race free: there will never be more than one daemon running for the same
    config name. This function will use :obj:`sys.executable` as a Python executable to
    start the daemon.

    Environment variables from the current process will be preserved and updated with
    the environment variables defined in :const:`constants.ENV`.

    :param config_name: The name of the Maestral configuration to use.
    :param timeout: Time in sec to wait for daemon to start.
    :returns: :attr:`Start.Ok` if successful, :attr:`Start.AlreadyRunning` if the daemon
        was already running or :attr:`Start.Failed` if startup failed. It is possible
        that :attr:`Start.Ok` may be returned instead of :attr:`Start.AlreadyRunning`
        in case of a race but the daemon is nevertheless started only once.
    """
    if is_running(config_name):
        return Start.AlreadyRunning

    script = (
        f"import maestral.daemon; maestral.daemon.start_maestral_daemon({config_name!r})"
    )

    env = os.environ.copy()
    env.update(ENV)

    pid = _spawn_detached_process([sys.executable, "-c", script], env)

    try:
        wait_for_startup(config_name, timeout)
    except Exception as exc:
        from .logging import scoped_logger, setup_logging

        root_logger = scoped_logger("maestral", config_name)
        err_handlers = setup_logging(config_name, stderr=False)
        clogger = scoped_logger(__name__, config_name)

        try:
            clogger.error(
                "Could not communicate with daemon", exc_info=exc_info_tuple(exc)
            )

            # Let's check if the daemon is running
            try:
                os.kill(pid, 0)
                clogger.error("Daemon is running but not responsive, killing now")
            except OSError:
                clogger.error("Daemon quit unexpectedly")
            else:
                _send_signal(pid, signal.SIGTERM)
        finally:
            for handler in err_handlers:
                root_logger.removeHandler(handler)
                handler.close()

        return Start.Failed
    else:
        return Start.Ok


def stop_maestral_daemon_process(
    config_name: str = "maestral", timeout: float = 10
) -> Stop:
    """Stops a maestral daemon process by finding its PID and shutting it down.

    This function first tries to shut down Maestral gracefully. If this fails and we
    know its PID, it will send SIGTERM. If that fails as well, it will send SIGKILL to
    the process.

    :param config_name: The name of the Maestral configuration to use.
    :param timeout: Number of sec to wait for daemon to shut down before killing it.
    :returns: :attr:`Stop.Ok` if successful, :attr:`Stop.Killed` if killed,
        :attr:`Stop.NotRunning` if the daemon was not running and :attr:`Stop.Failed`
        if killing the process failed because we could not retrieve its PID.
    """
    if not is_running(config_name):
        return Stop.NotRunning

    pid = get_maestral_pid(config_name)

    if not pid:
        # Cannot send SIGTERM to process if we don't know its pid.
        return Stop.Failed

    _send_signal(pid, signal.SIGTERM)

    while timeout > 0:
        if not is_running(config_name):
            return Stop.Ok
        else:
            time.sleep(0.2)
            timeout -= 0.2

    # Kill.
    _send_signal(pid, signal.SIGKILL)
    return Stop.Killed


class MaestralProxy(AbstractContextManager["MaestralProxy"]):
    """A Proxy to the Maestral daemon

    All methods and properties of Maestral's public API are accessible and calls /
    access will be forwarded to the corresponding Maestral instance. This class can be
    used as a context manager to close the connection to the daemon on exit.

    :Example:

        Use MaestralProxy as a context manager:

        >>> import src.maestral.cli.cli_info
        >>> with MaestralProxy() as m:
        ...     print(src.maestral.cli.cli_info.status)

        Use MaestralProxy directly:

        >>> import src.maestral.cli.cli_info
        >>> m = MaestralProxy()
        >>> print(src.maestral.cli.cli_info.status)
        >>> m._disconnect()

    :ivar _is_fallback: Whether we are using an actual Maestral instance as fallback
        instead of a Proxy.

    :param config_name: The name of the Maestral configuration to use.
    :param fallback: If ``True``, a new instance of Maestral will be created in the
        current process when the daemon is not running.
    :raises CommunicationError: if the daemon is running but cannot be reached or if the
        daemon is not running and ``fallback`` is ``False``.
    """

    _m: Maestral | Proxy

    def __init__(self, config_name: str = "maestral", fallback: bool = False) -> None:
        self._config_name = config_name
        self._is_fallback = False

        if is_running(config_name):
            sock_name = sockpath_for_config(config_name)

            # print remote tracebacks locally
            sys.excepthook = Pyro5.errors.excepthook

            self._m = Proxy(URI.format(config_name, "./u:" + sock_name))
            try:
                self._m._pyroBind()
            except CommunicationError:
                self._m._pyroRelease()
                raise

        elif fallback:
            from .main import Maestral

            self._m = Maestral(config_name)
        else:
            raise CommunicationError(f"Could not get proxy for '{config_name}'")

        self._is_fallback = not isinstance(self._m, Proxy)

    def _disconnect(self) -> None:
        if isinstance(self._m, Proxy):
            self._m._pyroRelease()
        else:
            self._m.close()

    def __enter__(self) -> MaestralProxy:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._disconnect()
        del self._m

    def __getattr__(self, item: str) -> Any:
        if item.startswith("_"):
            super().__getattribute__(item)
        elif isinstance(self._m, Proxy):
            return self._m.__getattr__(item)
        else:
            return self._m.__getattribute__(item)

    def __setattr__(self, key: str, value: Any) -> None:
        if key.startswith("_"):
            super().__setattr__(key, value)
        else:
            self._m.__setattr__(key, value)

    def __dir__(self) -> Iterable[str]:
        own_result = dir(self.__class__) + list(self.__dict__.keys())
        proxy_result = [k for k in self._m.__dir__() if not k.startswith("_")]

        return sorted(set(own_result) | set(proxy_result))

    def __repr__(self) -> str:
        return (
            f"<{self.__class__.__name__}(config={self._config_name!r}, "
            f"is_fallback={self._is_fallback})>"
        )
