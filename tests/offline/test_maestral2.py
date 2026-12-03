import errno
import os
import socket
import sys
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from dropbox import files
from watchdog.events import DirCreatedEvent, FileCreatedEvent, FileModifiedEvent

from maestral.client import _DropboxSDK
from maestral.errorhandling import get_session_lookup_error_msg
from maestral.exceptions import DataCorruptionError, FileSizeError, SyncError
from maestral.sync import SyncEngine
from maestral.utils import get_newer_version
from maestral.utils.path import content_hash, delete, is_supported_item_mode, walk


def test_dropbox_sdk_upload_extra_headers() -> None:
    sdk = _DropboxSDK("test-token")
    fake_resp = Mock()
    fake_resp.status_code = 200
    fake_resp.content = b'{"ok": true}'
    fake_resp.headers = {"content-type": "application/json"}

    with (
        patch.object(sdk._session, "post", return_value=fake_resp) as post_mock,
        patch.object(sdk, "raise_dropbox_error_for_resp"),
    ):
        res = sdk.request_json_string(
            host="content",
            func_name="files/upload",
            route_style=sdk._ROUTE_STYLE_UPLOAD,
            request_json_arg=b'{"path": "/test.txt"}',
            auth_type="user",
            request_binary=b"hello",
            timeout=30,
            extra_headers={
                "X-Custom-Header": "123",
                "Authorization": "Bearer spoofed",
            },
        )

    assert res.obj_result == '{"ok": true}'
    post_mock.assert_called_once()
    sent_headers = post_mock.call_args.kwargs["headers"]
    assert sent_headers["X-Custom-Header"] == "123"
    # Managed auth header must not be overwritten by extra_headers.
    assert sent_headers["Authorization"] == "Bearer test-token"
    assert sent_headers["Content-Type"] == "application/octet-stream"


def test_dropbox_sdk_non_upload_forwards_extra_headers() -> None:
    sdk = _DropboxSDK("test-token")
    with patch("dropbox.Dropbox.request_json_string", return_value="ok") as super_mock:
        res = sdk.request_json_string(
            host="api",
            func_name="users/get_current_account",
            route_style=sdk._ROUTE_STYLE_RPC,
            request_json_arg=b"null",
            auth_type="user",
            request_binary=None,
            timeout=15,
            extra_headers={"X-Test": "value"},
        )

    assert res == "ok"
    super_mock.assert_called_once_with(
        "api",
        "users/get_current_account",
        sdk._ROUTE_STYLE_RPC,
        b"null",
        "user",
        None,
        timeout=15,
        extra_headers={"X-Test": "value"},
    )


@pytest.mark.parametrize(
    "error,expected_cls",
    [
        (files.UploadSessionAppendError.content_hash_mismatch, DataCorruptionError),
        (files.UploadSessionAppendError.closed, SyncError),
        (files.UploadSessionAppendError.not_found, SyncError),
        (files.UploadSessionAppendError.too_large, FileSizeError),
        (files.UploadSessionAppendError.other, SyncError),
    ],
)
def test_upload_session_append_error_variants(
    error: files.UploadSessionAppendError, expected_cls: type[SyncError]
) -> None:
    _, err_cls = get_session_lookup_error_msg(error)
    assert err_cls is expected_cls


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX sockets/FIFOs only")
def test_special_files_skipped_in_scan_hash_and_events(
    sync: SyncEngine, tmp_path: Path
) -> None:
    dbx_dir = Path(sync.dropbox_path)
    regular = dbx_dir / "regular.txt"
    regular.write_text("hello", encoding="utf-8")

    fifo_path = dbx_dir / "pipe.fifo"
    os.mkfifo(fifo_path)

    sock_path = tmp_path / "test.ipc"
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        # Place socket inside Dropbox root using a short relative path if needed.
        dbx_sock_path = dbx_dir / "zmq.ipc"
        try:
            sock.bind(str(dbx_sock_path))
            active_sock_path = dbx_sock_path
        except OSError:
            sock.bind(str(sock_path))
            active_sock_path = sock_path

        # Mode helper rejects sockets and FIFOs, accepts regular files and dirs.
        assert is_supported_item_mode(os.lstat(regular).st_mode)
        assert is_supported_item_mode(os.lstat(dbx_dir).st_mode)
        assert not is_supported_item_mode(os.lstat(fifo_path).st_mode)
        assert not is_supported_item_mode(os.lstat(active_sock_path).st_mode)

        # content_hash and get_local_hash must return None without error or blocking.
        assert content_hash(str(fifo_path)) == (None, None)
        assert content_hash(str(active_sock_path)) == (None, None)
        assert sync.get_local_hash(str(fifo_path)) is None
        assert sync.get_local_hash(str(active_sock_path)) is None

        # _scandir_with_ignore yields regular file, skips FIFO and socket.
        scanned_names = {entry.name for entry in sync._scandir_with_ignore(dbx_dir)}
        assert "regular.txt" in scanned_names
        assert "pipe.fifo" not in scanned_names
        assert "zmq.ipc" not in scanned_names

        # FSEventHandler drops real-time events for sockets and FIFOs.
        sync.fs_events.disable()
        sync.fs_events.enable()
        sync.fs_events.on_any_event(FileCreatedEvent(str(fifo_path)))
        sync.fs_events.on_any_event(FileCreatedEvent(str(active_sock_path)))
        assert sync.fs_events.local_file_event_queue.empty()
    finally:
        sock.close()


def test_walk_continues_past_vanished_entry(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("a", encoding="utf-8")
    (tmp_path / "b.txt").write_text("b", encoding="utf-8")

    class _VanishingEntry:
        path = str(tmp_path / "vanished.txt")

        def stat(self, *, follow_symlinks: bool = False) -> os.stat_result:
            raise FileNotFoundError(errno.ENOENT, "No such file", self.path)

    def _listdir(root: str) -> list[object]:
        entries = list(os.scandir(root))
        return [_VanishingEntry(), *entries]

    walked = {Path(p).name for p, _ in walk(str(tmp_path), _listdir)}  # type: ignore[arg-type]
    assert walked == {"a.txt", "b.txt"}


def test_delete_force_case_sensitive_missing_respects_raise_error(tmp_path: Path) -> None:
    missing = str(tmp_path / "does_not_exist.txt")
    err = delete(missing, force_case_sensitive=True, raise_error=False)
    assert isinstance(err, FileNotFoundError)

    with pytest.raises(FileNotFoundError):
        delete(missing, force_case_sensitive=True, raise_error=True)


def test_recursive_dir_created_ignore_includes_child_modified(sync: SyncEngine) -> None:
    parent = str(Path(sync.dropbox_path) / "new_folder")
    child = str(Path(parent) / "file.txt")

    with sync.fs_events.ignore(DirCreatedEvent(parent), recursive=True):
        assert sync.fs_events._is_ignored(FileCreatedEvent(child))
        assert sync.fs_events._is_ignored(FileModifiedEvent(child))


def test_get_newer_version_empty_releases() -> None:
    assert get_newer_version("2.0.0", []) is None
    assert get_newer_version("2.0.0", ["2.1.0a1"]) is None
