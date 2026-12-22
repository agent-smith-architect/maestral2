from __future__ import annotations

import logging
import warnings
from pathlib import Path
from unittest import mock

from maestral.core import FileMetadata, PersonalSpaceUsage
from maestral.exceptions import (
    DropboxConnectionError,
    DropboxServerError,
    InsufficientSpaceError,
)
from maestral.main import Maestral
from maestral.manager import _SYNC_ERROR_RETRY_INITIAL
from maestral.models import (
    ChangeType,
    IndexEntry,
    ItemType,
    SyncDirection,
    SyncEvent,
    SyncStatus,
)
from maestral.utils.appdirs import get_log_path


def _file_upload_event(root: Path, rel: str, content: str = "data") -> SyncEvent:
    p = root / rel.lstrip("/")
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")
    return SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Added,
        status=SyncStatus.Queued,
        dbx_path=rel,
        dbx_path_lower=rel.lower(),
        local_path=str(p),
        size=p.stat().st_size,
        completed=0,
        sync_time=0.0,
    )


def test_quota_gate_pauses_uploads_allows_deletions_and_recovers_via_probe(
    m: Maestral, tmp_path: Path
) -> None:
    """P2-1: remote quota error gates further uploads without network calls while
    allowing deletions, and probes get_space_usage() with backoff before retrying."""
    m.sync.dropbox_path = str(tmp_path)
    ev1 = _file_upload_event(tmp_path, "/a.txt", "first")
    ev2 = _file_upload_event(tmp_path, "/b.txt", "second")

    # Seed an indexed file to delete while quota-paused.
    with m.sync._database_access():
        m.sync._index_table.update(
            IndexEntry(
                dbx_path_cased="/old.txt",
                dbx_path_lower="/old.txt",
                dbx_id="id:old",
                item_type=ItemType.File,
                rev="0123456789abcdef",
                content_hash="a" * 64,
                last_sync=1.0,
            )
        )
    del_ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Removed,
        status=SyncStatus.Queued,
        dbx_path="/old.txt",
        dbx_path_lower="/old.txt",
        local_path=str(tmp_path / "old.txt"),
        size=0,
        completed=0,
        sync_time=0.0,
    )

    from datetime import datetime, timezone

    old_md = FileMetadata(
        name="old.txt",
        path_lower="/old.txt",
        path_display="/old.txt",
        id="id:old",
        client_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
        server_modified=datetime(2026, 1, 1, tzinfo=timezone.utc),
        rev="0123456789abcdef",
        size=10,
        content_hash="a" * 64,
        is_downloadable=True,
        symlink_target=None,
        shared=False,
        modified_by=None,
    )
    get_md_mock = mock.Mock(
        side_effect=lambda path, **_kw: old_md if path.lower() == "/old.txt" else None
    )
    upload_mock = mock.Mock(
        side_effect=InsufficientSpaceError(
            "Could not upload file",
            "No space on Dropbox.",
            dbx_path="/a.txt",
            local_path=ev1.local_path,
        )
    )
    delete_mock = mock.Mock()

    with (
        mock.patch.object(m.client, "get_metadata", get_md_mock),
        mock.patch.object(m.client, "upload", upload_mock),
        mock.patch.object(m.client, "remove", delete_mock),
    ):
        r1 = m.sync._create_remote_entry(ev1)
        assert r1.status is SyncStatus.Failed
        assert m.sync.upload_quota_paused is True
        assert upload_mock.call_count == 1
        assert get_md_mock.call_count == 1

        # Second upload is blocked immediately with ZERO network calls and recorded.
        r2 = m.sync._create_remote_entry(ev2)
        assert r2.status is SyncStatus.Failed
        assert upload_mock.call_count == 1
        assert get_md_mock.call_count == 1
        assert {e.dbx_path_lower for e in m.sync.upload_errors} == {"/a.txt", "/b.txt"}

        # Deletions MUST still go through so the user can reclaim quota.
        r_del = m.sync._create_remote_entry(del_ev)
        assert r_del.status is SyncStatus.Done
        delete_mock.assert_called_once()

    # Probe with backoff: still full keeps pause active and does NOT queue retries.
    mgr = m.manager
    now = 100.0
    next_at: float | None = None
    backoff = _SYNC_ERROR_RETRY_INITIAL
    full_usage = PersonalSpaceUsage(used=1000, allocated=1000, team_usage=None)
    free_usage = PersonalSpaceUsage(used=500, allocated=1000, team_usage=None)

    with (
        mock.patch("maestral.manager.time.monotonic", side_effect=lambda: now),
        mock.patch.object(m.client, "get_space_usage", return_value=full_usage) as probe,
        mock.patch.object(m.sync, "queue_upload_error_retries") as retry_spy,
    ):
        next_at, backoff = mgr._maybe_retry_upload_errors(next_at, backoff)
        assert next_at == 160.0
        assert probe.call_count == 0

        now = 160.0
        next_at, backoff = mgr._maybe_retry_upload_errors(next_at, backoff)
        assert probe.call_count == 1
        assert m.sync.upload_quota_paused is True
        assert retry_spy.call_count == 0
        assert backoff == 120.0

    # Once space becomes available, pause clears and stored upload errors retry immediately.
    now = next_at
    with (
        mock.patch("maestral.manager.time.monotonic", side_effect=lambda: now),
        mock.patch.object(m.client, "get_space_usage", return_value=free_usage) as probe,
        mock.patch.object(m.sync, "queue_upload_error_retries") as retry_spy,
    ):
        next_at, backoff = mgr._maybe_retry_upload_errors(next_at, backoff)
        assert probe.call_count == 1
        assert m.sync.upload_quota_paused is False
        retry_spy.assert_called_once_with()
        assert backoff == _SYNC_ERROR_RETRY_INITIAL


def test_sync_error_logs_warning_without_fatal_error_and_traceback_only_at_debug(
    m: Maestral, tmp_path: Path, caplog
) -> None:
    """P2-1 logging: concise WARNING line, traceback only at DEBUG, never fatal_errors."""
    m.sync.dropbox_path = str(tmp_path)
    err = InsufficientSpaceError(
        "Could not upload file",
        "Quota full.",
        dbx_path="/big.bin",
        local_path=str(tmp_path / "big.bin"),
    )

    with caplog.at_level(logging.INFO, logger=m.sync._logger.name):
        try:
            raise err
        except InsufficientSpaceError as exc:
            m.sync._handle_sync_error(exc, direction=SyncDirection.Up)

    # Not classified as a fatal error.
    assert m.fatal_errors == []
    assert len(m.sync.upload_errors) == 1

    warn_records = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warn_records) == 1
    assert "Could not sync big.bin" in warn_records[0].getMessage()
    assert "Quota full." in warn_records[0].getMessage()
    assert warn_records[0].exc_info is None


def test_display_only_space_usage_error_does_not_abort_download_or_startup(
    m: Maestral, tmp_path: Path
) -> None:
    """P3: transient connection/server errors in get_space_usage() must not stop sync."""
    m.sync.dropbox_path = str(tmp_path)
    mgr = m.manager
    mgr.running.set()
    mgr.startup_completed.set()

    with mock.patch.object(
        m.client, "get_space_usage", side_effect=DropboxServerError("503", "down")
    ):
        assert mgr._refresh_space_usage() is None
    assert mgr.running.is_set()

    with mock.patch.object(
        m.client, "get_space_usage", side_effect=DropboxConnectionError("offline", "net")
    ):
        assert mgr._refresh_space_usage() is None
    assert mgr.running.is_set()


def test_disconnect_logs_interruption_cause_at_info(m: Maestral, caplog) -> None:
    """Observability: disconnect cause & worker name are logged at INFO."""
    mgr = m.manager
    mgr.running.set()
    with caplog.at_level(logging.INFO, logger=mgr._logger.name):
        with mgr._handle_sync_thread_errors(mgr.running, mgr.autostart, mgr._generation):
            raise DropboxConnectionError("Cannot connect", "reset") from ConnectionResetError(
                "peer reset"
            )

    messages = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert any("Connection interrupted in" in msg and "ConnectionResetError" in msg for msg in messages)
    assert "Connection lost" in messages


def test_watchdog_runtime_warning_routed_to_maestral_log_without_status_pollution(
    m: Maestral,
) -> None:
    """Observability: watchdog warnings appear in maestral.log, not status/fatal_errors."""
    log_path = Path(get_log_path("maestral", f"{m.config_name}.log"))
    status_before = m._log_handler_info_cache.get_last_message()

    warnings.showwarning(
        RuntimeWarning("Callback with id '1' already exists for watch wd=-1"),
        RuntimeWarning,
        "/opt/env/site-packages/watchdog/observers/inotify.py",
        631,
    )

    for h in m._external_log_handlers:
        h.flush()

    log_text = log_path.read_text(encoding="utf-8")
    assert "Callback with id '1' already exists" in log_text
    assert m._log_handler_info_cache.get_last_message() == status_before
    assert m.fatal_errors == []
