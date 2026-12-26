import os
from pathlib import Path
from unittest import mock

import pytest

from maestral.core import AccountType, FullAccount, TeamRootInfo, UserRootInfo
from maestral.exceptions import MaestralApiError, NoDropboxDirError
from maestral.main import Maestral
from maestral.utils.appdirs import get_home_dir
from maestral.utils.path import delete, generate_cc_name


def fake_linked(m: Maestral, account_info: FullAccount) -> None:
    m.client.get_account_info = mock.Mock(return_value=account_info)  # type: ignore
    m.cred_storage.save_creds("account_id", "1234")


def verify_folder_structure(root: str, structure: dict) -> None:
    for name, children in structure.items():
        path = os.path.join(root, name)
        assert os.path.exists(path)

        verify_folder_structure(path, children)


def create_folder_structure(root: str, structure: dict) -> None:
    for name, children in structure.items():
        path = os.path.join(root, name)
        os.makedirs(path)

        create_folder_structure(path, children)


account_info = FullAccount(
    account_id="",
    display_name="",
    email="",
    profile_photo_url="",
    email_verified=False,
    disabled=False,
    country=None,
    locale="",
    team=None,
    team_member_id=None,
    account_type=AccountType.Business,
    root_info=UserRootInfo("", ""),
)


def test_migrate_path_root_user_to_team(m: Maestral) -> None:
    new_namespace_id = "2"
    home_path = "/John Doe"

    # patch client and sync engine

    account_info.root_info = TeamRootInfo(
        root_namespace_id=new_namespace_id,
        home_namespace_id="1",
        home_path=home_path,
    )

    fake_linked(m, account_info)

    home = get_home_dir()
    local_dropbox_dir = generate_cc_name(home + "/Dropbox", suffix="test runner")
    os.makedirs(local_dropbox_dir)

    try:
        m.sync.dropbox_path = local_dropbox_dir

        m.set_state("account", "path_root_type", "user")
        m.set_state("account", "path_root_nsid", "1")
        m.set_state("account", "home_path", "")

        # define folder structures before and after migration

        dir_layout_old = {
            "Documents": {},
            "Photos": {
                "March 2019": {},
            },
            "John Doe": {},
            "Personal": {},
        }

        dir_layout_new = {
            "John Doe": {
                "Documents": {},
                "Photos": {
                    "March 2019": {},
                },
                "John Doe": {},
                "Personal": {},
            }
        }

        # create folder structure before migration

        create_folder_structure(local_dropbox_dir, dir_layout_old)

        # migrate folder structure and verify migration

        m.manager.check_and_update_path_root()

        verify_folder_structure(local_dropbox_dir, dir_layout_new)

        assert m.get_state("account", "path_root_type") == "team"
        assert m.get_state("account", "path_root_nsid") == new_namespace_id
        assert m.get_state("account", "home_path") == home_path

    finally:
        delete(local_dropbox_dir)


def test_migrate_path_root_team_to_user(m: Maestral) -> None:
    new_namespace_id = "1"

    # patch client and sync engine

    account_info.root_info = UserRootInfo(
        root_namespace_id=new_namespace_id,
        home_namespace_id=new_namespace_id,
    )

    fake_linked(m, account_info)

    home = get_home_dir()
    local_dropbox_dir = generate_cc_name(home + "/Dropbox", suffix="test runner")
    os.makedirs(local_dropbox_dir)

    try:
        m.sync.dropbox_path = local_dropbox_dir

        m.set_state("account", "path_root_type", "team")
        m.set_state("account", "path_root_nsid", "2")
        m.set_state("account", "home_path", "/John Doe")

        # define folder structures before and after migration

        dir_layout_old = {
            "John Doe": {
                "Documents": {},
                "Photos": {
                    "March 2019": {},
                },
                "John Doe": {},
                "Personal": {},
            },
            "Team folder 1": {},
            "Team folder 2": {
                "Subfolder": {},
            },
        }

        dir_layout_new = {
            "Documents": {},
            "Photos": {
                "March 2019": {},
            },
            "John Doe": {},
            "Personal": {},
        }

        # create folder structure before migration

        create_folder_structure(local_dropbox_dir, dir_layout_old)

        # migrate folder structure and verify migration

        m.manager.check_and_update_path_root()

        verify_folder_structure(local_dropbox_dir, dir_layout_new)

        assert m.get_state("account", "path_root_type") == "user"
        assert m.get_state("account", "path_root_nsid") == new_namespace_id
        assert m.get_state("account", "home_path") == ""

    finally:
        delete(local_dropbox_dir)


def test_migrate_path_root_team_to_team(m: Maestral) -> None:
    new_namespace_id = "3"

    # patch client and sync engine

    account_info.root_info = TeamRootInfo(
        root_namespace_id=new_namespace_id,
        home_namespace_id="1",
        home_path="/John Doe",
    )

    fake_linked(m, account_info)

    home = get_home_dir()
    local_dropbox_dir = generate_cc_name(home + "/Dropbox", suffix="test runner")
    os.makedirs(local_dropbox_dir)

    try:
        m.sync.dropbox_path = local_dropbox_dir

        m.set_state("account", "path_root_type", "team")
        m.set_state("account", "path_root_nsid", "2")
        m.set_state("account", "home_path", "/John Doe")

        # define folder structures before and after migration

        dir_layout_old = {
            "John Doe": {
                "Documents": {},
                "Photos": {
                    "March 2019": {},
                },
                "John Doe": {},
                "Personal": {},
            },
            "Team folder 1": {},
            "Team folder 2": {
                "Subfolder": {},
            },
        }

        dir_layout_new = {
            "John Doe": {
                "Documents": {},
                "Photos": {
                    "March 2019": {},
                },
                "John Doe": {},
                "Personal": {},
            },
        }

        # create folder structure before migration

        create_folder_structure(local_dropbox_dir, dir_layout_old)

        # migrate folder structure and verify migration

        m.manager.check_and_update_path_root()

        verify_folder_structure(local_dropbox_dir, dir_layout_new)

        assert m.get_state("account", "path_root_type") == "team"
        assert m.get_state("account", "path_root_nsid") == new_namespace_id
        assert m.get_state("account", "home_path") == "/John Doe"

    finally:
        delete(local_dropbox_dir)


def test_migrate_path_root_error(m: Maestral) -> None:
    new_namespace_id = "2"
    home_path = "/John Doe"

    # patch client and sync engine

    account_info.root_info = TeamRootInfo(
        root_namespace_id=new_namespace_id,
        home_namespace_id="1",
        home_path=home_path,
    )

    fake_linked(m, account_info)

    home = get_home_dir()
    local_dropbox_dir = generate_cc_name(home + "/Dropbox", suffix="test runner")

    m.sync.dropbox_path = local_dropbox_dir

    m.set_state("account", "path_root_type", "user")
    m.set_state("account", "path_root_nsid", "1")
    m.set_state("account", "home_path", "")

    # attempt to migrate folder structure without Dropbox dir

    with pytest.raises(NoDropboxDirError):
        m.manager.check_and_update_path_root()


def test_leave_team_with_unjournaled_partial_move(m: Maestral, tmp_path: Path) -> None:
    from dataclasses import replace

    root = tmp_path / "Dropbox"
    staging = root / "tmp12345678"  # mkdtemp name from older versions
    staging.mkdir(parents=True)
    (root / "already-moved.txt").write_text("personal")
    (staging / "pending.txt").write_text("also personal")
    m.sync.dropbox_path = str(root)
    m.set_state("account", "path_root_type", "team")
    m.set_state("account", "path_root_nsid", "2")
    m.set_state("account", "home_path", "/Alice")
    fake_linked(m, replace(account_info, root_info=UserRootInfo("1", "1")))

    with pytest.raises(MaestralApiError, match="personal folder is missing"):
        m.manager.check_and_update_path_root()

    assert (root / "already-moved.txt").read_text() == "personal"
    assert (staging / "pending.txt").read_text() == "also personal"
    assert m.get_state("account", "path_root_nsid") == "2"
    assert not os.path.exists(m.manager._migration_journal_path)


@pytest.mark.parametrize("download", [False, True])
def test_startup_respects_download_setting(m: Maestral, tmp_path: Path, download: bool) -> None:
    """Upload-only startup keeps failed and interrupted downloads pending."""
    mgr = m.manager
    m.sync.dropbox_path = str(tmp_path)
    m.set_conf("sync", "download", download)
    m.set_conf("sync", "upload", True)
    mgr.download_queue.put("/queued")
    mgr.running.set()
    with (
        mock.patch.object(m.client, "get_space_usage"),
        mock.patch.object(mgr, "check_and_update_path_root", return_value=False),
        mock.patch.object(
            type(m.sync), "download_errors", new_callable=mock.PropertyMock,
            return_value=[mock.Mock(dbx_path_lower="/retry")],
        ),
        mock.patch.object(m.sync, "get_remote_item") as fetch,
        mock.patch.object(m.sync, "download_sync_cycle") as pull,
        mock.patch.object(m.sync, "upload_local_changes_while_inactive") as push,
    ):
        mgr.startup_worker(mgr.running, mgr.startup_completed, mgr.autostart)
    assert mgr.startup_completed.is_set()
    assert mgr.wait_for_startup_preflight(timeout=0)
    assert fetch.call_args_list == ([mock.call("/retry"), mock.call("/queued")] if download else [])
    assert pull.call_count == int(download)
    assert mgr.download_queue.has_pending() is not download
    push.assert_called_once_with()


def test_idle_root_checks_are_spaced_but_changes_always_check(m: Maestral) -> None:
    from maestral.exceptions import PathRootError

    mgr = m.manager
    mgr.running.set()
    mgr.startup_completed.set()
    checks = []
    downloads = []
    polls = iter(
        [
            (60, False),
            (120, False),
            (150, PathRootError("root changed")),
            (180, True),
            (420, False),
            (480, False),
            (500, True),
        ]
    )

    def poll(_cursor: str) -> bool:
        now, changed = next(polls)
        clock.monotonic.return_value = now
        if isinstance(changed, PathRootError):
            raise changed
        return changed

    def check(**kwargs: int) -> bool:
        checks.append(clock.monotonic())
        # A migration on the final poll must prevent the download.
        return clock.monotonic() == 500

    with (
        mock.patch("maestral.manager.time") as clock,
        mock.patch.object(m.sync, "wait_for_remote_changes", side_effect=poll),
        mock.patch.object(mgr, "check_and_update_path_root", side_effect=check),
        mock.patch.object(m.sync, "ensure_dropbox_folder_present") as present,
        mock.patch.object(
            m.sync,
            "download_sync_cycle",
            side_effect=lambda: downloads.append(clock.monotonic()),
        ),
        mock.patch.object(m.client, "get_space_usage"),
    ):
        clock.monotonic.return_value = 0
        mgr.download_worker(mgr.running, mgr.startup_completed, mgr.autostart)

    assert checks == [60, 150, 180, 480, 500]
    assert downloads == [180]
    assert present.call_count == 5


def test_download_worker_logs_idle_after_space_usage_rate_limit(
    m: Maestral, tmp_path: Path
) -> None:
    """Rate-limit waits during post-download get_space_usage do not stick after IDLE."""
    from maestral.constants import IDLE

    mgr = m.manager
    m.sync.dropbox_path = str(tmp_path)
    mgr.running.set()
    mgr.startup_completed.set()

    def _space_usage_with_rate_limit() -> None:
        m._logger.info("Dropbox requested a 15-second wait")

    def _wait_once(_cursor: str) -> bool:
        if _wait_once.called:
            mgr.running.clear()
            return False
        _wait_once.called = True
        return True

    _wait_once.called = False  # type: ignore[attr-defined]

    with (
        mock.patch.object(m.sync, "wait_for_remote_changes", side_effect=_wait_once),
        mock.patch.object(mgr, "check_and_update_path_root", return_value=False),
        mock.patch.object(m.sync, "ensure_dropbox_folder_present"),
        mock.patch.object(m.sync, "download_sync_cycle"),
        mock.patch.object(
            m.client, "get_space_usage", side_effect=_space_usage_with_rate_limit
        ),
    ):
        mgr.download_worker(mgr.running, mgr.startup_completed, mgr.autostart)

    assert m._log_handler_info_cache.get_last_message() == IDLE


def test_inotify_error_links_to_maestral2_docs(m: Maestral, tmp_path: Path) -> None:
    import errno

    from maestral.constants import DOCS_URL
    from maestral.exceptions import InotifyError

    m.sync.dropbox_path = str(tmp_path)
    fake_observer = mock.Mock()
    fake_observer.emitters = []
    fake_observer.start.side_effect = OSError(errno.ENOSPC, "No space left on device")
    fake_observer.is_alive.return_value = False
    with (
        mock.patch("maestral.manager.Observer", return_value=fake_observer),
        pytest.raises(InotifyError) as exc_info,
    ):
        m.manager._create_observer()
    assert f"{DOCS_URL}/docs/inotify-limits/" in exc_info.value.message


def test_preflight_permission_error_recorded_as_fatal_error(
    m: Maestral, tmp_path: Path
) -> None:
    """Filesystem OSErrors during startup preflight surface in fatal_errors."""
    import errno

    from maestral.exceptions import InsufficientPermissionsError

    m.sync.dropbox_path = str(tmp_path)
    err = PermissionError(errno.EACCES, "Permission denied", str(tmp_path))

    # Case 1: Offline start() preflight hits PermissionError in _assert_no_interrupted_migration.
    with (
        mock.patch("maestral.manager.check_connection", return_value=False),
        mock.patch.object(m.sync, "ensure_dropbox_folder_present"),
        mock.patch("maestral.manager.os.scandir", side_effect=err),
    ):
        m.manager.start()

    assert not m.manager.wait_for_startup_preflight(timeout=0)
    assert any(isinstance(e, InsufficientPermissionsError) for e in m.fatal_errors)

    # Case 2: Online startup_worker() preflight hits PermissionError in check_and_update_path_root.
    m.clear_fatal_errors()
    m.manager.running.set()
    with (
        mock.patch.object(m.sync, "ensure_dropbox_folder_present"),
        mock.patch.object(m.sync, "load_mignore_file"),
        mock.patch.object(m.client, "get_space_usage"),
        mock.patch("maestral.manager.os.scandir", side_effect=err),
    ):
        m.manager.startup_worker(
            m.manager.running, m.manager.startup_completed, m.manager.autostart
        )

    assert not m.manager.wait_for_startup_preflight(timeout=0)
    assert any(isinstance(e, InsufficientPermissionsError) for e in m.fatal_errors)


def test_ensure_dropbox_folder_present_wraps_oserror_on_case_insensitive_fs(
    m: Maestral, tmp_path: Path
) -> None:
    import errno

    from maestral.exceptions import InsufficientPermissionsError

    m.sync.dropbox_path = str(tmp_path)
    err = PermissionError(errno.EACCES, "Permission denied", str(tmp_path))
    with (
        mock.patch.object(
            type(m.sync),
            "is_fs_case_sensitive",
            new_callable=mock.PropertyMock,
            return_value=False,
        ),
        mock.patch("maestral.sync.to_existing_unnormalized_path", side_effect=err),
        pytest.raises(InsufficientPermissionsError),
    ):
        m.sync.ensure_dropbox_folder_present()


@pytest.mark.parametrize("outcome", ["recovered", "paused", "api_down", "root_changed"])
def test_notify_disconnect_keeps_watcher_until_api_failure(
    m: Maestral, outcome: str
) -> None:
    from maestral.exceptions import DropboxConnectionError

    mgr = m.manager
    mgr.running.set()
    mgr.startup_completed.set()
    m.sync.remote_cursor = "saved"
    cancel = mgr._cancel_event
    events = []

    def poll(cursor: str) -> bool:
        assert cursor == "saved"
        events.append("poll")
        if events.count("poll") > 1:
            mgr.running.clear()
            return False
        raise DropboxConnectionError("notification socket lost")

    def check(**kwargs: int) -> bool:
        events.append("root")
        return outcome == "root_changed"

    def download() -> None:
        events.append("download")
        if outcome == "api_down":
            raise DropboxConnectionError("API offline")

    def stop(**kwargs: bool) -> None:
        events.append("stop")
        mgr.running.clear()

    with (
        mock.patch.object(m.sync, "wait_for_remote_changes", side_effect=poll),
        mock.patch.object(cancel, "wait", return_value=outcome == "paused") as wait,
        mock.patch.object(mgr, "check_and_update_path_root", side_effect=check),
        mock.patch.object(m.sync, "ensure_dropbox_folder_present"),
        mock.patch.object(m.sync, "download_sync_cycle", side_effect=download),
        mock.patch.object(mgr, "_refresh_space_usage"),
        mock.patch.object(mgr, "_stop_internal", side_effect=stop),
    ):
        mgr.download_worker(mgr.running, mgr.startup_completed, mgr.autostart)

    wait.assert_called_once_with(mgr.connection_check_interval)
    assert events == {
        "paused": ["poll"],
        "root_changed": ["poll", "root"],
        "api_down": ["poll", "root", "download", "stop"],
        "recovered": ["poll", "root", "download", "poll"],
    }[outcome]


def test_notify_disconnect_backoff_resets_after_success(m: Maestral) -> None:
    from maestral.exceptions import DropboxConnectionError

    mgr = m.manager
    mgr.running.set()
    mgr.startup_completed.set()
    offline = DropboxConnectionError("notification socket lost")
    with (
        mock.patch.object(
            m.sync, "wait_for_remote_changes", side_effect=[offline] * 5 + [False, offline]
        ),
        mock.patch.object(
            mgr._cancel_event, "wait", side_effect=[False] * 5 + [True]
        ) as wait,
        mock.patch.object(mgr, "check_and_update_path_root", return_value=False),
        mock.patch.object(m.sync, "ensure_dropbox_folder_present"),
        mock.patch.object(m.sync, "download_sync_cycle") as download,
        mock.patch.object(mgr, "_refresh_space_usage"),
    ):
        mgr.download_worker(mgr.running, mgr.startup_completed, mgr.autostart)

    assert [c.args[0] for c in wait.call_args_list] == [10, 20, 40, 60, 60, 10]
    assert download.call_count == 5
