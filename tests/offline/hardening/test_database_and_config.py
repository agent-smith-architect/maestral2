"""Hardening tests for SQLite database/ORM, config persistence, backups, and credentials."""

from __future__ import annotations

import errno
import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest
from keyrings.alt.file import PlaintextKeyring
from watchdog.events import (
    FileModifiedEvent,
)

from maestral.client import DropboxClient
from maestral.config import (
    MaestralConfig,
    MaestralState,
    remove_configuration,
    validate_config_name,
)
from maestral.core import FileMetadata
from maestral.database.core import Database
from maestral.database.orm import Manager
from maestral.database.query import PathTreeQuery
from maestral.exceptions import (
    DatabaseError,
    DropboxAuthError,
    KeyringAccessError,
)
from maestral.keyring import CredentialStorage
from maestral.models import (
    ChangeType,
    IndexEntry,
    ItemType,
    SyncDirection,
    SyncEvent,
    SyncStatus,
)
from maestral.sync import SyncEngine
from maestral.utils.appdirs import get_conf_path, get_data_path
from maestral.utils.hashing import DropboxContentHasher

from ._helpers import (
    _make_index_entry,
    _r10_hash_bytes,
)


def test_sqlite_transient_lock_does_not_delete_database(client: DropboxClient) -> None:
    engine = SyncEngine(client)
    db_path = Path(engine.database_path)
    with engine._database_access():
        engine._index_table.update(_make_index_entry("/keep.txt", rev="r1"))
    engine.remote_cursor = "cursor-keep"
    engine.close()
    assert db_path.exists()

    with (
        patch.object(
            SyncEngine,
            "_create_or_load_db",
            side_effect=DatabaseError(
                "Database transaction error",
                "locked",
                sqlite_errorcode=sqlite3.SQLITE_BUSY,
            ),
        ),
        pytest.raises(DatabaseError),
    ):
        SyncEngine(client)

    reopened = SyncEngine(client)
    try:
        assert reopened.remote_cursor == "cursor-keep"
        assert reopened.get_index_entry("/keep.txt") is not None
    finally:
        reopened.close()


def test_sqlite_malformed_json_error_not_treated_as_db_corruption() -> None:
    from maestral.sync import _is_corrupt_db_error

    conn = sqlite3.connect(":memory:")
    try:
        with pytest.raises(sqlite3.OperationalError) as exc_info:
            conn.execute("SELECT json('not valid json')")
        assert "malformed" in str(exc_info.value).lower()
        assert _is_corrupt_db_error(exc_info.value) is False
    finally:
        conn.close()


def test_corrupt_db_quarantine_failure_preserves_db_and_cursors(
    client: DropboxClient,
) -> None:
    engine = SyncEngine(client)
    db_path = Path(engine.database_path)
    engine.remote_cursor = "cursor-before-corrupt"
    engine.local_cursor = 12345.0
    engine.close()

    corrupt_bytes = b"not a sqlite database at all"
    db_path.write_bytes(corrupt_bytes)

    with (
        patch("maestral.sync.os.replace", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(DatabaseError, match="quarantine"),
    ):
        SyncEngine(client)

    # Original file and saved cursors must remain untouched when quarantine fails.
    assert db_path.read_bytes() == corrupt_bytes
    assert client._state.get("sync", "cursor") == "cursor-before-corrupt"
    assert client._state.get("sync", "lastsync") == 12345.0


def test_relink_rejects_different_account_id_without_mutating_state() -> None:
    from dropbox import (
        common as dbx_common,
    )
    from dropbox import (
        users as dbx_users,
    )
    from dropbox import (
        users_common as dbx_users_common,
    )

    acc_a = "dbid:" + "A" * 35
    acc_b = "dbid:" + "B" * 35

    cred_storage = CredentialStorage("test-config")
    cred_storage.save_creds(acc_a, "old-refresh")
    c = DropboxClient("test-config", cred_storage)
    try:
        c._state.set("account", "email", "orig@example.com")
        c._state.set("account", "display_name", "Orig User")
        c._namespace_id = "ns_orig"
        prev_dbx = Mock()
        c._dbx = prev_dbx
        c._dbx_base = prev_dbx

        wrong_raw = dbx_users.FullAccount(
            account_id=acc_b,
            name=dbx_users.Name(
                given_name="Other",
                surname="User",
                familiar_name="Other",
                display_name="Other User",
                abbreviated_name="OU",
            ),
            email="other@example.com",
            email_verified=True,
            disabled=False,
            locale="en",
            referral_link="https://db.tt/x",
            is_paired=False,
            account_type=dbx_users_common.AccountType.basic,
            root_info=dbx_common.UserRootInfo(
                root_namespace_id="ns_other", home_namespace_id="ns_other"
            ),
        )
        cand_sdk = Mock()
        cand_sdk.users_get_current_account.return_value = wrong_raw

        with (
            patch.object(c, "_build_sdk", return_value=(cand_sdk, cand_sdk)),
            pytest.raises(DropboxAuthError, match="different Dropbox account"),
        ):
            c.link(refresh_token="new-refresh")

        assert cred_storage.account_id == acc_a
        assert c._state.get("account", "email") == "orig@example.com"
        assert c._state.get("account", "display_name") == "Orig User"
        assert c._namespace_id == "ns_orig"
        assert c._dbx is prev_dbx
        assert cand_sdk.close.call_count >= 1

        # Also verify credential save failure leaves live SDK/state untouched.
        same_raw = dbx_users.FullAccount(
            account_id=acc_a,
            name=wrong_raw.name,
            email="new@example.com",
            email_verified=True,
            disabled=False,
            locale="en",
            referral_link="https://db.tt/x",
            is_paired=False,
            account_type=dbx_users_common.AccountType.basic,
            root_info=dbx_common.UserRootInfo(
                root_namespace_id="ns_new", home_namespace_id="ns_new"
            ),
        )
        cand_sdk2 = Mock()
        cand_sdk2.users_get_current_account.return_value = same_raw
        cand_sdk2.with_path_root.return_value = cand_sdk2
        with (
            patch.object(c, "_build_sdk", return_value=(cand_sdk2, cand_sdk2)),
            patch.object(
                cred_storage, "save_creds", side_effect=KeyringAccessError("locked", "err")
            ),
            pytest.raises(KeyringAccessError),
        ):
            c.link(refresh_token="new-refresh")

        assert c._state.get("account", "email") == "orig@example.com"
        assert c._namespace_id == "ns_orig"
        assert c._dbx is prev_dbx
        assert cand_sdk2.close.call_count >= 1
    finally:
        c.close()
        cred_storage.delete_creds()
        remove_configuration("test-config")


def test_unlink_leaves_client_unlinked() -> None:
    cred_storage = CredentialStorage("test-config")
    cred_storage.save_creds("dbid:A", "tok")
    c = DropboxClient("test-config", cred_storage)
    try:
        fake_dbx = Mock()
        c._dbx = fake_dbx
        c._dbx_base = fake_dbx
        c.unlink()
        assert not c.linked
        assert c._dbx is None
        assert c._dbx_base is None
    finally:
        remove_configuration("test-config")


def test_remove_configuration_does_not_delete_prefix_sibling() -> None:
    MaestralConfig("work").save()
    MaestralState("work").save()
    MaestralConfig("work2").save()
    MaestralState("work2").save()

    data_dir = Path(get_data_path("maestral"))
    conf_backups = Path(get_conf_path("maestral")) / "backups"
    conf_backups.mkdir(exist_ok=True)

    (data_dir / "work.db").write_bytes(b"1")
    (data_dir / "work.migration.json").write_text("{}", encoding="utf-8")
    (data_dir / "work2.db").write_bytes(b"2")
    (data_dir / "work2.db-wal").write_bytes(b"2")
    (data_dir / "work2.migration.json").write_text("{}", encoding="utf-8")
    (conf_backups / "work2..ini.bak").write_text("keep", encoding="utf-8")

    try:
        remove_configuration("work")

        assert not (data_dir / "work.db").exists()
        assert (data_dir / "work.migration.json").exists()
        assert (data_dir / "work2.db").exists()
        assert (data_dir / "work2.db-wal").exists()
        assert (data_dir / "work2.migration.json").exists()
        assert (conf_backups / "work2..ini.bak").exists()
    finally:
        remove_configuration("work", remove_migration_journal=True)
        remove_configuration("work2", remove_migration_journal=True)


@pytest.mark.parametrize("bad_name", ["", " ", "a b", ".", "..", "a/b", "a\\b", "a\x00b"])
def test_validate_config_name_rejects_invalid(bad_name: str) -> None:
    with pytest.raises(ValueError):
        validate_config_name(bad_name)


def test_database_transaction_rollback_and_orm_cache_refresh() -> None:
    conn = sqlite3.connect(":memory:")
    db = Database(conn)
    mgr = Manager(db, IndexEntry)
    entry1 = _make_index_entry("/a.txt", rev="1")
    mgr.save(entry1)
    assert mgr.get("/a.txt") is entry1

    # P2.3: updating with a fresh instance refreshes weakref cache.
    entry2 = _make_index_entry("/a.txt", rev="2")
    mgr.update(entry2)
    fetched = mgr.get("/a.txt")
    assert fetched is not None
    assert fetched.rev == "2"

    # P2.2: transaction rollback undoes earlier statements atomically.
    with pytest.raises(RuntimeError):
        with db.transaction():
            mgr.save(_make_index_entry("/b.txt", rev="1"))
            raise RuntimeError("boom")
    mgr.clear_cache()
    assert mgr.get("/b.txt") is None
    db.close()


def test_path_tree_query_uses_index_and_respects_boundaries() -> None:
    conn = sqlite3.connect(":memory:")
    db = Database(conn)
    mgr = Manager(db, IndexEntry)
    for p in ("/foo", "/foo/a.txt", "/foo/caf\u00e9.txt", "/foo-bar", "/foo.txt", "/foo0", "/foobar"):
        mgr.save(_make_index_entry(p))

    q = PathTreeQuery(IndexEntry.dbx_path_lower, "/foo")
    clause, args = q.clause()
    plan = " ".join(
        row[3]
        for row in conn.execute(
            f"EXPLAIN QUERY PLAN SELECT * FROM 'index' WHERE {clause}", args
        ).fetchall()
    )
    assert "SEARCH" in plan
    assert "SCAN" not in plan

    matched = {e.dbx_path_lower for e in mgr.select(q)}
    assert matched == {"/foo", "/foo/a.txt", "/foo/caf\u00e9.txt"}
    db.close()


def test_dropbox_content_hasher_copy_is_independent() -> None:
    h = DropboxContentHasher()
    h.update(b"hello ")
    h_copy = h.copy()
    h.update(b"world")
    h_copy.update(b"maestral2")

    assert h.hexdigest() != h_copy.hexdigest()
    assert h_copy.digest_size == h.digest_size


def test_iter_index_paginates_across_batches(sync: SyncEngine) -> None:
    expected = [f"/item_{i:02d}.txt" for i in range(7)]
    with sync._database_access():
        for path in expected:
            sync._index_table.update(_make_index_entry(path))

    seen = [entry.dbx_path_lower for entry in sync.iter_index(batch_size=2)]
    assert seen == expected


def test_transaction_rollback_clears_manager_cache(sync: SyncEngine) -> None:
    original = _make_index_entry("/rollback.txt", rev="rev1")
    with sync._database_access():
        sync._index_table.update(original)

    updated = _make_index_entry("/rollback.txt", rev="rev2")
    with pytest.raises(RuntimeError, match="boom"):
        with sync._database_access():
            with sync._db.transaction():
                sync._index_table.update(updated)
                raise RuntimeError("boom")

    entry = sync.get_index_entry("/rollback.txt")
    assert entry is not None
    assert entry.rev == "rev1"


def test_user_config_cleanup_preserves_hyphenated_sibling_backups(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_path = tmp_path / "work.ini"
    conf = UserConfig(
        str(cfg_path),
        defaults={"s": {"k": "v"}},
        version=Version("1.0.0"),
        backup=True,
    )
    backups = tmp_path / "backups"
    backups.mkdir(exist_ok=True)
    own_ver = backups / "work-1.0.0.ini.bak"
    own_exact = backups / "work.ini.bak"
    sibling = backups / "work-2.ini.bak"
    sibling_ver = backups / "work-2-1.0.0.ini.bak"
    for f in (own_ver, own_exact, sibling, sibling_ver):
        f.write_text("bak", encoding="utf-8")

    conf.cleanup()

    assert not own_ver.exists()
    assert not own_exact.exists()
    assert sibling.exists()
    assert sibling_ver.exists()


def test_user_config_set_many_rolls_back_on_validation_or_save_error(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig

    conf = UserConfig(
        str(tmp_path / "atomic.ini"),
        defaults={"s": {"a": "orig_a", "b": 10}},
        version=Version("1.0.0"),
        backup=False,
    )
    with pytest.raises(ValueError):
        conf.set_many([("s", "a", "new_a"), ("s", "b", "wrong_type")])
    assert conf.get("s", "a") == "orig_a"
    assert conf.get("s", "b") == 10

    with (
        patch.object(conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        conf.set_many([("s", "a", "new_a"), ("s", "b", 20)])
    assert conf.get("s", "a") == "orig_a"
    assert conf.get("s", "b") == 10


def test_remove_configuration_preserves_dotted_sibling_logs_and_sibling_version_backups(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig
    from maestral.utils.appdirs import get_log_path

    log_dir = Path(get_log_path("maestral"))
    (log_dir / "work.log").write_text("main", encoding="utf-8")
    (log_dir / "work.log.1").write_text("rot1", encoding="utf-8")
    sibling_log = log_dir / "work.log.dev.log"
    sibling_log.write_text("sibling", encoding="utf-8")

    remove_configuration("work")
    assert not (log_dir / "work.log").exists()
    assert not (log_dir / "work.log.1").exists()
    assert sibling_log.exists()

    # Sibling profile named `work-2.0` must not lose its backup when `work` cleans up.
    cfg_dir = tmp_path / "cfg_sib"
    cfg_dir.mkdir()
    conf_work = UserConfig(
        str(cfg_dir / "work.ini"),
        defaults={"s": {"k": "v"}},
        version=Version("20.0"),
        backup=True,
    )
    (cfg_dir / "work-2.0.ini").write_text("[s]\nk = v\n", encoding="utf-8")
    backups = cfg_dir / "backups"
    backups.mkdir(exist_ok=True)
    sib_bak = backups / "work-2.0..ini.bak"
    sib_bak.write_text("sibling backup", encoding="utf-8")
    own_bak = backups / "work-20.0..ini.bak"
    own_bak.write_text("own backup", encoding="utf-8")

    conf_work.cleanup()
    assert not own_bak.exists()
    assert sib_bak.exists()


def test_path_tree_query_trailing_slash_canonicalization(sync: SyncEngine) -> None:
    with sync._database_access():
        sync._index_table.update(_make_index_entry("/foo", item_type=ItemType.Folder))
        sync._index_table.update(_make_index_entry("/foo/a.txt", rev="r1"))
        sync._index_table.update(_make_index_entry("/foobar/b.txt", rev="r2"))

        rows = sync._index_table.select(PathTreeQuery(IndexEntry.dbx_path_lower, "/foo/"))
        assert {r.dbx_path_lower for r in rows} == {"/foo", "/foo/a.txt"}

        root_rows = sync._index_table.select(PathTreeQuery(IndexEntry.dbx_path_lower, "/"))
        assert {r.dbx_path_lower for r in root_rows} == {
            "/foo",
            "/foo/a.txt",
            "/foobar/b.txt",
        }


def test_relink_same_account_preserves_old_path_root_and_compensates_creds() -> None:
    from dropbox import (
        common as dbx_common,
    )
    from dropbox import (
        users as dbx_users,
    )
    from dropbox import (
        users_common as dbx_users_common,
    )

    acc_a = "dbid:" + "A" * 35
    cred_storage = CredentialStorage("test-config")
    cred_storage.save_creds(acc_a, "old-refresh")
    c = DropboxClient("test-config", cred_storage)
    try:
        c._namespace_id = "ns_old"
        c._state.set("account", "path_root_nsid", "ns_old")
        c._state.set("account", "path_root_type", "user")

        team_raw = dbx_users.FullAccount(
            account_id=acc_a,
            name=dbx_users.Name(
                given_name="A",
                surname="B",
                familiar_name="A",
                display_name="A B",
                abbreviated_name="AB",
            ),
            email="a@example.com",
            email_verified=True,
            disabled=False,
            locale="en",
            referral_link="https://db.tt/x",
            is_paired=False,
            account_type=dbx_users_common.AccountType.business,
            root_info=dbx_common.TeamRootInfo(
                root_namespace_id="ns_team",
                home_namespace_id="ns_old",
                home_path="/A",
            ),
        )
        cand_sdk = Mock()
        cand_sdk.users_get_current_account.return_value = team_raw
        cand_sdk.with_path_root.return_value = cand_sdk

        with patch.object(c, "_build_sdk", return_value=(cand_sdk, cand_sdk)):
            res = c.link(refresh_token="new-refresh")

        assert res == 0
        # Old path_root_nsid must remain persisted so SyncManager runs folder migration!
        assert c.namespace_id == "ns_old"
        assert c._state.get("account", "path_root_nsid") == "ns_old"

        # Initial link: if state save fails after save_creds, credentials are rolled back.
        cred_storage.delete_creds()
        c2 = DropboxClient("test-config-fresh", CredentialStorage("test-config-fresh"))
        try:
            cand_sdk2 = Mock()
            cand_sdk2.users_get_current_account.return_value = team_raw
            cand_sdk2.with_path_root.return_value = cand_sdk2
            with (
                patch.object(c2, "_build_sdk", return_value=(cand_sdk2, cand_sdk2)),
                patch.object(
                    c2._state, "set_many", side_effect=OSError(errno.ENOSPC, "disk full")
                ),
                pytest.raises(OSError),
            ):
                c2.link(refresh_token="fresh-refresh")
            assert not c2.linked
        finally:
            c2.close()
            remove_configuration("test-config-fresh")
    finally:
        c.close()
        cred_storage.delete_creds()
        remove_configuration("test-config")


def test_user_config_cleanup_bidirectional_backup_protection(tmp_path: Path) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_dir = tmp_path / "cfg_bidir"
    cfg_dir.mkdir()
    (cfg_dir / "work.ini").write_text("[s]\nk = v\n", encoding="utf-8")
    conf_ver_profile = UserConfig(
        str(cfg_dir / "work-2.0.ini"),
        defaults={"s": {"k": "v"}},
        version=Version("20.0"),
        backup=False,
    )
    backups = cfg_dir / "backups"
    backups.mkdir(exist_ok=True)
    ambiguous = backups / "work-2.0..ini.bak"
    ambiguous.write_text("belongs to work v2.0", encoding="utf-8")

    conf_ver_profile.cleanup()
    assert ambiguous.exists()


def test_save_creds_compensates_keyring_write_on_config_save_failure() -> None:
    cred = CredentialStorage("test-comp")
    try:
        with (
            patch.object(
                cred._conf, "set_many", side_effect=OSError(errno.ENOSPC, "disk full")
            ),
            pytest.raises(OSError),
        ):
            cred.save_creds("dbid:COMP_ACCOUNT", "secret-token")

        assert cred.account_id is None
        assert cred.token is None
        assert (
            PlaintextKeyring().get_password(
                "Maestral", cred._get_accessor("dbid:COMP_ACCOUNT")
            )
            is None
        )

        # Also verify overwriting an existing credential restores the previous token.
        cred.save_creds("dbid:COMP_ACCOUNT", "old-token")
        with (
            patch.object(
                cred._conf, "set_many", side_effect=OSError(errno.ENOSPC, "disk full")
            ),
            pytest.raises(OSError),
        ):
            cred.save_creds("dbid:COMP_ACCOUNT", "new-token")

        assert cred.account_id == "dbid:COMP_ACCOUNT"
        assert cred.token == "old-token"
        assert (
            PlaintextKeyring().get_password(
                "Maestral", cred._get_accessor("dbid:COMP_ACCOUNT")
            )
            == "old-token"
        )
    finally:
        remove_configuration("test-comp")


def test_user_config_backup_creation_does_not_overwrite_sibling_version_backup(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_dir = tmp_path / "backups_disambig"
    cfg_dir.mkdir()
    conf_work = UserConfig(
        str(cfg_dir / "work.ini"),
        defaults={"s": {"k": "v_work"}},
        version=Version("2.0"),
        backup=True,
    )
    conf_work._make_backup(Version("2.0"))
    work_v2_bak = Path(conf_work.backup_path_for_version(Version("2.0")))
    assert work_v2_bak.exists()
    original_content = work_v2_bak.read_text(encoding="utf-8")

    conf_sib = UserConfig(
        str(cfg_dir / "work-2.0.ini"),
        defaults={"s": {"k": "v_sibling"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_sib.save()
    conf_sib._make_backup()

    assert work_v2_bak.read_text(encoding="utf-8") == original_content


def test_persistent_mutable_set_discard_absent_does_not_write_state(
    tmp_path: Path,
) -> None:
    from packaging.version import Version

    from maestral.config.user import PersistentMutableSet, UserConfig

    conf = UserConfig(
        str(tmp_path / "pms.ini"),
        defaults={"sync": {"pending_uploads": []}},
        version=Version("1.0.0"),
        backup=False,
    )
    pms: PersistentMutableSet[str] = PersistentMutableSet(conf, "sync", "pending_uploads")
    with patch.object(conf, "save", wraps=conf.save) as save_spy:
        for i in range(10):
            pms.discard(f"/missing_{i}.txt")
        assert save_spy.call_count == 0


def test_database_transaction_failed_commit_rolls_back_and_invalidates_cache() -> None:
    """Failed COMMIT rolls back open transaction and invalidates ORM caches."""
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("CREATE TABLE parents (id INTEGER PRIMARY KEY)")
        conn.execute(
            "CREATE TABLE children ("
            "id INTEGER PRIMARY KEY, "
            "parent_id INTEGER REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED)"
        )
        db = Database(conn)
        mgr = Manager(db, IndexEntry)
        cached_entry = IndexEntry(
            dbx_id="id:a",
            dbx_path_cased="/a.txt",
            dbx_path_lower="/a.txt",
            item_type=ItemType.File,
            last_sync=10.0,
            rev="r1",
            content_hash="h1",
            symlink_target=None,
        )
        mgr.save(cached_entry)

        # Inject a deferred foreign-key violation so INSERT succeeds and COMMIT fails.
        with pytest.raises(sqlite3.IntegrityError):
            with db.transaction():
                mgr.update(
                    IndexEntry(
                        dbx_id="id:a",
                        dbx_path_cased="/a.txt",
                        dbx_path_lower="/a.txt",
                        item_type=ItemType.File,
                        last_sync=99.0,
                        rev="r2",
                        content_hash="h2",
                        symlink_target=None,
                    )
                )
                db.execute("INSERT INTO children (id, parent_id) VALUES (1, 999)")

        assert not conn.in_transaction
        assert db.execute("SELECT COUNT(*) FROM children").fetchone()[0] == 0
        reloaded = mgr.get("/a.txt")
        assert reloaded is not None
        assert reloaded.rev == "r1"

        # Manual rollback inside a transaction must also invalidate ORM caches.
        with db.transaction():
            mgr.update(
                IndexEntry(
                    dbx_id="id:a",
                    dbx_path_cased="/a.txt",
                    dbx_path_lower="/a.txt",
                    item_type=ItemType.File,
                    last_sync=123.0,
                    rev="r3",
                    content_hash="h3",
                    symlink_target=None,
                )
            )
            db.execute("ROLLBACK")
        reloaded2 = mgr.get("/a.txt")
        assert reloaded2 is not None
        assert reloaded2.rev == "r1"
    finally:
        conn.close()


def test_save_creds_aborts_when_existing_credential_unreadable() -> None:
    """Unreadable keyring snapshot aborts save_creds instead of treating credential as absent."""
    from keyring.backend import KeyringBackend

    from maestral.exceptions import KeyringAccessError

    class _UnreadableBackend(KeyringBackend):
        priority = 10

        def __init__(self) -> None:
            self.set_called = False
            self.delete_called = False

        def get_password(self, service: str, username: str) -> str | None:
            raise RuntimeError("backend transiently unreadable")

        def set_password(self, service: str, username: str, password: str) -> None:
            self.set_called = True

        def delete_password(self, service: str, username: str) -> None:
            self.delete_called = True

    cred = CredentialStorage("test-unreadable")
    backend = _UnreadableBackend()
    cred.set_keyring_backend(backend)
    try:
        with pytest.raises(KeyringAccessError):
            cred.save_creds("dbid:UNREAD", "new-token")
        assert not backend.set_called
        assert not backend.delete_called
    finally:
        remove_configuration("test-unreadable")


def test_user_config_cleanup_preserves_trailing_dot_sibling_backup(
    tmp_path: Path,
) -> None:
    """Cleaning up profile 'work' never deletes backup of sibling profile 'work.'."""
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_dir = tmp_path / "backups_trailing_dot"
    cfg_dir.mkdir()
    conf_work = UserConfig(
        str(cfg_dir / "work.ini"),
        defaults={"s": {"k": "v1"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_dot = UserConfig(
        str(cfg_dir / "work..ini"),
        defaults={"s": {"k": "v2"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_dot._make_backup()
    dot_backup = Path(conf_dot.backup_path_for_version(None))
    assert dot_backup.name == "work..ini.backup.bak"
    assert dot_backup.exists()

    # Also test reverse direction: legacy work..ini.bak owned by 'work' must not be
    # overwritten when opening 'work.' with backup=True nor deleted by conf_dot.cleanup().
    legacy_work_bak = Path(conf_work._dirname) / conf_work._backup_folder / "work..ini.bak"
    legacy_work_bak.write_text("legacy-work-content", encoding="utf-8")

    conf_dot_reopen = UserConfig(
        str(cfg_dir / "work..ini"),
        defaults={"s": {"k": "v2_new"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_dot_reopen._make_backup()
    assert legacy_work_bak.read_text(encoding="utf-8") == "legacy-work-content"

    conf_work.cleanup()
    assert dot_backup.exists()

    # Re-create work.ini so conf_dot.cleanup() sees sibling 'work' owns legacy backup.
    Path(cfg_dir / "work.ini").write_text("[s]\nk = v1\n", encoding="utf-8")
    conf_dot.cleanup()
    assert not dot_backup.exists()
    assert legacy_work_bak.exists()
    assert legacy_work_bak.read_text(encoding="utf-8") == "legacy-work-content"


def test_move_over_indexed_dest_journals_retry_before_remote_move_and_on_sqlite_failure(
    sync: SyncEngine,
) -> None:
    """Moving an error-only or pending source onto an indexed dest preserves restart upload retry."""
    from maestral.core import FileMetadata
    from maestral.exceptions import DataChangedError

    old_ts = time.time() - 3600
    new_file = Path(sync.dropbox_path) / "new.txt"
    new_file.write_bytes(b"unsynced content from old")
    os.utime(new_file, (old_ts, old_ts))

    sync.local_cursor = time.time() - 10
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:old",
            dbx_path_cased="/old.txt",
            dbx_path_lower="/old.txt",
            item_type=ItemType.File,
            last_sync=sync.local_cursor,
            rev="rev-old",
            content_hash="h-old",
            symlink_target=None,
        )
    )
    sync._index_table.save(
        IndexEntry(
            dbx_id="id:new",
            dbx_path_cased="/new.txt",
            dbx_path_lower="/new.txt",
            item_type=ItemType.File,
            last_sync=sync.local_cursor,
            rev="rev-new",
            content_hash="h-new",
            symlink_target=None,
        )
    )

    # Error-only source (not initially in _pending_uploads).
    sync._handle_sync_error(
        DataChangedError("Changed", "Changed", dbx_path="/old.txt"),
        direction=SyncDirection.Up,
    )
    assert "/old.txt" not in sync._pending_uploads

    md_new = FileMetadata(
        name="new.txt",
        path_lower="/new.txt",
        path_display="/new.txt",
        id="id:old",
        client_modified=datetime.now(timezone.utc),
        server_modified=datetime.now(timezone.utc),
        rev="rev-old",
        size=25,
        symlink_target=None,
        shared=False,
        modified_by=None,
        is_downloadable=True,
        content_hash="h-old",
    )
    sync.client.remove = Mock()  # type: ignore[method-assign]
    sync.client.move = Mock(return_value=md_new)  # type: ignore[method-assign]

    ev = SyncEvent(
        direction=SyncDirection.Up,
        item_type=ItemType.File,
        change_type=ChangeType.Moved,
        status=SyncStatus.Queued,
        sync_time=time.time(),
        dbx_path="/new.txt",
        dbx_path_lower="/new.txt",
        dbx_path_from="/old.txt",
        dbx_path_from_lower="/old.txt",
        local_path=str(new_file),
        local_path_from=str(Path(sync.dropbox_path) / "old.txt"),
        size=25,
        completed=0,
    )

    # Inject SQLite failure after remote move succeeded.
    with (
        patch.object(
            sync._index_table,
            "update",
            side_effect=sqlite3.OperationalError("database is locked"),
        ),
        pytest.raises(DatabaseError),
    ):
        sync._on_local_moved(ev)

    # Destination retry was journaled BEFORE remote move, so restart STILL schedules upload!
    assert "/new.txt" in sync._pending_uploads
    events, _ = sync._get_local_changes_while_inactive(
        retry_paths_lower=set(sync._pending_uploads)
    )
    assert any(
        isinstance(e, FileModifiedEvent) and e.src_path == str(new_file)
        for e in events
    )


def test_persistent_mutable_set_replace_rolls_back_on_save_failure(
    tmp_path: Path,
) -> None:
    """Failed PersistentMutableSet.replace() leaves in-memory state unchanged for retries."""
    from packaging.version import Version

    from maestral.config.user import PersistentMutableSet, UserConfig

    conf = UserConfig(
        str(tmp_path / "pms_rb.ini"),
        defaults={"sync": {"pending_uploads": ["/a"]}},
        version=Version("1.0"),
    )
    pms: PersistentMutableSet[str] = PersistentMutableSet(
        conf, "sync", "pending_uploads"
    )
    with (
        patch.object(conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        pms.replace(["/a"], ["/b"])

    assert list(pms) == ["/a"]

    # Retry succeeds and persists /b.
    pms.replace(["/a"], ["/b"])
    assert list(pms) == ["/b"]
    reloaded = UserConfig(
        str(tmp_path / "pms_rb.ini"),
        defaults={"sync": {"pending_uploads": []}},
        version=Version("1.0"),
    )
    assert reloaded.get("sync", "pending_uploads") == ["/b"]


def test_client_link_aborts_when_existing_credential_read_fails_transiently() -> None:
    """DropboxClient.link() aborts relink on unreadable initial snapshot without deleting creds."""
    from maestral.exceptions import KeyringAccessError

    cred = CredentialStorage("test-link-b6")
    cred.save_creds("dbid:ORIG", "orig-token")
    client = DropboxClient("test-link-b6", cred)
    try:
        # Force a fresh read and fail the very first backend read transiently.
        cred._loaded = False
        cred._token = None
        read_calls = {"n": 0}
        orig_get = cred.keyring.get_password  # type: ignore[union-attr]

        def _flaky_get(service: str, username: str) -> str | None:
            read_calls["n"] += 1
            if read_calls["n"] == 1:
                raise RuntimeError("transient read error")
            return orig_get(service, username)

        delete_spy = Mock(wraps=cred.delete_creds)
        save_spy = Mock(wraps=cred.save_creds)
        with (
            patch.object(cred.keyring, "get_password", side_effect=_flaky_get),
            patch.object(cred, "delete_creds", delete_spy),
            patch.object(cred, "save_creds", save_spy),
            pytest.raises(KeyringAccessError),
        ):
            client.link(refresh_token="new-token")

        save_spy.assert_not_called()
        delete_spy.assert_not_called()
        assert PlaintextKeyring().get_password("Maestral", cred._get_accessor("dbid:ORIG")) == "orig-token"
    finally:
        client.close()
        remove_configuration("test-link-b6")


def test_database_native_rollback_followed_by_insert_invalidates_stale_orm_cache() -> None:
    """Direct conn.rollback() followed by another insert in same tx clears stale cached row."""
    conn = sqlite3.connect(":memory:")
    try:
        db = Database(conn)
        mgr = Manager(db, IndexEntry)
        e1 = IndexEntry(
            dbx_id="id:e1",
            dbx_path_cased="/e1.txt",
            dbx_path_lower="/e1.txt",
            item_type=ItemType.File,
            last_sync=1.0,
            rev="r1",
            content_hash="h1",
            symlink_target=None,
        )
        e2 = IndexEntry(
            dbx_id="id:e2",
            dbx_path_cased="/e2.txt",
            dbx_path_lower="/e2.txt",
            item_type=ItemType.File,
            last_sync=2.0,
            rev="r2",
            content_hash="h2",
            symlink_target=None,
        )
        with db.transaction():
            mgr.save(e1)
            conn.rollback()
            mgr.save(e2)

        assert mgr.get("/e1.txt") is None
        loaded_e2 = mgr.get("/e2.txt")
        assert loaded_e2 is not None
        assert loaded_e2.rev == "r2"
    finally:
        conn.close()


def test_database_external_rollback_before_conn_execute_and_ddl() -> None:
    """External conn.rollback() invalidates ORM cache even before direct conn.execute and re-arms tx for DDL."""
    conn = sqlite3.connect(":memory:")
    try:
        db = Database(conn)
        mgr = Manager(db, IndexEntry)
        e1 = IndexEntry(
            dbx_id="id:e1",
            dbx_path_cased="/e1.txt",
            dbx_path_lower="/e1.txt",
            item_type=ItemType.File,
            last_sync=1.0,
            rev="r1",
            content_hash="h1",
            symlink_target=None,
        )

        # Case A: conn.rollback() followed directly by conn.execute(INSERT...) before mgr.get().
        with db.transaction():
            mgr.save(e1)
            conn.rollback()
            conn.execute(
                "INSERT INTO 'index' "
                "(dbx_id, dbx_path_cased, dbx_path_lower, item_type, last_sync, "
                "rev, content_hash, symlink_target) "
                "VALUES ('id:e2', ?, ?, 'File', 2.0, 'r2', 'h2', NULL)",
                (b"/e2.txt", b"/e2.txt"),
            )
            assert mgr.get("/e1.txt") is None
            assert mgr.get("/e2.txt") is not None

        assert mgr.get("/e1.txt") is None
        assert mgr.get("/e2.txt") is not None

        # Case B: conn.rollback() followed by db.execute(CREATE TABLE...) and exception must roll back DDL.
        with pytest.raises(RuntimeError):
            with db.transaction():
                conn.rollback()
                db.execute("CREATE TABLE leak_check (id INTEGER PRIMARY KEY)")
                raise RuntimeError("abort after DDL")

        tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert "leak_check" not in tables
    finally:
        conn.close()


def test_user_config_cleanup_preserves_versioned_trailing_dot_parent_backup(
    tmp_path: Path,
) -> None:
    """Cleaning profile 'work-2.0.' preserves legacy versioned backup 'work-2.0..ini.bak' of 'work.ini'."""
    from packaging.version import Version

    from maestral.config.user import UserConfig

    cfg_dir = tmp_path / "backups_ver_trailing_dot"
    cfg_dir.mkdir()
    UserConfig(
        str(cfg_dir / "work.ini"),
        defaults={"s": {"k": "v_work"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_ver_dot = UserConfig(
        str(cfg_dir / "work-2.0..ini"),
        defaults={"s": {"k": "v_dot"}},
        version=Version("20.0"),
        backup=True,
    )
    conf_ver_dot._make_backup()
    backup_dir = Path(conf_ver_dot._dirname) / conf_ver_dot._backup_folder
    legacy_parent_ver_bak = backup_dir / "work-2.0..ini.bak"
    legacy_parent_ver_bak.write_text("legacy-work-v2", encoding="utf-8")

    own_bak = Path(conf_ver_dot.backup_path_for_version(None))
    assert own_bak.name == "work-2.0..ini.backup.bak"
    assert own_bak.exists()

    conf_ver_dot.cleanup()
    assert not own_bak.exists()
    assert legacy_parent_ver_bak.exists()
    assert legacy_parent_ver_bak.read_text(encoding="utf-8") == "legacy-work-v2"


def test_database_transaction_guard_preserves_caller_savepoints_and_active_cursors() -> None:
    """Non-destructive tx guard preserves caller SAVEPOINTs and concurrent INSERT...RETURNING cursors."""
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        db = Database(conn)

        # Case A: Caller SAVEPOINT + ROLLBACK TO survives db.execute() inside db.transaction().
        with db.transaction():
            db.execute("INSERT INTO items VALUES (1)")
            db.execute("SAVEPOINT one")
            db.execute("INSERT INTO items VALUES (2)")
            db.execute("ROLLBACK TO one")
            db.execute("RELEASE one")

        rows = [r[0] for r in conn.execute("SELECT id FROM items ORDER BY id").fetchall()]
        assert rows == [1]

        # Case B: Partially consumed INSERT...RETURNING cursor does not fail on next db.execute().
        with db.transaction():
            cur = db.execute("INSERT INTO items VALUES (10), (20), (30) RETURNING id")
            first = cur.fetchone()
            assert first is not None and first[0] == 10
            db.execute("INSERT INTO items VALUES (40)")
            rest = [r[0] for r in cur.fetchall()]
            assert rest == [20, 30]

        rows2 = [r[0] for r in conn.execute("SELECT id FROM items ORDER BY id").fetchall()]
        assert rows2 == [1, 10, 20, 30, 40]
    finally:
        conn.close()


def test_atomic_remote_file_update_no_unlink_before_replace(
    m: Any, tmp_path: Path
) -> None:
    """Verified remote file update uses atomic overwrite=True move without pre-unlinking target."""
    from maestral import sync as sync_mod

    dbx = tmp_path / "dbx_atomic_upd"
    dbx.mkdir()
    m.cred_storage.save_creds("dbid:ATOM_1", "tok")
    m.sync.dropbox_path = str(dbx)
    target = dbx / "live.txt"
    target.write_bytes(b"v1-live")
    with m.sync._database_access():
        m.sync._index_table.update(
            _make_index_entry(
                "/live.txt",
                rev="r1",
                last_sync=9999999999.0,
                content_hash_val=_r10_hash_bytes(b"v1-live"),
            )
        )

    def _dl(_rev: str, dst: str, **_kw: Any) -> FileMetadata:
        Path(dst).write_bytes(b"v2-live")
        return FileMetadata(
            name="live.txt",
            path_lower="/live.txt",
            path_display="/live.txt",
            id="id:live",
            client_modified=datetime.now(timezone.utc),
            server_modified=datetime.now(timezone.utc),
            rev="r2",
            size=7,
            content_hash=_r10_hash_bytes(b"v2-live"),
            symlink_target=None,
            shared=False,
            modified_by="dbid:ATOM_1",
            is_downloadable=True,
        )

    ev = SyncEvent(
        direction=SyncDirection.Down,
        item_type=ItemType.File,
        change_type=ChangeType.Modified,
        dbx_path="/live.txt",
        dbx_path_lower="/live.txt",
        local_path=str(target),
        status=SyncStatus.Queued,
        size=7,
        sync_time=0.0,
        completed=0,
        rev="r2",
        content_hash=_r10_hash_bytes(b"v2-live"),
    )

    unlinked_targets: list[str] = []
    orig_unlink = os.unlink

    def _watch_unlink(p: Any, *a: Any, **kw: Any) -> None:
        if Path(os.fsdecode(p)) == target:
            unlinked_targets.append(os.fsdecode(p))
        orig_unlink(p, *a, **kw)

    move_overwrites: list[bool] = []
    orig_move = sync_mod.move

    def _watch_move(src: str, dst: str, **kw: Any) -> Any:
        if Path(dst) == target:
            move_overwrites.append(bool(kw.get("overwrite", True)))
        return orig_move(src, dst, **kw)

    with (
        patch.object(
            m.sync.client,
            "get_account_info",
            return_value=Mock(account_id="dbid:ATOM_1", display_name="User", email="u@e.com"),
        ),
        patch.object(m.sync.client, "download", side_effect=_dl),
        patch("maestral.sync.os.unlink", side_effect=_watch_unlink),
        patch("maestral.sync.move", side_effect=_watch_move),
    ):
        assert m.sync._on_remote_file(ev) is SyncStatus.Done

    assert target.read_bytes() == b"v2-live"
    assert unlinked_targets == [], "Target must not be unlinked before atomic replace"
    assert move_overwrites == [True]


def test_appdirs_strips_inherited_setgid_bit(tmp_path: Path) -> None:
    """to_full_path(..., dir_mode=0o700) strips inherited setgid bits (02700 -> 0700)."""
    import stat

    from maestral.utils.appdirs import to_full_path

    app_dir = tmp_path / "setgid_app_dir"
    app_dir.mkdir(mode=0o700)
    os.chmod(app_dir, 0o2700)
    if (os.lstat(app_dir).st_mode & stat.S_ISGID) == 0:
        pytest.skip("Filesystem does not preserve setgid bit on test directory")

    to_full_path(str(tmp_path), "setgid_app_dir", None, create=True, dir_mode=0o700)
    assert (os.lstat(app_dir).st_mode & 0o7777) == 0o700
