import configparser as cp
import errno
import os
from unittest.mock import patch

import pytest
from packaging.version import Version

from maestral.config.user import UserConfig

from .conftest import CONF_VERSION, DEFAULTS_CONFIG


def test_config_creation(config):
    # Check that all config values have been set correctly.

    for section_name, section in DEFAULTS_CONFIG.items():
        for option, value in section.items():
            assert config.get(section_name, option) == value

    assert config.get_version() == CONF_VERSION


def test_get_failures(config):
    # Check getting non-existing config options.
    with pytest.raises(cp.NoOptionError):
        config.get("main", "invalid_option")

    with pytest.raises(cp.NoSectionError):
        config.get("invalid_section", "invalid_option")

    assert config.get("main", "invalid_option", "default") == "default"
    assert config.get("invalid_section", "invalid_option", "default") == "default"


def test_set_option(config):
    # Test setting valid config values of different types.
    config.set("sync", "path", "/test/path")
    config.set("sync", "excluded_items", ["a", "b", "c"])
    config.set("new_section", "new_option", {"a", "b", "c"})

    assert config.get("sync", "path") == "/test/path"
    assert config.get("sync", "excluded_items") == ["a", "b", "c"]
    assert config.get("new_section", "new_option") == {"a", "b", "c"}

    # Check setting invalid config values.
    with pytest.raises(ValueError):
        config.set("sync", "path", 1234)

    with pytest.raises(ValueError):
        config.set("sync", "excluded_items", "path")


def test_update(config):
    old_version = CONF_VERSION

    # Modify some values.
    config.set("auth", "account_id", "my id")
    config.set("sync", "path", "/path/to/folder")

    # Remove a default config option.
    del DEFAULTS_CONFIG["sync"]["path"]

    # Add a default config option.
    DEFAULTS_CONFIG["sync"]["new_option"] = "brand new"

    # Modify some default config options.
    DEFAULTS_CONFIG["auth"]["account_id"] = "another id"
    DEFAULTS_CONFIG["sync"]["upload"] = False

    # Create a new instance with modified defaults.
    new_version = f"{old_version.major + 1}.{old_version.minor}.{old_version.micro}"

    for i in range(2):
        conf = UserConfig(
            str(config.config_path),
            defaults=DEFAULTS_CONFIG,
            version=Version(new_version),
            backup=True,
            remove_obsolete=True,
        )

        # Check that the config was updated properly.

        assert conf.get("auth", "account_id") == "my id"
        assert conf.get("sync", "new_option") == "brand new"

        with pytest.raises(cp.NoOptionError):
            conf.get("sync", "path")


def test_set_many_skip_if_unchanged_preserves_default_and_safety_semantics(tmp_path):
    path = tmp_path / "opt-in.ini"
    conf = UserConfig(
        str(path),
        defaults={"account": {"email": "orig@example.com", "usage": "10%"}},
        version=CONF_VERSION,
        backup=False,
    )

    with patch.object(conf, "save", wraps=conf.save) as save_spy:
        # Global set()/set_many() keep saving unconditionally by default.
        conf.set("account", "email", "orig@example.com")
        conf.set_many([("account", "email", "orig@example.com")])
        assert save_spy.call_count == 2

        # Opt-in skip_if_unchanged suppresses redundant saves when already persisted.
        ino_before = os.stat(path).st_ino
        conf.set_many(
            [("account", "email", "orig@example.com"), ("account", "usage", "10%")],
            skip_if_unchanged=True,
        )
        assert save_spy.call_count == 2
        assert os.stat(path).st_ino == ino_before

        # Changing any value triggers a single atomic save.
        conf.set_many(
            [("account", "email", "new@example.com"), ("account", "usage", "10%")],
            skip_if_unchanged=True,
        )
        assert save_spy.call_count == 3
        assert "new@example.com" in path.read_text(encoding="utf-8")

        # save=False updates memory without writing; a subsequent save=True with the
        # same value sees disk contents still differ and flushes to disk.
        conf.set_many(
            [("account", "usage", "25%")],
            save=False,
            skip_if_unchanged=True,
        )
        assert save_spy.call_count == 3
        assert conf.get("account", "usage") == "25%"
        assert "25%" not in path.read_text(encoding="utf-8")

        conf.set_many(
            [("account", "usage", "25%")],
            save=True,
            skip_if_unchanged=True,
        )
        assert save_spy.call_count == 4
        assert "25%" in path.read_text(encoding="utf-8")

        # Now clean again: repeat call skips disk save.
        conf.set_many(
            [("account", "usage", "25%")],
            save=True,
            skip_if_unchanged=True,
        )
        assert save_spy.call_count == 4

        # External modification on disk forces a save even for unchanged values.
        path.write_text("[account]\nemail = stale@example.com\n", encoding="utf-8")
        conf.set_many(
            [("account", "usage", "25%")],
            save=True,
            skip_if_unchanged=True,
        )
        assert save_spy.call_count == 5
        assert "new@example.com" in path.read_text(encoding="utf-8")

        # External deletion of backing file forces a save even for unchanged values.
        os.unlink(path)
        conf.set_many(
            [("account", "usage", "25%")],
            save=True,
            skip_if_unchanged=True,
        )
        assert save_spy.call_count == 6
        assert path.exists()


def test_set_many_skip_if_unchanged_first_save_and_failed_write_retry(tmp_path):
    # load=False leaves config unsaved on disk; first save must still write even when
    # values match in-memory defaults.
    path = tmp_path / "first-save.ini"
    conf = UserConfig(
        str(path),
        defaults={"account": {"email": "", "usage": ""}},
        version=CONF_VERSION,
        load=False,
        backup=False,
    )
    assert not path.exists()

    with patch.object(conf, "save", wraps=conf.save) as save_spy:
        conf.set_many([("account", "email", "")], skip_if_unchanged=True)
        assert save_spy.call_count == 1
        assert path.exists()

        # Subsequent no-op call skips save.
        conf.set_many([("account", "email", "")], skip_if_unchanged=True)
        assert save_spy.call_count == 1

    # Validation error rolls back without touching disk or dirty state.
    with (
        patch.object(conf, "save", wraps=conf.save) as save_spy,
        pytest.raises(ValueError),
    ):
        conf.set_many(
            [("account", "email", "bad-rollback@example.com"), ("account", "usage", 123)],
            skip_if_unchanged=True,
        )
    assert save_spy.call_count == 0
    assert conf.get("account", "email") == ""

    # Failed save rolls back in-memory state so retrying the same update writes cleanly.
    with (
        patch.object(conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        conf.set_many(
            [("account", "email", "retry@example.com"), ("account", "usage", "50%")],
            skip_if_unchanged=True,
        )
    assert conf.get("account", "email") == ""
    assert conf.get("account", "usage") == ""

    with patch.object(conf, "save", wraps=conf.save) as save_spy:
        conf.set_many(
            [("account", "email", "retry@example.com"), ("account", "usage", "50%")],
            skip_if_unchanged=True,
        )
        assert save_spy.call_count == 1
        assert conf.get("account", "email") == "retry@example.com"
        assert "retry@example.com" in path.read_text(encoding="utf-8")

    # Failed flush of prior save=False leaves disk stale so retry with identical
    # values still persists.
    conf.set_many([("account", "usage", "75%")], save=False)
    with (
        patch.object(conf, "save", side_effect=OSError(errno.ENOSPC, "disk full")),
        pytest.raises(OSError),
    ):
        conf.set_many([("account", "usage", "75%")], skip_if_unchanged=True)
    assert "75%" not in path.read_text(encoding="utf-8")

    with patch.object(conf, "save", wraps=conf.save) as save_spy:
        conf.set_many([("account", "usage", "75%")], skip_if_unchanged=True)
        assert save_spy.call_count == 1
        assert "75%" in path.read_text(encoding="utf-8")
