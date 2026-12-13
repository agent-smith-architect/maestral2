import logging
import os
import os.path as osp
import sys
import tempfile
from pathlib import Path

import pytest
from keyrings.alt.file import PlaintextKeyring

from maestral.client import DropboxClient
from maestral.config import list_configs, remove_configuration
from maestral.config.main import clear_config_registries
from maestral.daemon import Stop, stop_maestral_daemon_process
from maestral.fsevents import Observer
from maestral.keyring import CredentialStorage
from maestral.main import Maestral
from maestral.sync import SyncEngine
from maestral.utils.appdirs import get_home_dir
from maestral.utils.path import delete


@pytest.fixture(autouse=True)
def isolated_env(tmp_path_factory, monkeypatch, request):
    """
    Isolate all Maestral config, data, cache, runtime, home, and keyring storage
    from the user's real environment for every offline test without polluting the
    test function's own ``tmp_path``.
    """
    base = tmp_path_factory.mktemp("maestral-env")
    # Darwin sockets are limited to 103 path bytes. Keep the isolated home
    # on pytest's volume even when macOS supplies a long TMPDIR.
    if sys.platform == "darwin":
        short = tempfile.TemporaryDirectory(dir="/private/tmp")
        request.addfinalizer(short.cleanup)
        alias = Path(short.name) / "env"
        alias.symlink_to(base, target_is_directory=True)
        base = alias
    home_dir = base / "home"
    config_dir = base / "config"
    data_dir = base / "data"
    cache_dir = base / "cache"
    runtime_dir = base / "runtime"
    cwd_dir = base / "cwd"
    for d in (home_dir, config_dir, data_dir, cache_dir, runtime_dir, cwd_dir):
        d.mkdir(parents=True, exist_ok=True)
    os.chmod(runtime_dir, 0o700)

    # Resolve any relative PYTHONPATH entries (such as "src") to absolute paths
    # before chdir so detached daemon subprocesses still import the checkout under test.
    pythonpath = os.environ.get("PYTHONPATH")
    if pythonpath:
        abs_entries = [
            os.path.abspath(p) if p else p for p in pythonpath.split(os.pathsep)
        ]
        monkeypatch.setenv("PYTHONPATH", os.pathsep.join(abs_entries))

    monkeypatch.chdir(cwd_dir)
    monkeypatch.setenv("HOME", str(home_dir))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(config_dir))
    monkeypatch.setenv("XDG_DATA_HOME", str(data_dir))
    monkeypatch.setenv("XDG_CACHE_HOME", str(cache_dir))
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(runtime_dir))

    monkeypatch.setattr(PlaintextKeyring, "file_path", str(base / "test-keyring.cfg"))
    monkeypatch.setattr("keyring.backend.get_all_keyring", lambda: [PlaintextKeyring()])
    monkeypatch.setenv("MAESTRAL_ALLOW_PLAINTEXT_KEYRING", "1")

    # An offline test should never depend on Dropbox responding before close().
    monkeypatch.setattr("maestral.manager.check_connection", lambda *a, **kw: False)

    clear_config_registries()
    yield
    clear_config_registries()


@pytest.fixture
def m():
    m = Maestral("test-config")
    m.log_level = logging.DEBUG
    yield m
    m.close()
    remove_configuration(m.config_name)


@pytest.fixture
def sync():
    local_dir = osp.join(get_home_dir(), "dummy_dir")
    os.mkdir(local_dir)

    sync = SyncEngine(DropboxClient("test-config", CredentialStorage("test-config")))
    sync.fs_events.enable()
    sync.dropbox_path = local_dir

    observer = Observer()
    observer.schedule(sync.fs_events, sync.dropbox_path, recursive=True)
    observer.start()

    yield sync

    observer.stop()
    observer.join()
    sync.close()
    sync.client.close()

    remove_configuration("test-config")
    delete(sync.dropbox_path)


@pytest.fixture
def client():
    c = DropboxClient("test-config", CredentialStorage("test-config"))
    yield c
    c.close()
    remove_configuration("test-config")


@pytest.fixture
def config_name(prefix: str = "test-config"):
    i = 0
    config_name = f"{prefix}-{i}"

    while config_name in list_configs():
        i += 1
        config_name = f"{prefix}-{i}"

    yield config_name

    res = stop_maestral_daemon_process(config_name)

    if res is Stop.Failed:
        raise RuntimeError("Could not stop test daemon")

    remove_configuration(config_name)
