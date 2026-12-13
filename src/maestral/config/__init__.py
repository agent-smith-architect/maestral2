import os
import re
from typing import TypeVar

from ..utils.appdirs import get_cache_path, get_conf_path, get_data_path, get_log_path, get_runtime_path
from .main import MaestralConfig, MaestralState
from .user import PersistentMutableSet

__all__ = [
    "MaestralConfig",
    "MaestralState",
    "PersistentMutableSet",
    "list_configs",
    "remove_configuration",
    "validate_config_name",
]


_C = TypeVar("_C", bound=str)


def list_configs() -> list[str]:
    """
    Lists all maestral configs.

    :returns: A list of all currently existing config files.
    """
    configs = []
    for file in os.listdir(get_conf_path("maestral")):
        if file.endswith(".ini"):
            configs.append(os.path.splitext(os.path.basename(file))[0])

    return configs


def _remove_file_if_exists(path: str) -> None:
    try:
        os.unlink(path)
    except OSError:
        pass


def remove_configuration(
    config_name: str, *, remove_migration_journal: bool = False
) -> None:
    """
    Removes all config and state files associated with the given configuration.

    :param config_name: The configuration to remove.
    :param remove_migration_journal: Whether to also delete any interrupted path-root
        migration recovery journal (``<config_name>.migration.json``). Defaults to
        ``False`` so recovery state is preserved unless explicitly requested.
    """
    validate_config_name(config_name)

    MaestralConfig(config_name).cleanup()
    MaestralState(config_name).cleanup()

    data_path = get_data_path("maestral")
    runtime_path = get_runtime_path("maestral", create=False)
    cache_path = get_cache_path("maestral", create=False)
    log_path = get_log_path("maestral", create=False)

    exact_files = [
        os.path.join(data_path, f"{config_name}.db"),
        os.path.join(data_path, f"{config_name}.db-wal"),
        os.path.join(data_path, f"{config_name}.db-shm"),
        os.path.join(data_path, f"{config_name}.db-journal"),
        os.path.join(data_path, f"{config_name}.relocation_journal.json"),
        os.path.join(runtime_path, f"{config_name}.lock"),
        os.path.join(runtime_path, f"{config_name}.sock"),
        os.path.join(cache_path, f"{config_name}_profile_pic.jpeg"),
        os.path.join(log_path, f"{config_name}.log"),
    ]
    if remove_migration_journal:
        exact_files.append(os.path.join(data_path, f"{config_name}.migration.json"))

    for file in exact_files:
        _remove_file_if_exists(file)

    # Remove profile-owned exclusion/tombstone manifests and detached WAL journals.
    if os.path.isdir(data_path):
        manifest_pat = re.compile(
            rf"^{re.escape(config_name)}\.(?:excl|tomb)_[0-9a-f]{{32}}(?:\.json|\.det\.jsonl)$"
        )
        with os.scandir(data_path) as it:
            for entry in it:
                if manifest_pat.match(entry.name):
                    _remove_file_if_exists(entry.path)

    # Remove only numeric rotated log files (e.g. "<config_name>.log.1") without
    # matching sibling profiles such as "<config_name>.log.dev".
    if os.path.isdir(log_path):
        rotated_prefix = f"{config_name}.log."
        with os.scandir(log_path) as it:
            for entry in it:
                if entry.name.startswith(rotated_prefix):
                    suffix = entry.name[len(rotated_prefix) :]
                    if suffix.isdigit():
                        _remove_file_if_exists(entry.path)


def validate_config_name(string: _C) -> _C:
    """
    Validates that the config name is non-empty, contains no whitespace, and cannot
    act as a path component or path traversal segment.

    :param string: String to validate.
    :returns: The input value.
    :raises ValueError: if the config name is invalid.
    """
    if not string:
        raise ValueError("Config name may not be empty")
    if any(ch.isspace() for ch in string):
        raise ValueError("Config name may not contain any whitespace")
    if (
        "\x00" in string
        or "/" in string
        or "\\" in string
        or os.sep in string
        or (os.altsep and os.altsep in string)
        or string in (".", "..")
    ):
        raise ValueError("Config name may not contain path separators or traversal segments")

    return string
