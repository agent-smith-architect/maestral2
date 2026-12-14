#
# Copyright © Spyder Project Contributors
# Licensed under the terms of the MIT License
# (see spyder/__init__.py for details)

"""
This module provides user configuration file management and is mostly copied from the
config module of the Spyder IDE.
"""

from __future__ import annotations

import ast
import configparser as cp
import copy
import io
import logging
import os
import os.path as osp
import re
import shutil
import stat
import tempfile
from collections.abc import Iterable, Iterator, MutableSet
from threading import RLock
from typing import Any, TypeVar

from packaging.version import Version

logger = logging.getLogger(__name__)

_DefaultsType = dict[str, dict[str, Any]]
_T = TypeVar("_T")
_DEFAULT_VERSION = Version("0.0.0")

# =============================================================================
# Auxiliary classes
# =============================================================================


class NoDefault:
    pass


# =============================================================================
# Defaults class
# =============================================================================


class DefaultsConfig(cp.ConfigParser):
    """
    Class used to save defaults to a file and as base class for UserConfig.
    """

    def __init__(self, path: str) -> None:
        super().__init__(interpolation=None)

        dirname, basename = osp.split(path)
        filename, ext = osp.splitext(basename)

        self._path = path
        self._dirname = dirname
        self._filename = filename
        self._suffix = ext

    def _set(self, section: str, option: str, value: Any) -> None:
        """Private set method"""
        if not self.has_section(section):
            self.add_section(section)
        if not isinstance(value, str):
            value = repr(value)

        super().set(section, option, value)

    def save(self) -> None:
        """Atomically save config into the associated file."""
        os.makedirs(self._dirname, exist_ok=True)
        existing_mode: int | None = None
        try:
            existing_mode = stat.S_IMODE(os.stat(self.config_path).st_mode)
        except OSError:
            existing_mode = None

        tmp_path: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self._dirname,
                prefix=f".{self._filename}-",
                suffix=".tmp",
                delete=False,
            ) as configfile:
                tmp_path = configfile.name
                self.write(configfile)
                configfile.flush()
                os.fsync(configfile.fileno())
            if existing_mode is not None:
                os.chmod(tmp_path, existing_mode)
            os.replace(tmp_path, self.config_path)
            tmp_path = None
            try:
                dir_fd = os.open(self._dirname, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            except OSError:
                dir_fd = -1
            if dir_fd >= 0:
                try:
                    os.fsync(dir_fd)
                except OSError:
                    pass
                finally:
                    os.close(dir_fd)
        finally:
            if tmp_path is not None:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass

    @property
    def config_path(self) -> str:
        """The ini file where this configuration is stored."""
        return self._path


# =============================================================================
# User config class
# =============================================================================


class UserConfig(DefaultsConfig):
    """
    UserConfig class, based on ConfigParser. This class is safe to use from different
    threads but must not be used from different processes!

    :param path: Configuration file will be saved to this path.
    :param defaults: Dictionary containing options.
    :param version: Version of the configuration file.
    :param backup: Whether to create a backup on version changes and on initial setup.
    :param remove_obsolete: If `True`, values that were removed from the configuration
        on version change, are removed from the saved configuration file.

    .. note:: The ``get`` and ``set`` arguments number and type differ from the
        reimplemented methods.
    """

    DEFAULT_SECTION_NAME = "main"

    def __init__(
        self,
        path: str,
        defaults: _DefaultsType | None = None,
        load: bool = True,
        version: Version = _DEFAULT_VERSION,
        backup: bool = False,
        remove_obsolete: bool = False,
    ) -> None:
        super().__init__(path=path)

        self._lock = RLock()

        self._load = load
        self._backup = backup
        self._remove_obsolete = remove_obsolete

        self.default_config = self._set_defaults(version, defaults)

        # Set all values to defaults. They may be overwritten later
        # when loading form file.
        self.reset_to_defaults(save=False)

        self._backup_folder = "backups"
        self._backup_suffix = "bak"

        if backup:
            self._make_backup()

        if load:
            # If config file already exists, it overrides Default options.
            self._load_from_ini(self.config_path)

            try:
                old_version = self.get_version()
            except cp.NoOptionError:
                old_version = version

            # Updating defaults only if major/minor version is different.

            if version != old_version:
                if backup:
                    self._make_backup(old_version)

                self.apply_configuration_patches(old_version)

                # Remove deprecated options if major version has changed.
                if remove_obsolete and version.major > old_version.major:
                    self.remove_deprecated_options(save=False)

                # Set new version number.
                self.set_version(version, save=False)

            # Save any changes back to file.
            self.save()

    # --- Helpers and checkers ---------------------------------------------------------

    def _set_defaults(
        self, version: Version, defaults: _DefaultsType | None
    ) -> _DefaultsType:
        """
        Check if defaults are valid and update defaults values.

        :param version: The config version.
        :param defaults: New default config values.
        """
        if defaults:
            defaults = copy.deepcopy(defaults)
        else:
            defaults = {}

        if UserConfig.DEFAULT_SECTION_NAME not in defaults:
            defaults[UserConfig.DEFAULT_SECTION_NAME] = {}

        self.default_config = defaults
        self.default_config[UserConfig.DEFAULT_SECTION_NAME]["version"] = str(version)

        return self.default_config

    def _make_backup(self, version: Version | None = None) -> None:
        """
        Make a backup of the configuration file.

        :param version: If a version is provided, it will be appended after the config
            suffix so sibling profile names (e.g. ``work`` and ``work-2.0``) cannot
            collide.
        """
        os.makedirs(self._dirname, exist_ok=True)
        backup_path = self.backup_path_for_version(version)
        os.makedirs(osp.dirname(backup_path), exist_ok=True)

        try:
            shutil.copyfile(self.config_path, backup_path)
        except OSError:
            pass

    def _load_from_ini(self, path: str) -> None:
        """
        Loads the configuration from the given path. Overwrites any current values
        stored in memory.

        :param path: Path of config file to load.
        """
        with self._lock:
            try:
                self.read(path, encoding="utf-8")
            except cp.MissingSectionHeaderError:
                logger.error("File contains no section headers.")

    def remove_deprecated_options(self, save: bool = True) -> None:
        """
        Remove options which are present in the file but not in defaults.
        """
        for section in self.sections():
            for option, _ in self.items(section, raw=True):
                if self.get_default(section, option) is NoDefault:
                    try:
                        self.remove_option(section, option, save)
                        if len(self.items(section, raw=True)) == 0:
                            self.remove_section(section)
                    except cp.NoSectionError:
                        self.remove_section(section, save)

    # --- Compatibility API ------------------------------------------------------------

    def backup_path_for_version(self, version: Version | None) -> str:
        """
        Get backup location based on version.

        Places the version token after ``self._suffix`` (e.g. ``work.ini.20.0.bak``)
        and omits the duplicate dot on unversioned backups (``work.ini.bak``) so
        profile names like ``work`` and ``work-2.0`` never collide.

        :param version: The version of the backup, if any.
        :returns: The path for the backup file.
        """
        directory = osp.join(self._dirname, self._backup_folder)

        if version:
            name = f"{self._filename}{self._suffix}.{str(version)}.{self._backup_suffix}"
        elif self._filename.endswith("."):
            # Disambiguate trailing-dot profiles (e.g. "work.") so their unversioned
            # backup never collides with legacy double-dot backups ("work..ini.bak")
            # created by older versions of profile "work".
            name = f"{self._filename}{self._suffix}.backup.{self._backup_suffix}"
        else:
            name = f"{self._filename}{self._suffix}.{self._backup_suffix}"

        return osp.join(directory, name)

    def apply_configuration_patches(self, old_version: Version) -> None:
        """
        Apply any patch to configuration values on version changes.

        To be reimplemented if patches to configuration values are needed.

        :param old_version: Old config version to patch.
        """
        pass

    # --- Public API -------------------------------------------------------------------

    def save(self) -> None:
        """Atomically save config into the associated file under the config lock."""
        with self._lock:
            super().save()

    def _matches_disk_contents(self) -> bool:
        buf = io.StringIO()
        self.write(buf)
        serialized = buf.getvalue().encode("utf-8")
        try:
            with open(self.config_path, "rb") as f:
                return f.read(len(serialized) + 1) == serialized
        except OSError:
            return False

    def set_many(
        self,
        updates: Iterable[tuple[str, str, Any]],
        save: bool = True,
        *,
        skip_if_unchanged: bool = False,
    ) -> None:
        """
        Atomically validate and apply multiple ``(section, option, value)`` updates.
        Restores prior in-memory values if validation or persistence fails.

        When ``skip_if_unchanged`` is True and ``save`` is True, skips writing to disk
        if the serialized config already matches the existing file on disk.
        """
        update_list = list(updates)
        if not update_list:
            return

        with self._lock:
            coerced_updates: list[tuple[str, str, Any]] = []
            pending_defaults: dict[tuple[str, str], Any] = {}
            for section, option, value in update_list:
                key = (section, option)
                default_value = pending_defaults.get(
                    key, self.get_default(section, option)
                )
                if default_value is NoDefault:
                    default_value = value
                    pending_defaults[key] = default_value

                if (
                    isinstance(default_value, float)
                    and isinstance(value, int)
                    and not isinstance(value, bool)
                ):
                    value = float(value)

                if type(default_value) is not type(value):
                    raise ValueError(
                        f"Inconsistent type for config value [{section}][{option}]. "
                        f"Expected {default_value.__class__.__name__} but "
                        f"got {value.__class__.__name__}."
                    )
                coerced_updates.append((section, option, value))

            snapshots: list[tuple[str, str, bool, bool, str | None, Any]] = []
            seen: set[tuple[str, str]] = set()
            for section, option, _ in coerced_updates:
                key = (section, option)
                if key not in seen:
                    seen.add(key)
                    has_sec = self.has_section(section)
                    has_opt = has_sec and self.has_option(section, option)
                    raw_val = (
                        super().get(section, option, raw=True) if has_opt else None
                    )
                    prev_default = self.get_default(section, option)
                    snapshots.append(
                        (section, option, has_sec, has_opt, raw_val, prev_default)
                    )

            try:
                for section, option, value in coerced_updates:
                    if self.get_default(section, option) is NoDefault:
                        self.set_default(section, option, value)
                    self._set(section, option, value)
                if save and not (skip_if_unchanged and self._matches_disk_contents()):
                    self.save()
            except Exception:
                for (
                    section,
                    option,
                    has_sec,
                    has_opt,
                    raw_val,
                    prev_default,
                ) in snapshots:
                    if prev_default is NoDefault:
                        sec_defaults = self.default_config.get(section)
                        if sec_defaults is not None:
                            sec_defaults.pop(option, None)
                            if not sec_defaults:
                                self.default_config.pop(section, None)
                    if not has_sec:
                        if self.has_section(section):
                            super().remove_section(section)
                    elif not has_opt:
                        if self.has_option(section, option):
                            super().remove_option(section, option)
                    elif raw_val is not None:
                        super().set(section, option, raw_val)
                raise

    def get_version(self) -> Version:
        """
        Get the current config version.

        :returns: Configuration (not application!) version.
        """
        with self._lock:
            version_str = self.get(UserConfig.DEFAULT_SECTION_NAME, "version")
            return Version(version_str)

    def set_version(self, version: Version, save: bool = True) -> None:
        """
        Set configuration (not application!) version.

        :param version: New version to set.
        :param save: Whether to save changes to drive.
        """
        with self._lock:
            self.set(
                UserConfig.DEFAULT_SECTION_NAME, "version", str(version), save=save
            )

    def reset_to_defaults(
        self,
        section: str | None = None,
        save: bool = True,
    ) -> None:
        """
        Reset config to default values.

        :param section: The section to reset. If not given, reset all sections.
        :param save: Whether to save the changes to the drive.
        """
        with self._lock:
            for sec, options in self.default_config.items():
                if section is None or section == sec:
                    for option in options:
                        value = options[option]
                        self._set(sec, option, value)
            if save:
                self.save()

    def get_default(self, section: str, option: str) -> Any:
        """
        Get default value for a given ``section`` and ``option``.

        This is useful for type checking in `get` method.

        :param section: Section to search for option.
        :param option: Config option.
        :returns: Config value or None if section / option do not exist.
        """
        with self._lock:
            secdict = self.default_config.get(section, {})
            return secdict.get(option, NoDefault)

    def get(self, section: str, option: str, default: Any = NoDefault) -> Any:  # type: ignore
        """
        Get an option.

        :param section: Config section to search in.
        :param option: Config option to get.
        :param default: Default value to fall back to if not present.
        :returns: Config value.
        :raises cp.NoSectionError: if the section does not exist.
        :raises cp.NoOptionError: if the option does not exist and no default is given.
        """
        with self._lock:
            if not self.has_section(section):
                if default is NoDefault:
                    raise cp.NoSectionError(section)
                else:
                    self.add_section(section)

            if not self.has_option(section, option):
                if default is NoDefault:
                    raise cp.NoOptionError(option, section)
                else:
                    self.set(section, option, default)
                    return default

            raw_value: str = super().get(section, option, raw=True)
            default_value = self.get_default(section, option)
            value: Any

            if isinstance(default_value, str):
                value = raw_value
            else:
                try:
                    value = ast.literal_eval(raw_value)
                except (SyntaxError, ValueError):
                    value = raw_value

            if default_value is not NoDefault:
                if type(default_value) is not type(value):
                    logger.error(
                        f"Inconsistent config type for [{section}][{option}]. "
                        f"Expected {default_value.__class__.__name__} but "
                        f"got {value.__class__.__name__}."
                    )

            return value

    def set_default(self, section: str, option: str, default_value: Any) -> None:
        """
        Set Default value for a given `section`, `option`.

        If the section or option does not exist, it will be created.
        """
        with self._lock:
            if section not in self.default_config:
                self.default_config[section] = {}

            self.default_config[section][option] = default_value

    def set(self, section: str, option: str, value: Any, save: bool = True) -> None:  # type: ignore
        """
        Set an ``option` on a given ``section``.

        If section is None, the ``option`` is added to the default section.

        :param section: Config section to search in.
        :param option: Config option to set.
        :param value: Config value.
        :param save: Whether to save the changes to the drive.
        """
        self.set_many([(section, option, value)], save=save)

    def remove_section(
        self, section: str | cp._UNNAMED_SECTION, save: bool = True
    ) -> bool:
        """
        Remove ``section`` and all options within it.

        :param section: Section to remove from the config file.
        :param save: Whether to save the changes to the drive.
        :returns: Whether the section was removed successfully.
        """
        with self._lock:
            res = super().remove_section(section)
            if save:
                self.save()
            return res

    def remove_option(
        self, section: str | cp._UNNAMED_SECTION, option: str, save: bool = True
    ) -> bool:
        """
        Remove ``option`` from ``section``.

        :param section: Section to look for the option.
        :param option: Option to remove from the config file.
        :param save: Whether to save the changes to the drive.
        :returns: Whether the section was removed successfully.
        """
        with self._lock:
            res = super().remove_option(section, option)
            if save:
                self.save()
            return res

    def cleanup(self) -> None:
        """Remove files associated with config and reset to defaults."""
        with self._lock:
            self.reset_to_defaults(save=False)
            backup_path = osp.join(self._dirname, self._backup_folder)

            # remove config file
            try:
                os.remove(self.config_path)
            except FileNotFoundError:
                pass

            # remove saved backups belonging specifically to this config
            if osp.isdir(backup_path):
                # Check whether this profile's own name looks like "<base>-<ver>"
                # (with or without a trailing dot, e.g. "work-2.0" or "work-2.0.")
                # where "<base><suffix>" exists. In that case "<base>-<ver>..ini.bak"
                # could be "<base>"'s legacy versioned backup — preserve it.
                ambiguous_with_parent = False
                base_for_ver = (
                    self._filename[:-1]
                    if self._filename.endswith(".")
                    else self._filename
                )
                m_ver = re.match(r"^(.+)-(\d+\.\d+(?:\.\d+)?)$", base_for_ver)
                if m_ver:
                    parent_cfg = osp.join(
                        self._dirname, f"{m_ver.group(1)}{self._suffix}"
                    )
                    if osp.exists(parent_cfg):
                        ambiguous_with_parent = True

                exact_backups: set[str] = set()
                if self._filename.endswith("."):
                    exact_backups.add(
                        f"{self._filename}{self._suffix}.backup.{self._backup_suffix}"
                    )
                    parent_without_dot = osp.join(
                        self._dirname, f"{self._filename[:-1]}{self._suffix}"
                    )
                    if not ambiguous_with_parent and not osp.exists(parent_without_dot):
                        exact_backups.add(
                            f"{self._filename}{self._suffix}.{self._backup_suffix}"
                        )
                else:
                    exact_backups.add(
                        f"{self._filename}{self._suffix}.{self._backup_suffix}"
                    )

                dot_sibling_cfg = osp.join(
                    self._dirname, f"{self._filename}.{self._suffix}"
                )
                if not ambiguous_with_parent and not osp.exists(dot_sibling_cfg):
                    exact_backups.add(
                        f"{self._filename}.{self._suffix}.{self._backup_suffix}"
                    )

                new_versioned_prefix = f"{self._filename}{self._suffix}."
                new_versioned_suffix = f".{self._backup_suffix}"
                versioned_prefix = f"{self._filename}-"
                # Legacy _get_backup_path() historically joined with an extra dot when
                # self._suffix starts with "." (e.g. "work-20.0..ini.bak").
                versioned_suffixes = (
                    f".{self._suffix}.{self._backup_suffix}",
                    f"{self._suffix}.{self._backup_suffix}",
                )
                with os.scandir(backup_path) as it:
                    for file in it:
                        matches_versioned = False
                        if (
                            file.name.startswith(new_versioned_prefix)
                            and file.name.endswith(new_versioned_suffix)
                            and len(file.name)
                            > len(new_versioned_prefix) + len(new_versioned_suffix)
                        ):
                            ver_part = file.name[
                                len(new_versioned_prefix) : -len(new_versioned_suffix)
                            ]
                            if re.fullmatch(r"\d+\.\d+(?:\.\d+)?", ver_part):
                                matches_versioned = True
                        elif file.name.startswith(versioned_prefix):
                            for vsuf in versioned_suffixes:
                                if file.name.endswith(vsuf):
                                    version_part = file.name[
                                        len(versioned_prefix) : -len(vsuf)
                                    ]
                                    # Match clean numeric version backups (e.g. "20.0" or
                                    # "1.0.0") and preserve ambiguous backups if a sibling
                                    # profile with that exact name exists.
                                    if re.fullmatch(r"\d+\.\d+(?:\.\d+)?", version_part):
                                        sibling_cfg = osp.join(
                                            self._dirname,
                                            f"{self._filename}-{version_part}{self._suffix}",
                                        )
                                        dot_sibling_cfg = osp.join(
                                            self._dirname,
                                            f"{self._filename}-{version_part}.{self._suffix}",
                                        )
                                        if not osp.exists(sibling_cfg) and not (
                                            vsuf.startswith(".")
                                            and osp.exists(dot_sibling_cfg)
                                        ):
                                            matches_versioned = True
                                    break
                        if file.name in exact_backups or matches_versioned:
                            try:
                                os.remove(file.path)
                            except FileNotFoundError:
                                pass


# ======================================================================================
# Wrapper classes
# ======================================================================================


class PersistentMutableSet(MutableSet[_T]):
    """Wraps a list in our state file as a Mapping

    :param conf: UserConfig instance to store the set.
    :param section: Section name in state file.
    :param option: Option name in state file.
    """

    def __init__(self, conf: UserConfig, section: str, option: str) -> None:
        super().__init__()
        self.section = section
        self.option = option
        self._conf = conf
        self._lock = RLock()

    def __iter__(self) -> Iterator[_T]:
        with self._lock:
            return iter(self._conf.get(self.section, self.option))

    def __contains__(self, entry: Any) -> bool:
        with self._lock:
            return entry in self._conf.get(self.section, self.option)

    def __len__(self) -> int:
        with self._lock:
            return len(self._conf.get(self.section, self.option))

    def add(self, entry: _T) -> None:
        with self._lock:
            state_list = self._conf.get(self.section, self.option)
            if entry in state_list:
                return
            updated = set(state_list)
            updated.add(entry)
            self._conf.set(self.section, self.option, list(updated))

    def discard(self, entry: _T) -> None:
        with self._lock:
            state_list = self._conf.get(self.section, self.option)
            if entry not in state_list:
                return
            updated = set(state_list)
            updated.discard(entry)
            self._conf.set(self.section, self.option, list(updated))

    def update(self, *others: Iterable[_T]) -> None:
        with self._lock:
            current = set(self._conf.get(self.section, self.option))
            updated = current.copy()
            updated.update(*others)
            if updated == current:
                return
            self._conf.set(self.section, self.option, list(updated))

    def difference_update(self, *others: Iterable[_T]) -> None:
        with self._lock:
            current = set(self._conf.get(self.section, self.option))
            updated = current.copy()
            updated.difference_update(*others)
            if updated == current:
                return
            self._conf.set(self.section, self.option, list(updated))

    def replace(self, remove: Iterable[_T], add: Iterable[_T]) -> None:
        """Atomically removes ``remove`` and adds ``add`` in a single persisted write."""
        with self._lock:
            current = set(self._conf.get(self.section, self.option))
            updated = (current - set(remove)) | set(add)
            if updated == current:
                return
            self._conf.set(self.section, self.option, list(updated))

    def clear(self) -> None:
        """Clears all elements."""
        with self._lock:
            if not self._conf.get(self.section, self.option):
                return
            self._conf.set(self.section, self.option, [])

    def __repr__(self) -> str:
        return (
            f"<{self.__class__.__name__}(section='{self.section}',"
            f"option='{self.option}', entries={list(self)})>"
        )
