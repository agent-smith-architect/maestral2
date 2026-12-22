"""
This module contains functions for common path operations.
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import fcntl
import itertools

# system imports
import os
import os.path as osp
import platform
import shutil
import struct
import unicodedata
import uuid
from stat import S_ISDIR, S_ISLNK, S_ISREG
from typing import Union
from collections.abc import Callable, Iterable, Iterator, Sequence

# third party imports
import xattr

from ..constants import IS_LINUX, IS_MACOS

# local imports
from .hashing import DropboxContentHasher

F_GETPATH = 50
# Darwin sys/unistd.h. CPython does not include this key in os.pathconf_names.
_DARWIN_PC_CASE_SENSITIVE = 11


def _path_components(path: str) -> list[str]:
    components = path.strip(osp.sep).split(osp.sep)
    return [c for c in components if c]


_AnyPath = Union[str, bytes, "os.PathLike[str]", "os.PathLike[bytes]"]

# ==== path relationships ==============================================================


def is_child(
    path: str | bytes, parent: str | bytes, case_sensitive: bool = True
) -> bool:
    """
    Checks if ``path`` semantically is inside ``parent``. Neither path needs to
    refer to an actual item on the drive. This function is case-sensitive.

    :param path: Item path.
    :param parent: Parent path.
    :param case_sensitive: Whether to do case-sensitive checks.
    :returns: Whether ``path`` semantically lies inside ``parent``.
    """
    if not case_sensitive:
        path = normalize(path)
        parent = normalize(parent)
    else:
        path = os.fsdecode(path)
        parent = os.fsdecode(parent)

    parent = parent.rstrip(osp.sep) + osp.sep
    path = path.rstrip(osp.sep)

    return path.startswith(parent)


def is_equal_or_child(
    path: str | bytes, parent: str | bytes, case_sensitive: bool = True
) -> bool:
    """
    Checks if ``path`` semantically is inside ``parent`` or equals ``parent``. Neither
    path needs to refer to an actual item on the drive. This function is case-sensitive.

    :param path: Item path.
    :param parent: Parent path.
    :param case_sensitive: Whether to do case-sensitive checks.
    :returns: ``True`` if ``path`` semantically lies inside ``parent`` or
        ``path == parent``.
    """
    return is_child(path, parent, case_sensitive) or path == parent


# ==== case sensitivity and normalization ==============================================


def normalize_case(string: str) -> str:
    """
    Converts a string to lower case. Todo: Follow Python 2.5 / Dropbox conventions.

    :param string: Original string.
    :returns: Lowercase string.
    """
    return string.lower()


def normalize_unicode(string: str) -> str:
    """
    Normalizes a string to replace all decomposed unicode characters with their single
    character equivalents.

    :param string: Original string.
    :returns: Normalized string.
    """
    return unicodedata.normalize("NFC", string)


def normalize(path: str | bytes) -> str:
    """
    Replicates the path normalization performed by Dropbox servers. This typically only
    involves converting the path to lower case, with a few (undocumented) exceptions:

    * Unicode normalization: decomposed characters are converted to composed characters.
    * Lower casing of non-ascii characters: Dropbox uses the Python 2.5 behavior for
      conversion to lower case. This means that some cyrillic characters are incorrectly
      lower-cased. For example:
      "Ꙋ".lower() -> "Ꙋ" instead of "ꙋ"
      "ΣΣΣ".lower() -> "σσσ" instead of "σσς"
    * Trailing spaces are stripped from folder names. We do not perform this
      normalization here because the Dropbox API will raise sync errors for such names
      anyways.

    Note that calling :func:`normalize` on an already normalized path will return the
    unmodified input.

    Todo: Follow Python 2.5 / Dropbox conventions instead of Python 3 conventions.

    :param path: Original path.
    :returns: Normalized path.
    """
    return normalize_case(normalize_unicode(os.fsdecode(path)))


def is_fs_case_sensitive(path: str) -> bool:
    """
    Checks if ``path`` lies on a partition with a case-sensitive file system.

    :param path: Path to check.
    :returns: Whether ``path`` lies on a partition with a case-sensitive file system.
    """
    if platform.system() == "Darwin":
        try:
            sensitive = os.pathconf(path, _DARWIN_PC_CASE_SENSITIVE)
        except OSError as exc:
            if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
                raise
        else:
            if sensitive != -1:
                return bool(sensitive)

    if path == osp.pathsep:
        raise ValueError(f"Cannot check '{osp.pathsep}'")

    if path.islower():
        check_path = path.upper()
    else:
        check_path = path.lower()

    if exists(path) and not exists(check_path):
        return True
    else:
        return not osp.samefile(path, check_path)


def get_existing_equivalent_paths(
    path: str,
    root: str = osp.sep,
    norm_func: Callable[[str], str] = normalize,
) -> list[str]:
    """
    Given a "normalized" path using an injective (one-directional) normalization
    function, this method returns a list of matching un-normalized local paths. If no
    such local paths exist, list will be empty.

    :Example:

        Assume the normalization function is ``str.lower()``. If a root directory
        contains two folders "/parent/subfolder/child" and "/parent/Subfolder/child",
        two matches will be returned for "path = /parent/subfolder/child/file.txt".

    :param path: Normalized path relative to ``root``.
    :param root: Parent directory to search in. There are significant performance
        improvements if a root directory with a small tree is given.
    :param norm_func: Normalization function to use. Defaults to :func:`normalize`.
    :returns: List of existing paths for which `normalized(local_path) == normalized(path)`.
    """
    path = path.lstrip(osp.sep)

    if path == "":
        return [root]

    components = _path_components(path)
    n_components_root = len(_path_components(root))

    potential_candidates = {-1: [root]}

    for dirpath, dirs, files in os.walk(root):
        n_components_current_root = len(_path_components(dirpath))
        depth = n_components_current_root - n_components_root

        all_dirs = dirs.copy()
        all_files = files.copy()

        dirs.clear()
        files.clear()

        # If current path is too deep to be match, skip it.
        if depth >= len(components):
            continue

        component_normalized = norm_func(components[depth])

        for dirname in all_dirs:
            if norm_func(dirname) == component_normalized:
                dirs.append(dirname)

        # Only check files if we are at the end of the path.
        if depth + 1 == len(components):
            for filename in all_files:
                if norm_func(filename) == component_normalized:
                    files.append(filename)

        new_candidates = [osp.join(dirpath, name) for name in itertools.chain(dirs, files)]

        if new_candidates:
            potential_candidates[depth] = (
                potential_candidates.get(depth, []) + new_candidates
            )

    i_max = max(potential_candidates.keys())

    if i_max + 1 == len(components):
        return potential_candidates[i_max]
    return []


def _macos_get_canonically_cased_path(path: str) -> str:
    # Use fcntl F_GETPATH on an O_NOFOLLOW fd so both regular files and directories
    # resolve directly without falling back to a directory walk.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        fs_path = fcntl.fcntl(fd, F_GETPATH, b"\x00" * 1024)
    finally:
        os.close(fd)
    return os.fsdecode(fs_path.strip(b"\x00"))


def to_existing_unnormalized_path(
    path: str, root: str = osp.sep, norm_func: Callable[[str], str] = normalize
) -> str:
    """
    Returns a cased version of the given path if corresponding nodes (with arbitrary
    casing) exist in the given root directory. If multiple matches are found, only one
    is returned.

    This is similar to :func:`get_existing_equivalent_paths` but returns only the first
    candidate or raises a :class:`FileNotFoundError` if no candidates can be found.

    If the file system is not case-sensitive but case-preserving, this function
    effectively returns the "displayed" version of a path, as used for example in file
    managers.

    On macOS, we use fcntl F_GETPATH for a more efficient implementation.

    :param path: Original path relative to ``root``.
    :param root: Parent directory to search in. There are significant performance
        improvements if a root directory with a small tree is given.
    :param norm_func: Normalization function to use. Defaults to :func:`normalize`.
    :returns: Absolute and cased version of given path.
    :raises FileNotFoundError: if ``path`` does not exist in root ``root`` or ``root``
        itself does not exist.
    """
    if platform.system() == "Darwin" and norm_func is normalize:
        rel_path = path.lstrip(osp.sep)
        full_path = osp.join(root, rel_path) if rel_path else root
        try:
            return _macos_get_canonically_cased_path(full_path)
        except OSError:
            # An exact spelling can be missing on a case-sensitive macOS volume.
            pass

    candidates = get_existing_equivalent_paths(path, root, norm_func)

    if len(candidates) == 0:
        raise FileNotFoundError(f'No matches with different casing found in "{root}"')
    rel_path = path.lstrip(osp.sep)
    exact_norm = osp.normpath(osp.join(root, rel_path) if rel_path else root)
    for cand in candidates:
        if osp.normpath(cand) == exact_norm:
            return cand
    return sorted(candidates)[0]


def normalized_path_exists(path: str, root: str = osp.sep) -> bool:
    """
    Checks if a ``path`` exists in given ``root`` directory, similar to
    ``os.path.exists`` but case-insensitive. Normalisation is performed as by Dropbox
    servers (lower case and unicode normalisation).

    :param path: Path relative to ``root``.
    :param root: Directory where we will look for ``path``. There are significant
        performance improvements if a root directory with a small tree is given.
    :returns: Whether an arbitrarily cased version of ``path`` exists.
    """
    candidates = get_existing_equivalent_paths(path, root)

    for c in candidates:
        if exists(c):
            return True

    return False


def generate_cc_name(path: str, suffix: str) -> str:
    """
    Generates a path for a conflicting copy of ``path``. The file name is created by
    inserting the given ``suffix`` between the filename and the extension. For example,
    for ``suffix = "conflicting copy"``:

        "my_file.txt" -> "my_file (conflicting copy).txt"

    If a file with the resulting path already exists (case-insensitive!), we
    additionally append an integer number, for instance:

        "my_file.txt" -> "my_file (conflicting copy 1).txt"

    :param path: Original path name.
    :param suffix: Suffix to use.
    :returns: New path.
    """
    dirname, basename = osp.split(path)
    filename, ext = osp.splitext(basename)

    i = 0
    cc_candidate = f"{filename} ({suffix}){ext}"

    while normalized_path_exists(cc_candidate, dirname):
        i += 1
        cc_candidate = f"{filename} ({suffix} {i}){ext}"

    return osp.join(dirname, cc_candidate)


# ==== higher level file operations ====================================================


def delete(
    path: str, force_case_sensitive: bool = False, raise_error: bool = False
) -> OSError | None:
    """
    Deletes a file or folder at ``path``. Symlinks will not be followed.

    :param path: Path of item to delete.
    :param force_case_sensitive: Whether to perform the deletion only if the item
        appears with the same casing as provided in `path`. This can be used on
        case-insensitive but preserving file systems to ensure that the intended item is
        deleted.
    :param raise_error: Whether to raise errors or return them.
    :returns: Any caught exception during the deletion.
    """
    err: OSError | None = None

    if force_case_sensitive:
        try:
            existing_path = to_existing_unnormalized_path(path)
        except OSError as e:
            if raise_error:
                raise e
            return e

        if not equal_but_for_unicode_norm(path, existing_path):
            err = FileNotFoundError(f"No such file '{path}'")
            if raise_error:
                raise err
            else:
                return err

    try:
        shutil.rmtree(path)  # Will raise OSError when it finds a symlink.
    except OSError:
        try:
            os.unlink(path)  # Does not follow symlinks.
        except OSError as e:
            err = e

    if raise_error and err:
        raise err
    else:
        return err


def copy_file_metadata(
    src_path: str,
    dest_path: str,
    *,
    copy_permissions: bool = True,
    copy_xattrs: bool = True,
) -> None:
    """Best-effort copies mode bits and extended attributes from ``src_path`` to ``dest_path``."""
    if copy_permissions:
        try:
            src_mode = os.lstat(src_path).st_mode & 0o777
            follow_symlinks = os.chmod not in os.supports_follow_symlinks
            os.chmod(dest_path, src_mode, follow_symlinks=follow_symlinks)
        except (FileNotFoundError, NotADirectoryError, OSError):
            pass

    if copy_xattrs:
        try:
            src_attrs = xattr.xattr(src_path)
            for key, value in src_attrs.iteritems():
                if key.startswith("user.") or not IS_LINUX:
                    xattr.setxattr(dest_path, key, value)
        except OSError:
            # Fail gracefully if extended attributes are not supported by the system.
            pass


def move(
    src_path: str,
    dest_path: str,
    raise_error: bool = False,
    keep_target_permissions: bool = False,
    keep_target_xattrs: bool = False,
    overwrite: bool = True,
) -> OSError | None:
    """
    Moves a file or folder from ``src_path`` to ``dest_path``. If either the source or
    the destination path no longer exist, this function does nothing. Any other
    exceptions are either raised or returned if ``raise_error`` is False.

    Uses ``os.rename`` internally when ``overwrite=True`` and
    :func:`rename_noreplace` when ``overwrite=False``.

    :param src_path: Path of item to move.
    :param dest_path: Destination path. Any existing file at this path will be replaced
        by the move when ``overwrite=True``. Any existing **empty** folder will be
        replaced if the source is also a folder and ``overwrite=True``.
    :param raise_error: Whether to raise errors or return them.
    :param keep_target_permissions: Whether to preserve the permissions of a file at the
        destination, if any.
    :param keep_target_xattrs: Whether to preserve the extended attributes of a file at
        the destination, if any.
    :param overwrite: Whether to overwrite an existing destination path.
    :returns: Any caught exception during the move.
    """
    err: OSError | None = None

    if keep_target_permissions or keep_target_xattrs:
        copy_file_metadata(
            dest_path,
            src_path,
            copy_permissions=keep_target_permissions,
            copy_xattrs=keep_target_xattrs,
        )

    try:
        if overwrite:
            os.rename(src_path, dest_path)
        else:
            rename_noreplace(src_path, dest_path)
    except FileNotFoundError as exc:
        if raise_error:
            err = exc
    except OSError as exc:
        err = exc

    if raise_error and err:
        raise err
    else:
        return err


def _walk(
    root: str | bytes,
    listdir: Callable[[str], Iterable["os.DirEntry[str]"]] = os.scandir,
    on_error: Callable[[str, OSError], None] | None = None,
    *,
    _is_root: bool = True,
) -> Iterator[tuple[str, os.stat_result]]:
    root_str = os.fsdecode(root)
    try:
        entries = listdir(root_str)
    except OSError as exc:
        if not _is_root and exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.EINVAL):
            return
        if on_error is not None and exc.errno in (errno.EACCES, errno.EPERM):
            err_path = (
                os.fsdecode(exc.filename)
                if getattr(exc, "filename", None)
                else root_str
            )
            on_error(err_path, exc)
            return
        raise

    ctx: contextlib.AbstractContextManager[Iterable["os.DirEntry[str]"]] = (
        entries  # type: ignore[assignment]
        if hasattr(entries, "__enter__")
        else contextlib.nullcontext(entries)
    )
    with ctx as it:
        iterator = iter(it)
        while True:
            try:
                entry = next(iterator)
            except StopIteration:
                break
            except OSError as exc:
                if not _is_root and exc.errno in (
                    errno.ENOENT,
                    errno.ENOTDIR,
                    errno.EINVAL,
                ):
                    return
                if on_error is not None and exc.errno in (errno.EACCES, errno.EPERM):
                    err_path = (
                        os.fsdecode(exc.filename)
                        if getattr(exc, "filename", None)
                        else root_str
                    )
                    on_error(err_path, exc)
                    return
                raise

            try:
                path = entry.path
                stat = entry.stat(follow_symlinks=False)
            except OSError as exc:
                # Directory or entry may have been deleted between finding it in the
                # directory list of its parent and statting or listing its contents.
                if exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.EINVAL):
                    continue
                if on_error is not None and exc.errno in (errno.EACCES, errno.EPERM):
                    err_path = (
                        os.fsdecode(exc.filename)
                        if getattr(exc, "filename", None)
                        else os.fsdecode(entry.path)
                    )
                    on_error(err_path, exc)
                    continue
                raise

            yield path, stat

            if S_ISDIR(stat.st_mode):
                yield from _walk(entry.path, listdir, on_error=on_error, _is_root=False)


def walk(
    root: str | bytes,
    listdir: Callable[[str], Iterable["os.DirEntry[str]"]] = os.scandir,
    on_error: Callable[[str, OSError], None] | None = None,
) -> Iterator[tuple[str, os.stat_result]]:
    """
    Iterates recursively over the content of a folder.

    :param root: Root folder to walk.
    :param listdir: Function to call to get the folder content.
    :param on_error: Optional callback invoked with ``(path, exc)`` on permission
        errors (``EACCES``/``EPERM``). Returning normally skips the unreadable entry
        or subtree; raising propagates the error.
    :returns: Iterator over (path, stat) results.
    """
    yield from _walk(root, listdir, on_error=on_error, _is_root=True)


# ==== miscellaneous utilities =========================================================


def content_hash_with_stat(
    local_path: str, chunk_size: int = 65536
) -> tuple[str | None, os.stat_result | None]:
    """
    Computes content hash of a local file and returns the associated ``os.stat_result``.

    Uses ``O_NOFOLLOW | O_NONBLOCK`` and validates the opened descriptor with
    ``os.fstat()`` so TOCTOU replacement with a FIFO, socket, or device node never
    blocks or reads a special file.
    """
    hasher = DropboxContentHasher()

    try:
        st = os.lstat(local_path)

        if S_ISDIR(st.st_mode):
            return "folder", st

        if S_ISLNK(st.st_mode):
            hasher.update(b"")  # use empty file for symlinks
            return str(hasher.hexdigest()), st

        if not S_ISREG(st.st_mode):
            # Skip non-regular filesystem special files (sockets, FIFOs, device nodes).
            return None, None

        try:
            with open(local_path, "rb", opener=opener_no_symlink) as f:
                fd_st = os.fstat(f.fileno())
                if S_ISDIR(fd_st.st_mode):
                    return "folder", fd_st
                if not S_ISREG(fd_st.st_mode):
                    return None, None
                while True:
                    chunk = f.read(chunk_size)
                    if len(chunk) == 0:
                        break
                    hasher.update(chunk)
                fd_st_after = os.fstat(f.fileno())
                if (
                    fd_st.st_dev,
                    fd_st.st_ino,
                    fd_st.st_size,
                    fd_st.st_mtime_ns,
                    fd_st.st_ctime_ns,
                ) != (
                    fd_st_after.st_dev,
                    fd_st_after.st_ino,
                    fd_st_after.st_size,
                    fd_st_after.st_mtime_ns,
                    fd_st_after.st_ctime_ns,
                ):
                    # File metadata/contents mutated mid-hash; reject torn hash.
                    return None, None
                st = fd_st_after

        except IsADirectoryError:
            return "folder", st

        except OSError as exc:
            if exc.errno == errno.ELOOP:
                hasher.update(b"")  # use empty file for symlinks
            elif exc.errno == errno.ENXIO:
                # Special device / UNIX domain socket swapped in between lstat and open.
                return None, None
            else:
                raise exc

        return str(hasher.hexdigest()), st

    except FileNotFoundError:
        return None, None
    except NotADirectoryError:
        # a parent directory in the path refers to a file instead of a folder
        return None, None
    finally:
        del hasher


def content_hash(
    local_path: str, chunk_size: int = 65536
) -> tuple[str | None, float | None]:
    """
    Computes content hash of a local file.

    :param local_path: Absolute path on local drive.
    :param chunk_size: Size of chunks to hash in bytes.
    :returns: Content hash to compare with Dropbox's content hash and mtime just before
        the hash was computed.
    """
    hash_str, st = content_hash_with_stat(local_path, chunk_size=chunk_size)
    return hash_str, (st.st_mtime if st is not None else None)


def fs_max_lengths_for_path(path: str = "/") -> tuple[int, int]:
    """
    Return the maximum length of file names and paths allowed on a file system.

    :param path: Path to check. This can be specified because different paths may be
        residing on different file systems. If the given path does not exist, the first
        existing parent directory in the tree be taken.
    :returns: Tuple giving the maximum file name and total path lengths.
    """
    path = osp.abspath(path)
    dirname = osp.dirname(path)

    while True:
        try:
            max_char_path = os.pathconf(dirname, "PC_PATH_MAX")
            max_char_name = os.pathconf(dirname, "PC_NAME_MAX")
            return max_char_path, max_char_name
        except (FileNotFoundError, NotADirectoryError):
            dirname = osp.dirname(dirname)
        except ValueError:
            raise RuntimeError("Cannot get file length limits.")
        except OSError as exc:
            if exc.errno == errno.EINVAL:
                raise RuntimeError("Cannot get file length limits.")
            else:
                dirname = "/"


# ==== symlink-proof os methods ========================================================


def opener_no_symlink(path: _AnyPath, flags: int) -> int:
    """
    Opener that does not follow symlinks and avoids blocking on FIFOs. Uses
    :meth:`os.open` under the hood.

    :param path: Path to open.
    :param flags: Flags passed to :meth:`os.open`. O_NOFOLLOW and O_NONBLOCK will be added.
    :return: Open file descriptor.
    """
    flags |= os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0)
    return os.open(path, flags=flags)


def is_supported_item_mode(mode: int) -> bool:
    """
    Returns whether a stat ``st_mode`` represents a syncable filesystem item
    (regular file, directory, or symlink), excluding sockets, FIFOs, and device nodes.
    """
    return S_ISREG(mode) or S_ISDIR(mode) or S_ISLNK(mode)


def exists(path: _AnyPath) -> bool:
    """Returns whether an item exists at the path. Returns True for symlinks."""
    try:
        os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return False
    else:
        return True


def isfile(path: _AnyPath) -> bool:
    """Returns whether a file exists at the path. Returns True for symlinks."""
    try:
        stat = os.lstat(path)
        return not S_ISDIR(stat.st_mode)
    except (FileNotFoundError, NotADirectoryError):
        return False


def isdir(path: _AnyPath) -> bool:
    """Returns whether a folder exists at the path. Returns False for symlinks."""
    try:
        stat = os.lstat(path)
        return S_ISDIR(stat.st_mode)
    except (FileNotFoundError, NotADirectoryError):
        return False


def getsize(path: _AnyPath) -> int:
    """Returns the size. Returns False for symlinks."""
    return os.lstat(path).st_size


def equal_but_for_unicode_norm(s0: str, s1: str) -> bool:
    return normalize_unicode(s0) == normalize_unicode(s1)


def get_symlink_target(local_path: str) -> str | None:
    """
    Returns the symlink target of a file.

    :param local_path: Absolute path on local drive.
    :returns: Symlink target of local file. None if the local path does not refer to
        a symlink or does not exist.
    """
    try:
        return os.readlink(local_path)
    except (FileNotFoundError, NotADirectoryError):
        return None
    except OSError as err:
        if err.errno == errno.EINVAL:
            # File is not a symlink.
            return None

        if err.errno == errno.ENAMETOOLONG:
            # Path cannot exist on this filesystem.
            return None

        raise err


_LIBC: ctypes.CDLL | None = None
if IS_LINUX:
    try:
        _LIBC = ctypes.CDLL("libc.so.6", use_errno=True)
    except OSError:
        _LIBC = None
elif IS_MACOS:
    try:
        _LIBC = ctypes.CDLL("libSystem.B.dylib", use_errno=True)
    except OSError:
        _LIBC = None

_AT_FDCWD = -100
_AT_SYMLINK_NOFOLLOW = 0x100
_RENAME_NOREPLACE = 1
_RENAME_EXCL = 0x00000004
_STATX_BTIME = 0x00000800
_FS_IOC_GETVERSION = (
    0x80087601 if struct.calcsize("L") == 8 else 0x80047601
)


class _StatxTimestamp(ctypes.Structure):
    _fields_ = [
        ("tv_sec", ctypes.c_int64),
        ("tv_nsec", ctypes.c_uint32),
        ("__reserved", ctypes.c_int32),
    ]


class _StatxBuf(ctypes.Structure):
    _fields_ = [
        ("stx_mask", ctypes.c_uint32),
        ("stx_blksize", ctypes.c_uint32),
        ("stx_attributes", ctypes.c_uint64),
        ("stx_nlink", ctypes.c_uint32),
        ("stx_uid", ctypes.c_uint32),
        ("stx_gid", ctypes.c_uint32),
        ("stx_mode", ctypes.c_uint16),
        ("__spare0", ctypes.c_uint16),
        ("stx_ino", ctypes.c_uint64),
        ("stx_size", ctypes.c_uint64),
        ("stx_blocks", ctypes.c_uint64),
        ("stx_attributes_mask", ctypes.c_uint64),
        ("stx_atime", _StatxTimestamp),
        ("stx_btime", _StatxTimestamp),
        ("stx_ctime", _StatxTimestamp),
        ("stx_mtime", _StatxTimestamp),
        ("stx_rdev_major", ctypes.c_uint32),
        ("stx_rdev_minor", ctypes.c_uint32),
        ("stx_dev_major", ctypes.c_uint32),
        ("stx_dev_minor", ctypes.c_uint32),
        ("stx_mnt_id", ctypes.c_uint64),
        ("stx_dio_mem_align", ctypes.c_uint32),
        ("stx_dio_offset_align", ctypes.c_uint32),
        ("__spare3", ctypes.c_uint64 * 12),
    ]


def rename_noreplace(src: str, dst: str) -> None:
    """
    Atomically renames ``src`` to ``dst`` without ever overwriting an existing
    destination file, symlink, or (empty or non-empty) directory.

    Uses Linux ``renameat2(..., RENAME_NOREPLACE)`` or macOS
    ``renamex_np(..., RENAME_EXCL)`` when available. When neither kernel
    primitive is available, uses atomic ``os.link`` + ``os.unlink`` for
    non-directories and atomic ``os.mkdir(dst, 0o700)`` slot reservation before
    ``os.rename`` for directories so an existing destination is never clobbered.
    """
    if _LIBC is not None and hasattr(_LIBC, "renameat2"):
        ctypes.set_errno(0)
        rc = _LIBC.renameat2(
            _AT_FDCWD,
            os.fsencode(src),
            _AT_FDCWD,
            os.fsencode(dst),
            _RENAME_NOREPLACE,
        )
        if rc == 0:
            return
        err = ctypes.get_errno()
        if err not in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP):
            raise OSError(err, os.strerror(err), src, None, dst)

    if _LIBC is not None and hasattr(_LIBC, "renamex_np"):
        ctypes.set_errno(0)
        rc = _LIBC.renamex_np(
            os.fsencode(src),
            os.fsencode(dst),
            _RENAME_EXCL,
        )
        if rc == 0:
            return
        err = ctypes.get_errno()
        if err not in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP):
            raise OSError(err, os.strerror(err), src, None, dst)

    src_st = os.lstat(src)
    if not S_ISDIR(src_st.st_mode):
        try:
            os.link(src, dst, follow_symlinks=False)
        except OSError as link_err:
            if link_err.errno in (errno.EPERM, errno.EOPNOTSUPP, errno.ENOSYS):
                raise OSError(
                    link_err.errno,
                    f"Cannot atomically rename without overwrite: {link_err.strerror}",
                    src,
                    None,
                    dst,
                ) from link_err
            raise
        try:
            dst_st: os.stat_result | None = os.lstat(dst)
        except FileNotFoundError:
            dst_st = None
        linked_id = (
            (dst_st.st_dev, dst_st.st_ino)
            if dst_st is not None
            else (src_st.st_dev, src_st.st_ino)
        )
        # Detach src via a unique private sibling rename BEFORE unlinking so a
        # concurrent replacement arriving at src after os.link is NEVER deleted.
        tmp_rm = osp.join(
            osp.dirname(src) or ".",
            f".maestral.excl.{uuid.uuid4().hex}",
        )
        try:
            os.rename(src, tmp_rm)
        except FileNotFoundError:
            return
        try:
            tmp_st = os.lstat(tmp_rm)
            if (tmp_st.st_dev, tmp_st.st_ino) == linked_id:
                os.unlink(tmp_rm)
            elif S_ISDIR(tmp_st.st_mode):
                # Replacement at src is a directory: restore without overwriting.
                try:
                    os.mkdir(src, 0o700)
                    os.rename(tmp_rm, src)
                except OSError:
                    for attempt in range(8):
                        suffix = (
                            "conflicted copy"
                            if attempt < 4
                            else f"conflicted copy {uuid.uuid4().hex[:8]}"
                        )
                        backup = generate_cc_name(src, suffix=suffix)
                        try:
                            os.mkdir(backup, 0o700)
                            os.rename(tmp_rm, backup)
                            break
                        except FileExistsError:
                            continue
                        except OSError:
                            break
            else:
                # Replacement at src is a different file/symlink: restore atomically
                # without overwriting any third concurrent write.
                try:
                    os.link(tmp_rm, src, follow_symlinks=False)
                    os.unlink(tmp_rm)
                except FileExistsError:
                    for attempt in range(8):
                        suffix = (
                            "conflicted copy"
                            if attempt < 4
                            else f"conflicted copy {uuid.uuid4().hex[:8]}"
                        )
                        backup = generate_cc_name(src, suffix=suffix)
                        try:
                            os.link(tmp_rm, backup, follow_symlinks=False)
                            os.unlink(tmp_rm)
                            break
                        except FileExistsError:
                            continue
                        except OSError:
                            break
                except OSError:
                    pass
        except FileNotFoundError:
            pass
        return

    # Directory fallback: atomically claim dst via mkdir(0o700) so any existing
    # file, symlink, empty dir, or non-empty dir fails atomically with EEXIST.
    os.mkdir(dst, 0o700)
    claimed_st = os.lstat(dst)
    claimed_id = get_inode_identity(dst, claimed_st)
    try:
        cur_st = os.lstat(dst)
        if not S_ISDIR(cur_st.st_mode) or not inode_identity_matches(
            claimed_id, get_inode_identity(dst, cur_st)
        ):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), dst)
        os.rename(src, dst)
    except OSError as rename_err:
        try:
            post_st = os.lstat(dst)
            if S_ISDIR(post_st.st_mode) and inode_identity_matches(
                claimed_id, get_inode_identity(dst, post_st)
            ):
                os.rmdir(dst)
        except OSError:
            pass
        if rename_err.errno in (errno.ENOTEMPTY, errno.EEXIST):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), dst) from rename_err
        raise


def get_inode_identity(
    path: str, st: os.stat_result | None = None
) -> list[int | None]:
    """
    Returns an immutable-as-possible kernel identity tuple
    ``[st_dev, st_ino, generation, btime_ns]`` for ``path``.

    - ``generation`` uses Linux ``FS_IOC_GETVERSION`` (changes on ext4/xfs/btrfs
      even when an inode number is immediately recycled in the same tick).
    - ``btime_ns`` uses Linux ``statx(STATX_BTIME)`` (works even on ``0000``
      directories) or BSD/macOS ``st_birthtime``.
    """
    if st is None:
        st = os.lstat(path)

    gen: int | None = None
    btime_ns: int | None = None

    if IS_LINUX and not S_ISLNK(st.st_mode):
        try:
            fd = os.open(
                path,
                os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0),
            )
        except OSError:
            fd = -1
        if fd >= 0:
            try:
                raw = fcntl.ioctl(
                    fd, _FS_IOC_GETVERSION, b"\x00" * struct.calcsize("L")
                )
                gen = int(struct.unpack("L", raw)[0])
            except OSError:
                pass
            finally:
                try:
                    os.close(fd)
                except OSError:
                    pass

    if _LIBC is not None and hasattr(_LIBC, "statx"):
        buf = _StatxBuf()
        rc = _LIBC.statx(
            _AT_FDCWD,
            os.fsencode(path),
            _AT_SYMLINK_NOFOLLOW,
            _STATX_BTIME,
            ctypes.byref(buf),
        )
        if rc == 0 and (buf.stx_mask & _STATX_BTIME):
            btime_ns = int(buf.stx_btime.tv_sec) * 1_000_000_000 + int(
                buf.stx_btime.tv_nsec
            )
    elif hasattr(st, "st_birthtime"):
        btime_ns = int(round(getattr(st, "st_birthtime") * 1_000_000_000))

    return [st.st_dev, st.st_ino, gen, btime_ns]


def inode_identity_matches(
    expected: Sequence[int | None], actual: Sequence[int | None]
) -> bool:
    """
    Compares two ``[dev, ino, gen, btime_ns]`` identities cleanly.

    Fails closed if ``expected`` recorded a kernel generation or birth time that
    can no longer be read in ``actual``.
    """
    if len(expected) < 2 or len(actual) < 2:
        return False
    if expected[0] != actual[0] or expected[1] != actual[1]:
        return False
    if len(expected) >= 3 and expected[2] is not None:
        if len(actual) < 3 or actual[2] is None or expected[2] != actual[2]:
            return False
    if len(expected) >= 4 and expected[3] is not None:
        if len(actual) < 4 or actual[3] is None or expected[3] != actual[3]:
            return False
    return True
