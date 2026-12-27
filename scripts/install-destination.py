#!/usr/bin/env python3
"""Descriptor-anchored install/uninstall for Movie Grader.

The threat model is an elevated installer facing an attacker able to alter the
prefix or its descendants.  Existing prefix components are opened from / by
stable directory descriptors with O_DIRECTORY | O_NOFOLLOW; every later mkdir,
open, rename, and unlink is relative to one of those descriptors.  This does not
protect against an attacker with privileges to alter opened directory inodes,
but it prevents symlink redirection and pathname re-resolution races at the
prefix, parent, and leaf boundaries.
"""

import errno
import os
import secrets
import stat
import sys

DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW
NOFOLLOW = os.O_NOFOLLOW
REMOVE_PATHS = (
    "bin/movie-grader",
    "share/applications/movie-grader.desktop",
    "share/icons/hicolor/scalable/apps/movie-grader.svg",
)


class SafeInstallError(Exception):
    pass


def open_directory_at(parent_fd, name, create=False):
    try:
        return os.open(name, DIR_FLAGS, dir_fd=parent_fd)
    except FileNotFoundError:
        if not create:
            raise
        try:
            os.mkdir(name, 0o755, dir_fd=parent_fd)
        except FileExistsError:
            pass
        return os.open(name, DIR_FLAGS, dir_fd=parent_fd)


def walk_absolute(path, create=False):
    absolute = os.path.abspath(path)
    fd = os.open("/", DIR_FLAGS)
    try:
        for component in absolute.split(os.sep):
            if not component or component == ".":
                continue
            next_fd = open_directory_at(fd, component, create)
            os.close(fd)
            fd = next_fd
        return fd
    except BaseException:
        os.close(fd)
        raise


def destination_parts(relative):
    if not relative or relative.startswith("/"):
        raise SafeInstallError("destination path must be relative")
    components = relative.split("/")
    if any(part in ("", ".", "..") for part in components):
        raise SafeInstallError(f"unsafe destination path: {relative!r}")
    return components


def open_destination_parent(prefix_fd, parts, create):
    fd = os.dup(prefix_fd)
    try:
        for component in parts[:-1]:
            next_fd = open_directory_at(fd, component, create)
            os.close(fd)
            fd = next_fd
        return fd, parts[-1]
    except BaseException:
        os.close(fd)
        raise


def open_source(path, expected_uid=None, require_executable=False, label="source"):
    if not os.path.isabs(path):
        raise SafeInstallError(f"{label} path is not absolute: {path!r}")
    directory_fd = os.open("/", DIR_FLAGS)
    try:
        parts = destination_parts(path.lstrip("/"))
        for component in parts[:-1]:
            next_fd = os.open(component, DIR_FLAGS, dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = next_fd
        fd = os.open(
            parts[-1],
            os.O_RDONLY | os.O_CLOEXEC | os.O_NONBLOCK | os.O_NOCTTY | NOFOLLOW,
            dir_fd=directory_fd,
        )
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise SafeInstallError(f"{label} is not a regular file: {path}")
            if expected_uid is not None and info.st_uid != expected_uid:
                raise SafeInstallError(
                    f"{label} is owned by uid {info.st_uid}, expected {expected_uid}"
                )
            if require_executable and not (info.st_mode & stat.S_IXUSR):
                raise SafeInstallError(f"{label} is not executable: {path}")
            os.set_blocking(fd, True)
            return fd
        except BaseException:
            os.close(fd)
            raise
    finally:
        os.close(directory_fd)


def reject_nonregular_leaf(parent_fd, leaf):
    try:
        info = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        return
    if not stat.S_ISREG(info.st_mode):
        raise SafeInstallError(f"destination leaf is not a regular file: {leaf}")


def write_destination_file(prefix_fd, relative, mode, writer):
    parts = destination_parts(relative)
    parent_fd, leaf = open_destination_parent(prefix_fd, parts, create=True)
    temporary = None
    target_fd = None
    try:
        reject_nonregular_leaf(parent_fd, leaf)
        for _ in range(100):
            candidate = f".{leaf}.tmp-{secrets.token_hex(8)}"
            try:
                target_fd = os.open(
                    candidate,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | NOFOLLOW,
                    mode,
                    dir_fd=parent_fd,
                )
                temporary = candidate
                break
            except FileExistsError:
                continue
        else:
            raise SafeInstallError(f"cannot allocate temporary file for {relative}")
        writer(target_fd)
        os.fchmod(target_fd, mode)
        os.fsync(target_fd)
        os.close(target_fd)
        target_fd = None
        # A leaf swapped after reject_nonregular_leaf is safely replaced by rename;
        # the outside object is never opened or followed.
        os.replace(temporary, leaf, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        temporary = None
        os.fsync(parent_fd)
    finally:
        if target_fd is not None:
            os.close(target_fd)
        if temporary is not None:
            try:
                os.unlink(temporary, dir_fd=parent_fd)
            except FileNotFoundError:
                pass
        os.close(parent_fd)


def write_fd(target_fd, source_fd):
    while True:
        chunk = os.read(source_fd, 1024 * 1024)
        if not chunk:
            break
        view = memoryview(chunk)
        while view:
            view = view[os.write(target_fd, view):]


def write_bytes(target_fd, data):
    view = memoryview(data)
    while view:
        view = view[os.write(target_fd, view):]


def install_file(prefix_fd, source, relative, mode,
                 expected_uid=None, require_executable=False, label="source"):
    source_fd = open_source(source, expected_uid, require_executable, label)
    try:
        write_destination_file(
            prefix_fd, relative, mode,
            lambda target_fd: write_fd(target_fd, source_fd),
        )
    finally:
        os.close(source_fd)


def install_bytes(prefix_fd, data, relative, mode):
    write_destination_file(
        prefix_fd, relative, mode,
        lambda target_fd: write_bytes(target_fd, data),
    )


def uninstall_file(prefix_fd, relative):
    parts = destination_parts(relative)
    try:
        parent_fd, leaf = open_destination_parent(prefix_fd, parts, create=False)
    except FileNotFoundError:
        return
    try:
        try:
            info = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            return
        if stat.S_ISDIR(info.st_mode):
            raise SafeInstallError(f"uninstall destination is a directory: {relative}")
        os.unlink(leaf, dir_fd=parent_fd)
        os.fsync(parent_fd)
    finally:
        os.close(parent_fd)


def install_package(prefix_fd, binary, icon, expected_uid, executable):
    desktop = (
        "[Desktop Entry]\n"
        "Type=Application\n"
        "Name=Movie Grader\n"
        "Comment=Compare movie and TV ratings from multiple sources\n"
        f'Exec="{executable}"\n'
        "Icon=movie-grader\n"
        "Terminal=false\n"
        "Categories=AudioVideo;Video;\n"
        "Keywords=movies;tv;ratings;imdb;rottentomatoes;metacritic;letterboxd;\n"
        "StartupNotify=false\n"
        "StartupWMClass=movie-grader\n"
    ).encode()
    install_file(
        prefix_fd, binary, "bin/movie-grader", 0o755,
        expected_uid, True, "release binary",
    )
    install_file(
        prefix_fd, icon, "share/icons/hicolor/scalable/apps/movie-grader.svg", 0o644,
        expected_uid, False, "application icon",
    )
    install_bytes(
        prefix_fd, desktop, "share/applications/movie-grader.desktop", 0o644,
    )


def parse_uid(text):
    try:
        uid = int(text, 10)
    except ValueError as error:
        raise SafeInstallError(f"invalid source uid: {text!r}") from error
    if uid < 0:
        raise SafeInstallError(f"invalid source uid: {text!r}")
    return uid


def parse_mode(text):
    try:
        mode = int(text, 8)
    except ValueError as error:
        raise SafeInstallError(f"invalid file mode: {text!r}") from error
    if mode < 0 or mode > 0o7777:
        raise SafeInstallError(f"invalid file mode: {text!r}")
    return mode


def main(argv):
    if len(argv) < 3 or argv[1] not in ("install", "install-package", "uninstall"):
        raise SafeInstallError(
            "usage: install-destination.py install PREFIX SOURCE DEST MODE ... | "
            "install-package PREFIX BINARY ICON UID EXEC | uninstall PREFIX"
        )
    action, prefix = argv[1:3]
    package_args = None
    specs = None
    if action == "install":
        specs = argv[3:]
        if not specs or len(specs) % 3:
            raise SafeInstallError("each install entry requires SOURCE DEST MODE")
    elif action == "install-package":
        if len(argv) != 7:
            raise SafeInstallError(
                "install-package takes PREFIX BINARY ICON UID EXEC"
            )
        package_args = (argv[3], argv[4], parse_uid(argv[5]), argv[6])
    elif len(argv) != 3:
        raise SafeInstallError("uninstall takes exactly one prefix")

    try:
        prefix_fd = walk_absolute(prefix, create=(action != "uninstall"))
    except FileNotFoundError:
        if action == "uninstall":
            return
        raise
    try:
        if action == "install":
            for index in range(0, len(specs), 3):
                install_file(
                    prefix_fd, specs[index], specs[index + 1],
                    parse_mode(specs[index + 2]),
                )
        elif action == "install-package":
            install_package(prefix_fd, *package_args)
        else:
            for relative in REMOVE_PATHS:
                uninstall_file(prefix_fd, relative)
    finally:
        os.close(prefix_fd)


if __name__ == "__main__":
    if not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "O_DIRECTORY"):
        raise SystemExit("safe install requires O_DIRECTORY and O_NOFOLLOW")
    try:
        main(sys.argv)
    except (SafeInstallError, OSError) as error:
        raise SystemExit(f"safe destination operation failed: {error}") from None
