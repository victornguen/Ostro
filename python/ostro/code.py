"""Packs the Python files of a directory into one file, which a task process imports its module
from. The file is named by its digest, so the same files must always give the same bytes."""

import contextlib
import importlib.util
import io
import linecache
import os
import stat
import sys
import zipfile
from pathlib import Path, PurePosixPath
from typing import NoReturn

from .compiler import CompileError

# A worker gets the file whole, in one request to storage.
MOST_FILES = 2000
MOST_BYTES = 8 << 20
# What every worker has loaded before any flow: a module of such a name would never be looked for.
TAKEN = sys.stdlib_module_names | {"ostro"}


def pack(directory: Path) -> tuple[bytes, int]:
    """The zip of the `.py` files under `directory`, and how many other files were left out. Names
    that start with a dot and `__pycache__` are passed over. Raises a CompileError for a tree that
    a worker could not import as it is here."""
    try:
        files, others, problems = _find(directory)
        problems += _unfit(files)
        if len(files) > MOST_FILES:
            problems.append(f"{directory} holds {len(files)} Python files, more than {MOST_FILES}")
        if problems:
            raise CompileError(problems)
        return _zip(directory, files), others
    except (OSError, UnicodeError) as error:  # a name in a zip is UTF-8
        raise CompileError([f"the code cannot be read: {error}"]) from None


def modules(file: Path) -> set[str]:
    """The names a packed file gives at the top level, for `import` to find. `__main__` is not one:
    in every process that is the program itself."""
    with zipfile.ZipFile(file) as archive:
        return {_top(name) for name in archive.namelist()} - {"__main__"}


def remember_lines(file: Path) -> None:
    """Has `inspect` give the text of a function in a packed file as it gives it from the directory.
    By itself it reads such a file as UTF-8 and also ends lines at a page break, which Python does
    not count, and would then give the text of another function."""
    with zipfile.ZipFile(file) as archive:
        for name in archive.namelist():
            data = archive.read(name)
            # What cannot be read is not imported either, and that says why.
            with contextlib.suppress(SyntaxError, UnicodeError):
                text = importlib.util.decode_source(data).removesuffix("\n")
                lines = [f"{line}\n" for line in text.split("\n")]
                # No time of change: `linecache` then never looks for a file on disk.
                linecache.cache[f"{file}/{name}"] = (len(data), None, lines, name)


def _top(file: str) -> str:
    return file.partition("/")[0].removesuffix(".py")


def _find(directory: Path) -> tuple[list[str], int, list[str]]:
    """The Python files as sorted relative paths, the number of others, and the links that are in
    the way: what a link names may be outside, or another file by the time it is read."""
    files: list[str] = []
    links: list[str] = []
    others = 0
    # Without `onerror` a directory that cannot be listed would be left out without a word.
    for path, below, names in os.walk(directory, onerror=_raise):
        below[:] = [name for name in below if not _passed_over(name)]
        here = Path(path)
        links += [_relative(here / name, directory) for name in below if (here / name).is_symlink()]
        for name in names:
            if _passed_over(name):
                continue
            mode = (here / name).lstat().st_mode if name.endswith(".py") else 0
            if stat.S_ISLNK(mode):
                links.append(_relative(here / name, directory))
            elif stat.S_ISREG(mode):
                files.append(_relative(here / name, directory))
            else:
                others += 1
    problems = [f"`{link}` is a link: put what it names in its place" for link in sorted(links)]
    return sorted(files), others, problems


def _raise(error: OSError) -> NoReturn:
    raise error


def _passed_over(name: str) -> bool:
    return name.startswith(".") or name == "__pycache__"


def _relative(path: Path, directory: Path) -> str:
    return path.relative_to(directory).as_posix()


def _unfit(files: list[str]) -> list[str]:
    """Why a worker could import something else than these files."""
    packages = {
        parent.as_posix() for file in files for parent in PurePosixPath(file).parents[:-1]
    } - {file.removesuffix("/__init__.py") for file in files}
    # Python would merge it with a package of that name on the worker, or prefer that one. What is
    # under it is no better, and not worth a line of its own.
    problems = [
        f"`{package}` holds Python files and no `__init__.py`: add one, or move it away"
        for package in sorted(packages)
        if not packages.intersection(map(str, PurePosixPath(package).parents))
    ]
    problems += [
        f"`{name}` is a name of Python's standard library or of this SDK, whose module a worker "
        "would take instead: rename it"
        for name in sorted({_top(file) for file in files} & TAKEN)
    ]
    return problems


def _zip(directory: Path, files: list[str]) -> bytes:
    data = io.BytesIO()
    # Stored: what deflate writes differs between builds of zlib.
    with zipfile.ZipFile(data, "w", zipfile.ZIP_STORED) as archive:
        for name in files:
            # Everything an entry says beside its name and bytes is the same on every machine.
            entry = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
            entry.create_system = 3  # Unix, also where it is packed on another
            entry.external_attr = (stat.S_IFREG | 0o644) << 16
            with (directory / name).open("rb") as file:
                archive.writestr(entry, file.read(MOST_BYTES + 1))
            _check_size(directory, data)
    _check_size(directory, data)  # with the list of entries, which comes last
    return data.getvalue()


def _check_size(directory: Path, data: io.BytesIO) -> None:
    if data.tell() > MOST_BYTES:
        raise CompileError(
            [f"the Python files under {directory} take more than {MOST_BYTES} bytes"]
        )
