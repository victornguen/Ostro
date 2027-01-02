"""Finds the files of a DAG directory, scans each one, and records the ones that yield no DAG."""

import os
import re
from fnmatch import fnmatchcase
from pathlib import Path

from .classify import makes_tasks
from .mentions import needs_named
from .model import (
    UNKNOWN_DAG_ID,
    Dag,
    FileResult,
    FileStatus,
    Mention,
    OtherFile,
    Severity,
    TreeScan,
)
from .project import Project
from .walk import scan_file

SKIPPED_NAMES = {"__pycache__", "node_modules"}
TASKS_WITHOUT_DAG = "makes tasks, and no DAG was found for them"
IGNORE_FILE = ".airflowignore"
PLAIN_NAME = re.compile(r"[\w./ -]*")  # a line that is no pattern reads as a name, not as a regexp


def _is_skipped(part: str) -> bool:
    return part.startswith(".") or part in SKIPPED_NAMES


def _candidate_files(root: Path) -> list[Path]:
    """Every file under `root` that is not in, or named like, a hidden or cache directory.

    A linked folder is followed, each folder once, as Airflow does.
    """
    found: list[Path] = []
    seen = {root}
    for folder, folders, files in os.walk(root, followlinks=True):
        here = Path(folder)
        entered = []
        for name in sorted(folders):
            real = (here / name).resolve()
            # A link into the tree leads to a folder that is found by itself; one that leads to a
            # folder above it would walk in a circle.
            inside = real.is_relative_to(root) and (here / name).is_symlink()
            if inside and not any(map(_is_skipped, real.relative_to(root).parts)):
                continue
            if _is_skipped(name) or real in seen or root.is_relative_to(real):
                continue
            seen.add(real)
            entered.append(name)
        folders[:] = entered
        found += [here / name for name in files if not _is_skipped(name)]
    return sorted(path for path in found if path.is_file())


def _ignores(line: str, relative: str) -> bool:
    """Whether a line of an .airflowignore means a file: as a glob, or as a regular expression.

    Which of the two it is, a setting of Airflow says that the tree does not hold.
    """
    parts = relative.split("/")
    above = ["/".join(parts[: i + 1]) for i in range(len(parts))]
    named = above if "/" in line.rstrip("/") else parts
    if any(fnmatchcase(name, line.strip("/").replace("**/", "*")) for name in named):
        return True
    try:
        return not PLAIN_NAME.fullmatch(line) and re.search(line, relative) is not None
    except re.error:
        return False


def _ignored(root: Path, path: Path, lines: dict[Path, list[str]]) -> bool:
    ignored = False
    for folder in [p for p in reversed(path.parents) if p.is_relative_to(root)]:
        if folder not in lines:
            file = folder / IGNORE_FILE
            text = file.read_text(encoding="utf-8", errors="replace") if file.is_file() else ""
            written = (line.partition("#")[0].strip() for line in text.splitlines())
            lines[folder] = [line for line in written if line]
        for line in lines[folder]:
            if _ignores(line.removeprefix("!"), path.relative_to(folder).as_posix()):
                ignored = not line.startswith("!")
    return ignored


def looks_like_dag_file(source: bytes) -> bool:
    """Airflow's safe mode only reads files that mention both words, so this copies it exactly."""
    lowered = source.lower()
    return b"airflow" in lowered and b"dag" in lowered


def _file_without_dags(
    project: Project, path: Path, result: FileResult, *, helper: bool
) -> OtherFile:
    """`unknown` when the file may define DAGs, or makes tasks that no DAG was found for.

    What a `helper` does counts for the DAGs of the files that import it.
    """
    file = project.load(path).file
    doubts = sorted(
        (
            reason
            for reason in result.file_reasons
            if reason.severity in (Severity.UNKNOWN, Severity.BLOCKED)
        ),
        key=lambda reason: (reason.line, reason.message),  # the set has no order of its own
    )
    if result.loose_tasks or (not helper and makes_tasks(project.load(path).tree)):
        return OtherFile(file, FileStatus.UNKNOWN, TASKS_WITHOUT_DAG)
    if doubts and not helper and looks_like_dag_file(path.read_bytes()):
        return OtherFile(file, FileStatus.UNKNOWN, f"line {doubts[0].line}: {doubts[0].message}")
    return OtherFile(file, FileStatus.NO_DAG, "defines no DAG")


def _add(dags: list[Dag], placed: dict[tuple[str, int, str], int], found: list[Dag]) -> None:
    """A file that imports from a DAG file finds its DAGs again: keep the ones of that file."""
    for dag in found:
        key = (dag.file, dag.line, dag.dag_id)
        if dag.dag_id == UNKNOWN_DAG_ID or key not in placed:
            placed[key] = len(dags)
            dags.append(dag)
        elif dag.entry == dag.file:
            dags[placed[key]] = dag


def _count_mentions(project: Project, path: Path, scan: TreeScan) -> None:
    """Kept apart from the walk, so that what goes wrong there takes nothing from this count."""
    file = path.relative_to(project.root).as_posix()
    try:
        for need, support in needs_named(project.load(path).tree).items():
            scan.mentions.setdefault(need, Mention(support, [])).files.append(file)
    except (SyntaxError, ValueError, RecursionError) as error:
        scan.uncounted.append(OtherFile(file, FileStatus.UNKNOWN, _unparsed(error)))
    except Exception as error:  # noqa: BLE001 -- one file must never cost the whole report
        scan.uncounted.append(OtherFile(file, FileStatus.UNKNOWN, _failed(error)))


def _unparsed(error: Exception) -> str:
    return f"cannot be parsed: {error}"


def _failed(error: Exception) -> str:
    """Only the kind of the failure: its message can hold text of the file."""
    return f"the analyzer failed on this file: {type(error).__name__}"


def scan_tree(root: Path | str) -> TreeScan:
    root = Path(root).resolve()
    project = Project(root)
    scan = TreeScan(dags=[], other_files=[], mentions={}, uncounted=[])
    placed: dict[tuple[str, int, str], int] = {}  # where each DAG with a known id is in the list
    ignoring: dict[Path, list[str]] = {}  # the lines of the .airflowignore of each folder
    helpers: set[Path] = set()
    without: list[tuple[Path, FileResult]] = []
    for path in _candidate_files(root):
        file = path.relative_to(root).as_posix()
        if path.suffix == ".zip":
            packed = OtherFile(file, FileStatus.UNKNOWN, "packaged DAGs are not opened")
            scan.other_files.append(packed)
            scan.uncounted.append(packed)
        if path.suffix != ".py":
            continue
        _count_mentions(project, path, scan)
        if _ignored(root, path, ignoring):
            why = f"named by an {IGNORE_FILE}"
            scan.other_files.append(OtherFile(file, FileStatus.IGNORED, why))
            continue
        try:
            result = scan_file(project, path)
        except (SyntaxError, ValueError, RecursionError) as error:
            scan.other_files.append(OtherFile(file, FileStatus.UNKNOWN, _unparsed(error)))
            continue
        except Exception as error:  # noqa: BLE001 -- one file must never cost the whole report
            scan.other_files.append(OtherFile(file, FileStatus.UNKNOWN, _failed(error)))
            continue
        _add(scan.dags, placed, result.dags)
        if result.dags:
            helpers |= result.modules
        else:
            without.append((path, result))
    # Only now is it known which files the ones with DAGs import.
    scan.other_files += [
        _file_without_dags(project, path, result, helper=path in helpers)
        for path, result in without
    ]
    scan.other_files.sort(key=lambda other: other.file)
    return scan
