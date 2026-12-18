"""Finds the files of a DAG directory, scans each one, and records the ones that yield no DAG."""

from pathlib import Path

from .model import FileResult, FileStatus, OtherFile, Severity, TreeScan
from .project import Project
from .walk import scan_file

SKIPPED_NAMES = {"__pycache__", "node_modules"}


def _is_skipped(part: str) -> bool:
    return part.startswith(".") or part in SKIPPED_NAMES


def _candidate_files(root: Path) -> list[Path]:
    """Every file under `root` that is not in, or named like, a hidden or cache directory."""
    return sorted(
        path
        for path in root.rglob("*")
        if path.is_file() and not any(_is_skipped(part) for part in path.relative_to(root).parts)
    )


def looks_like_dag_file(source: bytes) -> bool:
    """Airflow's safe mode only reads files that mention both words, so this copies it exactly."""
    lowered = source.lower()
    return b"airflow" in lowered and b"dag" in lowered


def _file_without_dags(file: str, path: Path, result: FileResult) -> OtherFile:
    """`unknown` when the file looks like it defines DAGs and something in it could not be read."""
    doubts = sorted(
        (reason for reason in result.file_reasons if reason.severity is Severity.UNKNOWN),
        key=lambda reason: (reason.line, reason.message),  # the set has no order of its own
    )
    if doubts and looks_like_dag_file(path.read_bytes()):
        return OtherFile(file, FileStatus.UNKNOWN, f"line {doubts[0].line}: {doubts[0].message}")
    return OtherFile(file, FileStatus.NO_DAG, "defines no DAG")


def scan_tree(root: Path | str) -> TreeScan:
    root = Path(root).resolve()
    project = Project(root)
    scan = TreeScan(dags=[], other_files=[])
    for path in _candidate_files(root):
        file = path.relative_to(root).as_posix()
        if path.suffix == ".zip":
            scan.other_files.append(
                OtherFile(file, FileStatus.UNKNOWN, "packaged DAGs are not opened")
            )
        if path.suffix != ".py":
            continue
        try:
            result = scan_file(project, path)
        except (SyntaxError, ValueError, RecursionError) as error:
            scan.other_files.append(
                OtherFile(file, FileStatus.UNKNOWN, f"cannot be parsed: {error}")
            )
            continue
        scan.dags += result.dags
        if not result.dags:
            scan.other_files.append(_file_without_dags(file, path, result))
    return scan
