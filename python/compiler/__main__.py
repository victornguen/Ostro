"""Compiles DAG files into graphs.

    python -m compiler BUNDLE [FILE ...] --out DIRECTORY

BUNDLE is the directory that workers get as well, FILE a path inside it; without one, every Python file that mentions
Airflow and DAGs is compiled. For each DAG this writes DIRECTORY/<dag_id>.json and prints a JSON line with its version.
Publish it with `ostro-server put-dag DIRECTORY/<dag_id>.json VERSION`.
"""  # noqa: E501 - this is the text of `--help` as it has always been

import argparse
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import TypedDict

from .build import DEFAULT_TIMEOUT, NO_DAG_FOUND, Dag, Result, canonical, compile_file
from .extract import GapName


class Inputs(TypedDict, total=False):
    """What `--inputs` may hold. Anything else is refused."""

    variables: dict[str, str | None]
    env: dict[str, str]


INPUT_KEYS = {"variables", "env"}


def mentions_dags(path: Path) -> bool:
    """The rule of Airflow's own safe mode."""
    text = path.read_bytes().lower()
    return b"airflow" in text and (b"dag" in text or b"asset" in text)


def default_jobs() -> int:
    """Half of the cores, and at least one. Two cores when the number is not known."""
    return max((os.cpu_count() or 2) // 2, 1)


def start_of_today() -> datetime:
    return datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("bundle", type=Path)
    parser.add_argument("files", nargs="*")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--group", help="worker group; by default the queue of the tasks")
    parser.add_argument(
        "--inputs", type=Path, help='JSON: {"variables": {"name": "value or null"}, "env": {}}'
    )
    parser.add_argument(
        "--allow",
        action="append",
        default=[],
        choices=[gap.value for gap in GapName],
        metavar="NAME",
        help="accept a missing feature",
    )
    parser.add_argument(
        "--now",
        type=datetime.fromisoformat,
        help="for timetables written in Python; default: today",
    )
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    parser.add_argument("--jobs", type=int, default=default_jobs())
    return parser


def read_inputs(parser: argparse.ArgumentParser, path: Path | None) -> Inputs:
    inputs: Inputs = json.loads(path.read_text()) if path else {}
    unknown = inputs.keys() - INPUT_KEYS
    if unknown:
        parser.error(f"unknown inputs: {', '.join(unknown)}")
    return inputs


def find_dag_files(bundle: Path) -> list[str]:
    return sorted(
        str(path.relative_to(bundle)) for path in bundle.rglob("*.py") if mentions_dags(path)
    )


def publish(dag: Dag, file: str, out: Path) -> None:
    """Writes the graph of a DAG and says where, and with which version, on stdout."""
    path = out / f"{dag.dag_id}.json"
    path.write_text(canonical(dag.graph) + "\n")
    line = {"dag_id": dag.dag_id, "version": dag.version, "graph": str(path), "file": file}
    print(json.dumps(line))


def report(result: Result, out: Path, defined_in: dict[str, str]) -> bool:
    """Tells what is wrong with a file and publishes the DAGs of it that are fine.

    True if anything is wrong.
    """
    failed = bool(result.problems)
    for problem in result.problems:
        print(f"{result.file}: {problem}", file=sys.stderr)
    for dag in result.dags:
        if dag.dag_id in defined_in:
            dag.problems.append(f"{defined_in[dag.dag_id]} defines this DAG as well")
        defined_in.setdefault(dag.dag_id, result.file)
        for text in dag.problems + dag.warnings:
            print(f"{result.file}: {dag.dag_id}: {text}", file=sys.stderr)
        if dag.problems:
            failed = True
        else:
            publish(dag, result.file, out)
    return failed


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    now: datetime = args.now or start_of_today()
    if now.tzinfo is None:
        parser.error("--now needs a time zone")
    inputs = read_inputs(parser, args.inputs)
    discovered = not args.files
    files: list[str] = args.files or find_dag_files(args.bundle)
    args.out.mkdir(parents=True, exist_ok=True)

    def compile_one(file: str) -> Result:
        return compile_file(
            args.bundle,
            file,
            now,
            group=args.group,
            variables=inputs.get("variables"),
            env=inputs.get("env"),
            allow=args.allow,
            timeout=args.timeout,
        )

    failed = False
    defined_in: dict[str, str] = {}  # dag_id -> the first file that defines it
    with ThreadPoolExecutor(args.jobs) as pool:
        for result in pool.map(compile_one, files):
            # Airflow imports a file that its safe mode picks as well, finds no DAG and says
            # nothing. A file named on the command line is meant to hold one.
            if discovered and result.problems == [NO_DAG_FOUND]:
                continue
            failed |= report(result, args.out, defined_in)
    sys.exit(failed)


if __name__ == "__main__":
    main()
