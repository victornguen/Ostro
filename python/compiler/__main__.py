"""Compiles DAG files into graphs.

    python -m compiler BUNDLE [FILE ...] --out DIRECTORY

BUNDLE is the directory that workers get as well, FILE a path inside it; without one, every Python file that mentions
Airflow and DAGs is compiled. For each DAG this writes DIRECTORY/<dag_id>.json and prints a JSON line with its version.
Publish it with `ostro-server put-dag DIRECTORY/<dag_id>.json VERSION`.
"""

import argparse
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

from .build import canonical, compile_file


def mentions_dags(path):
    """The rule of Airflow's own safe mode."""
    text = path.read_bytes().lower()
    return b"airflow" in text and (b"dag" in text or b"asset" in text)


def main():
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
        "--allow", action="append", default=[], metavar="NAME", help="accept a missing feature"
    )
    parser.add_argument(
        "--now",
        type=datetime.fromisoformat,
        help="for timetables written in Python; default: today",
    )
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--jobs", type=int, default=max((os.cpu_count() or 2) // 2, 1))
    args = parser.parse_args()
    now = args.now or datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    if now.tzinfo is None:
        parser.error("--now needs a time zone")
    inputs = json.loads(args.inputs.read_text()) if args.inputs else {}
    if unknown := inputs.keys() - {"variables", "env"}:
        parser.error(f"unknown inputs: {', '.join(unknown)}")
    files = args.files or sorted(
        str(path.relative_to(args.bundle))
        for path in args.bundle.rglob("*.py")
        if mentions_dags(path)
    )
    args.out.mkdir(parents=True, exist_ok=True)

    def build(file):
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

    failed, seen = False, {}
    with ThreadPoolExecutor(args.jobs) as pool:
        for result in pool.map(build, files):
            for problem in result.problems:
                failed = True
                print(f"{result.file}: {problem}", file=sys.stderr)
            for dag in result.dags:
                if dag.dag_id in seen:
                    dag.problems.append(f"{seen[dag.dag_id]} defines this DAG as well")
                seen.setdefault(dag.dag_id, result.file)
                for text in dag.problems + dag.warnings:
                    print(f"{result.file}: {dag.dag_id}: {text}", file=sys.stderr)
                if dag.problems:
                    failed = True
                    continue
                path = args.out / f"{dag.dag_id}.json"
                path.write_text(canonical(dag.graph) + "\n")
                print(
                    json.dumps(
                        {
                            "dag_id": dag.dag_id,
                            "version": dag.version,
                            "graph": str(path),
                            "file": result.file,
                        }
                    )
                )
    sys.exit(failed)


if __name__ == "__main__":
    main()
