"""python -m ostro compile MODULE --image DIGEST --pool NAME --out DIR
python -m ostro run MODULE:FLOW"""

import argparse
import hashlib
import importlib
import json
import sys
from pathlib import Path

from . import local
from .authoring import Flow
from .compiler import Compiled, CompileError, compile_flow

LIMITS = "limits"  # DIR/limits.json, next to DIR/<flow id>.json
SOURCE = "source"  # DIR/source/<code_hash>.py, where `ostro-server put-flow` looks
MOST_SOURCE_BYTES = 1 << 20  # what the server stores; keep this equal to its bound


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ostro")
    commands = parser.add_subparsers(dest="command", required=True)
    compile_command = commands.add_parser(
        "compile",
        help="write DIR/<flow id>.json for every flow in MODULE, DIR/limits.json and the "
        "tasks' source under DIR/source",
    )
    compile_command.add_argument("module")
    compile_command.add_argument("--image", required=True, help="digest of the code image")
    compile_command.add_argument("--pool", required=True, help="the agents' pool")
    compile_command.add_argument("--out", required=True, type=Path)
    run_command = commands.add_parser(
        "run", help="run one flow once on this machine", description=local.HELP, epilog=local.MORE
    )
    local.options(run_command)
    args = parser.parse_args(argv)
    if args.command == "run":
        return local.main(args)
    return compile_module(args)


def compile_module(args: argparse.Namespace) -> int:
    flows, problems = find_flows(args.module)
    compiled: list[Compiled] = []
    limits: dict[str, int] = {}
    for found in flows:
        try:
            result = compile_flow(found, image=args.image, pool=args.pool)
        except CompileError as error:
            problems += error.problems
            continue
        compiled.append(result)
        for name, capacity in result.limits.items():
            if limits.setdefault(name, capacity) != capacity:
                problems.append(
                    f"limit `{name}` is declared with capacities {limits[name]} and {capacity}"
                )
    if problems:
        # Nothing is written: a set of flows is published whole or not at all.
        print("\n".join(problems), file=sys.stderr)
        return 1
    args.out.mkdir(parents=True, exist_ok=True)
    for result in compiled:
        write(args.out / f"{result.ir['id']}.json", result.ir)
        write_sources(args.out / SOURCE, result)
    write(args.out / f"{LIMITS}.json", limits)
    return 0


def find_flows(name: str) -> tuple[list[Flow[..., object]], list[str]]:
    """The module's flows, and why they cannot be written side by side."""
    module = importlib.import_module(name)
    # A flow imported from another module is compiled with that module, not here; one bound to
    # two names is compiled once.
    flows = list(
        dict.fromkeys(
            value
            for value in vars(module).values()
            if isinstance(value, Flow) and value.fn.__module__ == module.__name__
        )
    )
    ids = [found.id for found in flows]
    problems = [
        f"flow `{flow_id}`: {ids.count(flow_id)} flows have this id"
        for flow_id in sorted(set(ids))
        if ids.count(flow_id) > 1
    ]
    if LIMITS in ids:
        problems.append(f"flow `{LIMITS}`: the id is taken by the file of limit capacities")
    if not flows:
        problems.append(f"module `{name}` defines no flow")
    return flows, problems


def write_sources(directory: Path, compiled: Compiled) -> None:
    """The text behind each Python task's code_hash, in a file named by the hash: tasks that share a
    function share the file."""
    for task_id, text in compiled.sources.items():
        data = text.encode()
        if len(data) > MOST_SOURCE_BYTES:
            print(
                f"flow `{compiled.ir['id']}`, task `{task_id}`: its source is {len(data)} bytes, "
                f"more than {MOST_SOURCE_BYTES}, so it is not stored",
                file=sys.stderr,
            )
            continue
        directory.mkdir(exist_ok=True)
        # The bytes that were hashed: text mode could write others.
        (directory / f"{hashlib.sha256(data).hexdigest()}.py").write_bytes(data)


def write(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")


if __name__ == "__main__":
    sys.exit(main())
