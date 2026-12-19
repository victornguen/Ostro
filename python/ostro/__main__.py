"""python -m ostro compile MODULE --image DIGEST --pool NAME --out DIR"""

import argparse
import importlib
import json
import sys
from pathlib import Path

from .authoring import Flow
from .compiler import Compiled, CompileError, compile_flow


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ostro")
    commands = parser.add_subparsers(dest="command", required=True)
    compile_command = commands.add_parser(
        "compile", help="write DIR/<flow id>.json for every flow in MODULE, and DIR/limits.json"
    )
    compile_command.add_argument("module")
    compile_command.add_argument("--image", required=True, help="digest of the code image")
    compile_command.add_argument("--pool", required=True, help="the agents' pool")
    compile_command.add_argument("--out", required=True, type=Path)
    args = parser.parse_args(argv)

    module = importlib.import_module(args.module)
    # A flow imported from another module is compiled with that module, not here.
    flows = [
        value
        for value in vars(module).values()
        if isinstance(value, Flow) and value.fn.__module__ == module.__name__
    ]
    compiled: list[Compiled] = []
    problems: list[str] = []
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
    if not flows:
        problems.append(f"module `{args.module}` defines no flow")
    if problems:
        # Nothing is written: a set of flows is published whole or not at all.
        print("\n".join(problems), file=sys.stderr)
        return 1
    args.out.mkdir(parents=True, exist_ok=True)
    for result in compiled:
        write(args.out / f"{result.ir['id']}.json", result.ir)
    write(args.out / "limits.json", limits)
    return 0


def write(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")


if __name__ == "__main__":
    sys.exit(main())
