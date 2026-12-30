"""python -m ostro compile MODULE (--code DIR | --image DIGEST) --pool NAME --out DIR
python -m ostro run MODULE:FLOW"""

import argparse
import hashlib
import importlib
import json
import os
import sys
import tempfile
from pathlib import Path

from . import local
from .authoring import Flow
from .code import modules, pack, remember_lines
from .compiler import Compiled, CompileError, compile_flow

LIMITS = "limits"  # DIR/limits.json, next to DIR/<flow id>.json
SOURCE = "source"  # DIR/source/<code_hash>.py, where `ostro-server put-flow` looks
CODE = "code"  # DIR/code/<digest>.zip, what --code packed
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
    code = compile_command.add_mutually_exclusive_group(required=True)
    code.add_argument("--image", help="digest of the code image")
    code.add_argument(
        "--code",
        type=Path,
        metavar="DIR",
        help="packs the .py files under DIR, MODULE among them, for workers to import; leaves out "
        "data files, compiled extensions and names that start with a dot, and refuses links",
    )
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
    if args.code is None:
        return compile_flows(args, args.image)
    if args.out.resolve().is_relative_to(args.code.resolve()):
        print(
            f"--out {args.out} is inside --code {args.code}: what is written there would be packed "
            "the next time, so name a directory outside it",
            file=sys.stderr,
        )
        return 1
    try:
        packed, others = pack(args.code)
    except CompileError as error:
        print(error, file=sys.stderr)
        return 1
    if others:
        files = "1 file" if others == 1 else f"{others} files"
        verb = "is not a Python file: it is" if others == 1 else "are not Python files: they are"
        print(f"{files} under {args.code} {verb} not packed", file=sys.stderr)
    digest = hashlib.sha256(packed).hexdigest()
    # Not in OUT yet, where nothing is written before every flow has compiled.
    with tempfile.TemporaryDirectory(prefix="ostro-") as directory:
        file = Path(directory) / f"{digest}.zip"
        file.write_bytes(packed)
        remember_lines(file)
        sys.path.insert(0, str(file))
        return compile_flows(args, f"code:sha256:{digest}", file)


def compile_flows(args: argparse.Namespace, image: str, code: Path | None = None) -> int:
    flows, problems = find_flows(args.module)
    if code is not None:
        problems = strangers(args, code) or problems
    compiled: list[Compiled] = []
    limits: dict[str, int] = {}
    for found in flows:
        try:
            result = compile_flow(found, image=image, pool=args.pool)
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
    if code is not None:
        for line in left_behind(args.code, code):
            print(line, file=sys.stderr)
        write_code(args.out / CODE, code)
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


def strangers(args: argparse.Namespace, code: Path) -> list[str]:
    """The modules that were to be imported from the packed file and came from somewhere else: what
    was compiled is then not what a worker runs."""
    # Top-level names only: a package finds its submodules itself, and may make some without a file.
    shipped = sorted(modules(code) & sys.modules.keys())
    return [
        f"module `{name}` is not from {args.code}: Python has {sys.modules[name]}"
        for name in dict.fromkeys([args.module, *shipped])
        if not str(getattr(sys.modules[name], "__file__", None)).startswith(f"{code}{os.sep}")
    ]


def left_behind(directory: Path, code: Path) -> list[str]:
    """What to say of modules that Python found only because the command runs where it does: those
    of files under the current directory which are neither packed nor installed."""
    here = Path.cwd()
    known = [directory.resolve(), code.resolve(), Path(__file__).resolve().parent]
    known.append(Path(os.__file__).resolve().parent)  # the standard library
    lines = []
    for name, module in sorted(sys.modules.items()):
        written = getattr(module, "__file__", None)
        if not isinstance(written, str):  # made in memory, or part of Python itself
            continue
        file = Path(written).resolve()
        if (
            file.is_relative_to(here)
            and not any(file.is_relative_to(place) for place in known)
            and not {"site-packages", "dist-packages"}.intersection(file.parts)
        ):
            lines.append(
                f"module `{name}` is not packed: {file} is not under {directory}, so a worker must "
                "have it installed"
            )
    return lines


def write_code(directory: Path, code: Path) -> None:
    """The packed file, whole under its name or not there."""
    directory.mkdir(exist_ok=True)
    part = directory / f"{code.name}.{os.getpid()}.part"
    try:
        part.write_bytes(code.read_bytes())
        part.replace(directory / code.name)
    finally:
        part.unlink(missing_ok=True)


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
