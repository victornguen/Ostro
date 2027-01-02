"""A test kit for flows: `run` runs one for real inside a test, and gives back what became of it.

It is `python -m ostro run` as a function: the core and the worker of a cluster, started for this
run and gone after it, with nothing of the run kept. It works under `unittest` or anything else.

Other processes import the flow's module and run its tasks, which decides what a test can do:
- The flow must be at the top level of a module that has a name. A test file's own flows are fine,
  but not those of the script that Python was started with, nor one made inside a function.
- `mock.patch` does not reach a task. Files, parameters and environment variables do, but of those
  that begin with `OSTRO_` only `OSTRO_COMMANDS`, the programs that command tasks may run.
- A task's secrets are those that the test gives `run`, never those of whoever runs the test.
- What tasks pass by reference is gone with the run, so `run` reads it into memory before.
- Call `run` inside a test: at the top level of the flow's own module it would start itself again.
"""

import functools
import hashlib
import importlib
import io
import json
import os
import re
import site
import sys
import sysconfig
import typing
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .authoring import Flow, Task, trace
from .compiler import encode, too_big
from .local import Ended, Fact, LocalError, _named, execute
from .runner import _decode, _open_regular
from .types import Table, unref

__all__ = ["LocalError", "Outcome", "Run", "run"]

KEPT = 4_000_000  # characters of what a run says, the last ones: a task can print without end
SHOWN = 200  # lines of it in an error, the last ones
# ponytail: every value by reference is read, up to this many bytes for all of a run, as nobody has
# said yet which ones the test will look at. For larger tables let `run` take the tasks to read.
STORED = 64 << 20

# By uri and version: the bytes of a value by reference, or in words why they are not here.
type _Kept = dict[tuple[str, str], bytes | str]


@dataclass(frozen=True)
class Outcome:
    """What became of one task.

    `reason` and `cause` are of the last attempt that failed, also if a later one succeeded; of a
    task that was skipped, `reason` is the core's word for it: "upstream_failed", or "not_taken" if
    the tasks before it did not meet its rule.

    `printed` are the lines of all its attempts, in order, with control characters written out. A
    line of 64 KiB or more may come in pieces, each an entry of its own. Of a run that said more
    than `Run.text` keeps, it has only the lines that were kept."""

    state: str  # "succeeded", "failed", "skipped" or "cancelled"; else "unfinished"
    attempts: int  # 0 if it never got one
    reason: str | None
    cause: str | None  # "user" or "infra": the task's own failure, or the worker's
    printed: list[str]
    _read: Callable[[], object] = field(repr=False, compare=False)

    @property
    def output(self) -> Any:  # noqa: ANN401 - the task declares it, and the test knows it
        """What the task returned, as the type it declares; None if it returns nothing, and a list
        of rows if it returns a table. It is made anew each time it is asked for.

        It raises a `LookupError` if the task did not succeed, a `ValueError` if the value does not
        fit the type, as that of a command may not, and for a flow given by name whatever importing
        its module raises in this process. Of a value by reference it also raises a `LookupError`
        if its file was gone, or of another size than was accepted; if the run was cancelled and its
        end not waited for; or if there was no room left for it: `run` reads those of one run in the
        order in which the tasks succeeded, 64 MiB of them in all, and passes over each that would
        go beyond that."""
        return self._read()


@dataclass(frozen=True)
class Run:
    """A run that is over.

    `path` is what happened to the tasks, in order: "a#1 started", "a#1 failed", "a#2 started",
    "a#2 succeeded", "b skipped". Tasks that run side by side come in any order, so compare all of
    it only if each task waits for the one before.

    `text` is what `python -m ostro run` would have printed, at most the last 4,000,000 characters
    of it, in whole lines. If that is not all, its first line says how many earlier lines were left
    out."""

    end: str  # "succeeded", "failed" or "cancelled"
    tasks: dict[str, Outcome]  # by id, in the flow's order
    path: list[str]
    text: str = field(repr=False)
    facts: list[Fact] = field(repr=False)  # all that the core committed: times, limits, parameters


def run(
    flow: Flow[..., object] | str,
    *,
    params: Mapping[str, object] | None = None,
    partition: str | None = None,
    secrets: Mapping[str, str] | None = None,
    timeout: float = 60.0,
) -> Run:
    """Runs `flow` once, for real: what its tasks write, they write.

    `flow` is the decorated flow, or `"MODULE:FLOW"` as the command takes it. `params` are Python
    values, such as a date or a dataclass; `Run.text` has their names only. `partition` is as the
    command's `--partition`.

    `secrets` are the secrets of the flow's namespace, `{"crm": "https://ann:word@example.com"}`. A
    task that declares one that is not among them fails, as on a cluster. Give made-up ones: what a
    task prints is in `Run.text` and `Outcome.printed` as it is, where a cluster's log has `***`.

    After `timeout` seconds, compiling included, the run is cancelled, and once its tasks have ended
    a `TimeoutError` has the last 200 lines of the text so far. They get 10 s to end before they are
    killed, so the call can take that much longer, and a few minutes at the very worst. The time a
    task waits between its attempts counts: give it a short `delay`.

    What the run says is kept in memory, up to the last 4,000,000 characters: see `Run.text`. So
    are the values its tasks passed by reference, up to 64 MiB: see `Outcome.output`.

    It raises a `LocalError`, with the same 200 lines as a note, if there was no run or it could not
    be followed. A run that failed is no error: look at `Run.end`. In the main thread a signal, as
    from Ctrl-C, cancels the run, and does what it otherwise does once nothing is left of it."""
    module, name = _named(flow) if isinstance(flow, str) else (flow.fn.__module__, flow.id)
    if module == "__main__":
        raise LocalError(
            f"the flow `{name}` is in the script being run, which the processes of the run cannot "
            "import. Start the tests with `python -m unittest`, or put the flow in another module"
        )
    given = {key: _json(key, value) for key, value in (params or {}).items()}
    said = _Said()
    kept: _Kept = {}
    try:
        ended = execute(
            module,
            name,
            given,
            partition,
            said.add,
            limit=timeout,
            path=_path(),
            secrets=secrets or {},
            again=True,
            stored=functools.partial(_keep, kept),
        )
    except LocalError as error:
        if said.lines:
            error.add_note(f"Before that the run said:\n{said.text(SHOWN)}")
        raise
    if ended.late and ended.end == "cancelled":
        raise TimeoutError(
            f"`{name}` was not over in {timeout:g} s and was cancelled. The run said:\n"
            + said.text(SHOWN)
        )
    return _told(ended, said, kept, functools.cache(lambda: _tasks(flow, module, name)))


class _Said:
    """The last lines of what a run says, up to `KEPT` characters, and how many came before."""

    def __init__(self) -> None:
        self.lines: deque[str] = deque()
        self._size = 0  # with an end for each line
        self._dropped = 0

    def add(self, line: str) -> None:
        self.lines.append(line)
        self._size += len(line) + 1
        while self._size > KEPT:
            self._size -= len(self.lines.popleft()) + 1
            self._dropped += 1

    def text(self, most: int | None = None) -> str:
        """The lines, or the last `most` of them, after one that counts those left out, if any."""
        shown = list(self.lines)[-most if most else None :]
        dropped = self._dropped + len(self.lines) - len(shown)
        return "\n".join([f"earlier lines left out: {dropped}", *shown] if dropped else shown)


def _keep(kept: _Kept, objects: Path, facts: list[Fact]) -> None:
    """Reads the values by reference into `kept`. One that cannot be read is no error here, as the
    test may not ask for it."""
    left = STORED
    for fact in facts:
        for output in fact["outputs"] if fact["kind"] == "task_succeeded" else ():
            if (ref := output["value"].get("ref")) is None:
                continue
            if ref["size"] > left:
                body: bytes | str = (
                    f"its {ref['size']} bytes would go beyond the {STORED} bytes that the test kit "
                    "reads of all the values by reference of a run"
                )
            else:
                body = _object(objects, ref)
                left -= len(body) if isinstance(body, bytes) else 0
            kept[ref["uri"], ref["version_id"]] = body


def _object(objects: Path, ref: Fact) -> bytes | str:
    """An accepted object, by the name that the worker gives its file
    (`crates/agent/src/storage.rs`), or why it cannot be had."""
    key = ref["uri"].removeprefix("local://")
    path = objects / f"{hashlib.sha256(key.encode()).hexdigest()}.{ref['version_id']}"
    try:
        if (file := _open_regular(path)) is None:
            return "its file is gone"
        with file:
            size = os.fstat(file.fileno()).st_size
            if size != ref["size"]:  # a task can find the files of others, and write to them
                return f"its file has {size} bytes, and the reference says {ref['size']}"
            body = file.read(size)
            # One that is cut meanwhile, at the end of a line, would pass for a shorter table.
            return body if len(body) == size else "its file is gone"
    except OSError as error:
        return f"its file cannot be read ({type(error).__name__})"


def _json(name: str, value: object) -> object:
    try:
        encoded = encode(value)
    except (TypeError, ValueError) as error:
        raise LocalError(f"the parameter `{name}` is not JSON: {error}") from error
    if too_big(encoded):
        raise LocalError(f"the parameter `{name}` holds an integer outside the 64-bit signed range")
    return encoded


def _path() -> list[str]:
    """Where this process finds modules, for the processes of the run: a test runner may have added
    the directory of the tests. Without the library and the packages of this interpreter, which they
    have by themselves, and which another Python that a task starts must not get."""
    library = [sysconfig.get_path(kind) for kind in ("stdlib", "platstdlib", "purelib", "platlib")]
    packages = [*site.getsitepackages(), site.getusersitepackages()]
    own = [Path(directory).resolve() for directory in (*library, *packages)]
    return [
        entry
        for entry in map(os.path.abspath, sys.path)  # "" is the current directory
        if os.pathsep not in entry
        and not any(Path(entry).resolve().is_relative_to(directory) for directory in own)
    ]


# What a fact says of its task in the path. The facts that are left out depend on timing or say
# nothing to the author of a flow.
_STEPS = {
    "task_running": "started",
    "task_succeeded": "succeeded",
    "task_failed": "failed",
    "attempt_suspected": "failed",
    "task_skipped": "skipped",
    "task_cancelled": "cancelled",
}
# A line that a task printed, as `local` says it. An id has no other characters, and no other line
# has this form from its start.
_PRINTED = re.compile(r"([A-Za-z0-9_.-]+)#(\d+) \| (.*)")


def _told(
    ended: Ended, said: _Said, kept: _Kept, tasks: Callable[[], dict[str, Task[..., object]]]
) -> Run:
    attempts = [0] * len(ended.tasks)
    last: dict[int, Fact] = {}  # by task, the latest fact that is a step
    failed: dict[int, Fact] = {}  # by task, the latest that has a reason
    path = []
    for fact in ended.facts:
        kind = fact["kind"]
        if kind == "task_assigned":
            attempts[fact["token"]["task"]] = fact["token"]["attempt"]
        elif kind in _STEPS:
            task = fact["token"]["task"] if kind == "task_succeeded" else fact["task"]
            last[task] = fact
            if kind in ("task_failed", "attempt_suspected", "task_skipped"):
                failed[task] = fact
            attempt = f"#{attempts[task]}" if attempts[task] else ""
            path.append(f"{ended.tasks[task]}{attempt} {_STEPS[kind]}")

    printed: dict[str, list[tuple[int, str]]] = {name: [] for name in ended.tasks}
    for line in said.lines:
        if (match := _PRINTED.fullmatch(line)) is not None:
            printed[match[1]].append((int(match[2]), match[3]))

    outcomes = {}
    for task, name in enumerate(ended.tasks):
        end = last.get(task, {"kind": "task_running"})
        state = "unfinished" if end["kind"] == "task_running" else _STEPS[end["kind"]]
        reason, cause = _reason(failed.get(task))
        why = state + (f", {reason}" if reason else "")
        outcomes[name] = Outcome(
            state=state,
            attempts=attempts[task],
            reason=reason,
            cause=cause,
            # The end of an attempt that was given up is read after those that followed it.
            printed=[line for _, line in sorted(printed[name], key=lambda line: line[0])],
            _read=functools.partial(_output, name, end.get("outputs"), why, kept, tasks),
        )
    return Run(ended.end, outcomes, path, said.text(), ended.facts)


def _reason(fact: Fact | None) -> tuple[str | None, str | None]:
    if fact is None:
        return None, None
    if fact["kind"] == "attempt_suspected":
        return "the worker stopped renewing it", None
    return fact.get("reason"), fact.get("cause")


def _output(
    name: str,
    outputs: list[Fact] | None,
    why: str,
    kept: _Kept,
    tasks: Callable[[], dict[str, Task[..., object]]],
) -> object:
    """Made when it is asked for, so that one that does not fit its type hides nothing else."""
    if outputs is None:
        raise LookupError(f"`{name}` has no output: {why}")
    if not outputs:
        return None
    value, body = outputs[0]["value"], None
    if (ref := value.get("ref")) is not None:
        # After a second signal, or a cancel after which the run did not end in time.
        missing = "the run was not waited for"
        found = kept.get((ref["uri"], ref["version_id"]), missing)
        if isinstance(found, str):
            raise LookupError(f"`{name}` has its output by reference, which was not read: {found}")
        body = found
    if (task := tasks().get(name)) is None:
        raise LookupError(f"the flow has no task `{name}` in this process, so its type is unknown")
    returns = task.signature.return_annotation
    if task.fn is not None:
        returns = typing.get_type_hints(task.fn)["return"]
    annotation, _ = unref(returns)
    where = f"the output of `{name}`"
    if body is None:
        return _decode(annotation, value["inline"], where)
    # As the runner reads what it stored: a table is a line of JSON a row, anything else is one
    # JSON document.
    if typing.get_origin(annotation) is not Table:
        return _parsed(annotation, body, where)
    (row,) = typing.get_args(annotation)
    lines = enumerate(io.BytesIO(body))
    return [_parsed(row, line, f"{where}, row {number}") for number, line in lines]


def _parsed(annotation: object, text: bytes, where: str) -> object:
    try:
        value = json.loads(text)
    except (ValueError, RecursionError) as error:
        raise ValueError(f"{where} is not JSON: {error}") from None
    return _decode(annotation, value, where)


def _tasks(flow: Flow[..., object] | str, module: str, name: str) -> dict[str, Task[..., object]]:
    """The flow's tasks by id, as this process has them: their annotations are the types."""
    flows = [flow] if isinstance(flow, Flow) else vars(importlib.import_module(module)).values()
    return {
        node.id: node.task
        for found in flows
        if isinstance(found, Flow) and (found.fn.__module__, found.id) == (module, name)
        for node in trace(found).nodes
    }
