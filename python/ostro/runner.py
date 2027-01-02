"""The runner: runs the tasks of compiled flows for the agent on this machine.

`python -m ostro.runner MODULE...` is the runner host. It imports every MODULE once, connects to
the Unix socket the agent names in OSTRO_RUNNER_SOCKET and forks a task process for each attempt
the agent asks for. A task process connects on its own, gets its inputs, runs the task's
function, answers, and lives until the agent closes its socket. The agent's side of the protocol
decides its messages; they are JSON lines.

Only a function that `task` has made a task runs, and only from a module the host has loaded: a
MODULE, or what one imported. Nothing is imported for an entrypoint, so publishing a flow cannot run
the top level of a module that happens to be installed on a worker.

That is so unless the agent's `fork` names a file of `code`, which `python -m ostro compile --code`
packed. A task process then says `ready` without having looked at the file. On `start` it puts the
file first on its path, imports the entrypoint's module and runs the function; what goes wrong in
that is the attempt's own failure, as an exception of the task is. The host never imports any of
it, so attempts of two versions run side by side. A module of the file that the host has loaded
itself fails the attempt, or an old copy would run unseen: such a host is given libraries only.

The contract for task code: importing a module has no side effects, because the host imports it
once and every task process starts from that copy, or, from a file of code, every attempt imports it
again. A task's code is its function's body, and it runs only after the agent says `start`. If the
host has loaded its module, a task's annotations are evaluated before `start`, as they are when the
flow is compiled, so they are plain types. A descriptor a module opens at import in the host does
not work in a task: in a task process it points at /dev/null.

With storage, the agent names a file for each attempt. What the task and its subprocesses print then
goes there, and so do the traceback of a failure and what the function tells `logging` from INFO up.

A command task has no function: its entrypoint is a command, which the task process runs as its own
child, in a directory of the attempt's own, with its inputs as files and its outputs named by a
manifest it writes there. `ostro.container` says what the command is given and what it answers.
"""

import contextlib
import enum
import fcntl
import http.client
import importlib
import inspect
import io
import itertools
import json
import logging
import os
import queue
import select
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import types
import typing
import urllib.parse
from collections.abc import Callable, Iterable, Iterator
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, NoReturn

from . import runtime
from .authoring import TASK_FUNCTIONS, Task
from .code import modules
from .compiler import I64, OUTPUT, encode, too_big
from .types import (
    PLAIN_JSON,
    SCALARS,
    Descriptor,
    Table,
    UnsupportedTypeError,
    describe,
    fits,
    mismatch,
    render,
    unref,
)

SOCKET = "OSTRO_RUNNER_SOCKET"
# The number of the protocol with the agent, which refuses a host that says another. It is raised by
# a change that an agent written for the number before could not live with.
PROTOCOL = 1
# What this host can do beyond what every host of that number can. The agent forks no attempt that
# declares secrets for one that does not say so: it would run it as if none were missing.
FEATURES = ["secrets"]
# The agent's own directory: command tasks have theirs under `work` in it.
AGENT_DIR = "OSTRO_AGENT_DIR"
MANIFEST = "manifest.json"  # what a command writes under its out directory
MANIFEST_MAX = 1 << 20  # bytes, as a line of the protocol may have
# The agent's wait between the soft signal and the kill, in ms, which its host inherits.
KILL_AFTER, KILL_AFTER_DEFAULT = "OSTRO_KILL_AFTER_MS", "10000"
# How long after that the directory of a reaped task process is still tried, and how often.
LEFT_MARGIN, LEFT_PAUSE = 30.0, 1.0
GROUP_TRIES = 100
GROUP_PAUSE = 0.001  # seconds between tries
# Larger values travel by reference, through object storage.
LONGEST_VALUE = 4096
# The core refuses a longer schema of a value by reference; it is the only text of one a task gives.
SCHEMA_MAX = 16384
LONGEST_REASON = 2000
CHUNK = 65536
# stdin, stdout and stderr: a task's output goes to its attempt's own file, or where the agent sent
# the host's.
KEPT = 3
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
# So that a lost agent or store fails the task instead of hanging it until its timeout.
ANSWER_WAIT = 60.0
HTTP_WAIT = 300.0
# Between the tries of a storage request that got no answer or a 5xx: three tries in all.
PAUSES = (0.5, 1.0)
# How a value by reference is stored: a table as JSON lines, one row object per line; anything
# else as one JSON document. Both encode values as inline values are encoded.
TABLE_CODEC, VALUE_CODEC = "jsonl", "json"

type Message = dict[str, Any]


class _UnfitError(ValueError):
    """A value the declared types do not allow: a retry would get the same."""


class _RetryError(Exception):
    """Trouble another attempt may not meet: storage that failed, an agent that did not answer, a
    command that did not do what was declared, which is retried as a task that raised is.
    The task's own failure all the same: nothing a task process says may be the platform's."""


# Why a module the host was started with could not be imported, for its tasks to say.
FAILED: dict[str, str] = {}


def host(modules: list[str]) -> None:
    for name in modules:
        try:
            importlib.import_module(name)
        except BaseException as error:  # noqa: BLE001 - user code; its tasks say why they are broken
            traceback.print_exc()
            FAILED[name] = _reason(error)
    _empty_work()
    # A child's end interrupts select() through this pipe: a no-op handler alone would not.
    wakeup, wake = os.pipe()
    os.set_blocking(wake, False)
    signal.set_wakeup_fd(wake)
    signal.signal(signal.SIGCHLD, lambda _signal, _frame: None)
    agent = socket.socket(socket.AF_UNIX)
    agent.connect(os.environ[SOCKET])
    _say(agent, {"host": {"protocol": PROTOCOL, "features": FEATURES}})
    # Directories of reaped task processes, each with its process group and until when to wait for
    # it to empty; and the processes that remove, of which the agent hears nothing.
    left: dict[Path, tuple[int, float]] = {}
    removers: set[int] = set()
    while True:
        pause = LEFT_PAUSE if left else None
        readable, _, _ = select.select([agent.fileno(), wakeup], [], [], pause)
        if wakeup in readable:
            os.read(wakeup, CHUNK)
        # Before any fork: a pid reaped now may be the next child's, and the agent must hear that
        # the old process ended before it hears of the new one.
        _reap(agent, left, removers)
        _remove_left(agent, left, removers)
        if agent.fileno() in readable and not _serve(agent):
            return


def _serve(agent: socket.socket) -> bool:
    """Reads one line and does what it says; False at the end. A line may hold an id, which
    goes with this function's locals: the host keeps none."""
    line = _line(agent, 1)
    if line is None:
        return False
    fork = json.loads(line).get("fork")
    if fork is not None:
        _fork(agent, fork["id"], fork["entrypoint"], fork.get("log"), fork.get("code"))
    return True


def _reap(agent: socket.socket, left: dict[Path, tuple[int, float]], removers: set[int]) -> None:
    while True:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if pid == 0:
            return
        if pid in removers:
            removers.discard(pid)
            continue
        # The exit code, or the negative number of the signal that ended it.
        _say(agent, {"exited": {"pid": pid, "status": os.waitstatus_to_exitcode(status)}})
        # Nothing is forked until this function returns, so what bears the pid is this process's.
        grace = float(os.environ.get(KILL_AFTER, KILL_AFTER_DEFAULT)) / 1000
        for directory in _in_work(f"ostro-{pid}.*"):
            left[directory] = (pid, time.monotonic() + grace + LEFT_MARGIN)


def _fork(
    agent: socket.socket, id: str, entrypoint: str, log: str | None, shipped: str | None
) -> None:
    _flush()  # or the child would write the host's pending output again
    pid = os.fork()
    if pid == 0:
        _child(agent, id, entrypoint, log, shipped)
    # The child sets it too; whichever is first, it holds before the agent hears the pid.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.setpgid(pid, pid)
    _say(agent, {"forked": {"id": id, "pid": pid}})


def _lead_own_group() -> None:
    # macOS at times refuses the call while the host's own call is making this process lead its
    # group. A refusal that left it leading is fine; one that did not is retried, and a refusal
    # that lasts still fails the task, so user code never runs outside its group.
    for attempt in range(GROUP_TRIES):
        try:
            os.setpgid(0, 0)
            return
        except PermissionError:
            if os.getpgid(0) == os.getpid():
                return
            if attempt == GROUP_TRIES - 1:
                raise
            time.sleep(GROUP_PAUSE)


def _child(
    host_connection: socket.socket,
    id: str,
    entrypoint: str,
    log: str | None,
    shipped: str | None,
) -> NoReturn:
    code = 0
    try:
        _lead_own_group()
        signal.set_wakeup_fd(-1)
        signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        host_connection.close()
        logged = log is not None and _write_to(log)
        _silence_inherited()
        # A task ended by a signal never flushes: each line it prints is written as it goes.
        if isinstance(sys.stdout, io.TextIOWrapper):
            sys.stdout.reconfigure(line_buffering=True)
        _task(id, entrypoint, logged, shipped)
    except BaseException:  # noqa: BLE001 - this process must never return into the host's loop
        traceback.print_exc()
        code = 1
    finally:
        _flush()
        os._exit(code)


def _flush() -> None:
    with contextlib.suppress(OSError, ValueError):
        sys.stdout.flush()
        sys.stderr.flush()


def _write_to(log: str) -> bool:
    """Makes the attempt's own file this process's stdout and stderr. False if it cannot be: the
    output then stays where the host's goes, and the task runs all the same.

    An agent starts only once no process of an earlier agent is left, and it knows them by the
    lock on the file they write to. What this process and its subprocesses hold of the host's file
    ends here, so the new file is locked first. The lock is the open file's, shared by every copy
    of it: a subprocess holds it for as long as it keeps either stream."""
    try:
        file = os.open(log, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            # Not `lockf`: on Linux that is another kind of lock, which the agent does not see.
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            # The agent removes the log of an attempt it has given up: this lock would tell nobody.
            if os.fstat(file).st_nlink == 0:
                raise FileNotFoundError(f"{log} was removed")
            os.dup2(file, 1)
            os.dup2(file, 2)
        finally:
            os.close(file)
    except OSError as error:
        # Past the buffer: a line left in it that cannot be written, as on a full disk, would fail
        # the attempt at the next flush.
        reason = f"a task's output stays in this file: its own cannot be used: {error}\n"
        with contextlib.suppress(OSError):
            os.write(1, reason.encode(errors="replace"))
        return False
    return True


def _silence_inherited() -> None:
    """Points every descriptor but stdin, stdout and stderr at /dev/null. Not closed: a Python
    object of a module may still own the number, and the agent's socket must not take it."""
    null = os.open(os.devnull, os.O_RDWR)
    try:
        numbers: Iterable[int] = [int(entry.name) for entry in Path("/dev/fd").iterdir()]
    # ponytail: one fstat per allowed number, slow under a large limit; only without /dev/fd.
    except OSError:  # no /dev/fd, as on Linux without /proc: try every number allowed
        numbers = range(KEPT, os.sysconf("SC_OPEN_MAX"))
    for fd in numbers:
        if fd >= KEPT and fd != null:
            with contextlib.suppress(OSError):  # not open: the listing's own, or a gap
                os.fstat(fd)
                os.dup2(null, fd)
    os.close(null)


def _task(id: str, entrypoint: str, logged: bool, shipped: str | None) -> None:
    agent = socket.socket(socket.AF_UNIX)
    agent.connect(os.environ[SOCKET])
    _say(agent, {"hello": {"id": id}})
    try:
        run = _prepare(entrypoint, logged, shipped)
    except BaseException as error:  # noqa: BLE001 - annotations are user code
        _trace(logged)
        _say(agent, {"broken": {"reason": _reason(error)}})
        _wait_for_close(agent)
        return
    _say(agent, {"ready": {}})
    line = _line(agent)
    if line is None:
        return
    start = json.loads(line)["start"]
    answers: queue.Queue[bytes] = queue.Queue()
    listening = (agent, answers, _is_command(entrypoint))
    threading.Thread(target=_listen, args=listening, daemon=True).start()
    answer = run(_Agent(agent, answers), start)
    # Before the answer: the agent may end the process at once, and os._exit does not flush.
    _flush()
    _say(agent, answer)
    threading.Event().wait()


def _prepare(
    entrypoint: str, logged: bool, shipped: str | None
) -> Callable[["_Agent", Message], Message]:
    """What `start` runs. Of user code, only a Python task's annotations are evaluated here."""
    if _is_command(entrypoint):
        command, program = _program(entrypoint)
        return lambda agent, start: _run_command(agent, command, program, start, logged)
    if shipped is not None:
        return lambda agent, start: _run_shipped(agent, entrypoint, shipped, start, logged)
    fn, hints = _resolve(entrypoint)
    return lambda agent, start: _run(agent, fn, hints, start, logged)


def _run_shipped(
    agent: "_Agent", entrypoint: str, shipped: str, start: Message, logged: bool
) -> Message:
    """As `_run`, of a function in a file of code, none of which was looked at before `start`."""
    try:
        _import_shipped(entrypoint.partition(":")[0], Path(shipped))
        fn, hints = _resolve(entrypoint)
    except BaseException as error:  # noqa: BLE001 - the module's top level is user code
        _trace(logged)
        return _failure(retry=True, reason=_reason(error))
    return _run(agent, fn, hints, start, logged)


def _import_shipped(module: str, shipped: Path) -> None:
    held = modules(shipped)
    if (top := module.partition(".")[0]) not in held:
        # Imported all the same, it would come from the worker's own path: code of no version.
        raise LookupError(f"this task's code holds no module `{top}`")
    if loaded := sorted(held & sys.modules.keys()):
        # The names last: a long reason loses its end.
        raise LookupError(
            "the runner has loaded modules that this task's code brings along, and would run its "
            "own: start the worker's runner with libraries only, without "
            + ", ".join(f"`{name}`" for name in loaded)
        )
    # Absolute: the task may change its directory and import more after that.
    sys.path.insert(0, str(shipped.absolute()))
    importlib.import_module(module)


def _is_command(entrypoint: str) -> bool:
    # A command task's entrypoint is `{"command": [...]}`; a Python one is `module:name`.
    return entrypoint.startswith("{")


def _loaded(module: str) -> object:
    """The module of that name, if the host has loaded it. It is never imported here: whoever can
    publish a flow names its entrypoints, and importing runs a module's top level."""
    if (found := sys.modules.get(module)) is not None:
        return found
    if module in FAILED:
        why = "the runner was started with this module and could not import it: " + FAILED[module]
    else:
        why = "the runner has not loaded this module: name it when the worker's runner is started"
    # The name last: it is the flow's, and a long reason loses its end.
    raise LookupError(f"{why}: `{module}`")


def _resolve(entrypoint: str) -> tuple[Callable[..., object], dict[str, object]]:
    module, _, name = entrypoint.partition(":")
    target = _loaded(module)
    for part in name.split("."):
        # Static: a module's __getattr__, a property or a metaclass would run user code.
        target = inspect.getattr_static(target, part)
        if isinstance(target, staticmethod):
            target = target.__func__
    # `task(fn)` without the decorator leaves `fn` itself in the module, under its own name.
    fn = target.fn if isinstance(target, Task) else target
    if not inspect.isfunction(fn):
        raise LookupError(f"`{entrypoint}` is not a Python task")
    if fn not in TASK_FUNCTIONS:
        raise LookupError(
            f"`{entrypoint}` is not a task: only functions made tasks with `task` run"
        )
    if (
        inspect.iscoroutinefunction(fn)
        or inspect.isgeneratorfunction(fn)
        or inspect.isasyncgenfunction(fn)
    ):
        raise LookupError(
            f"`{entrypoint}`: a task is a plain function, not `async def` or a generator"
        )
    hints = typing.get_type_hints(fn)
    for parameter in [*inspect.signature(fn).parameters, "return"]:
        if parameter not in hints:
            raise UnsupportedTypeError(f"`{parameter}` of `{entrypoint}` has no type")
        if hints[parameter] not in (None, types.NoneType):
            describe(unref(hints[parameter])[0])
    return fn, hints


def _run(
    agent: "_Agent",
    fn: Callable[..., object],
    hints: dict[str, object],
    start: Message,
    logged: bool = False,
) -> Message:
    if logged:
        # To stderr, unless a module of the flow has set up logging at import.
        logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    returns, inline = unref(hints["return"])
    tables: list[_Rows] = []
    try:
        schema = None if inline else _schema(returns)
        bound = _arguments(agent, fn, hints, start["inputs"], tables)
    except (_UnfitError, _RetryError) as error:
        # A later input failed: the tables already opened are not read.
        for table in tables:
            table.close()
        _trace(logged)
        return _failure(retry=isinstance(error, _RetryError), reason=str(error))
    runtime.enter(
        runtime.Context(
            attempt=start["attempt"],
            idempotency_key=start["idempotency_key"],
            partition=start["partition"],
            params=start["params"],
        ),
        start.get("secrets", {}),
    )
    try:
        value = fn(*bound.args, **bound.kwargs)
        answer = _answer(agent, returns, schema, value)
    except (_UnfitError, _RetryError) as error:
        _trace(logged)
        answer = _failure(retry=isinstance(error, _RetryError), reason=str(error))
    except BaseException as error:  # noqa: BLE001 - whatever the task raises fails the attempt
        _trace(logged)
        answer = _failure(retry=True, reason=_reason(error))
    finally:
        for table in tables:
            table.close()
    # The runner's own verdict on an input stands even if the task caught what its rows raised.
    verdict = next((table.verdict for table in tables if table.verdict is not None), None)
    if verdict is None:
        return answer
    if logged:
        # Its traceback is there only if the task let it pass.
        with contextlib.suppress(Exception):
            print(verdict["failure"]["reason"], file=sys.stderr)
    return verdict


def _trace(logged: bool) -> None:
    """The exception being handled, with its traceback, into the attempt's own log."""
    if logged:
        # The task may have closed or replaced either stream: that must not cost it its answer.
        with contextlib.suppress(Exception):
            sys.stdout.flush()  # what it printed last comes before
        with contextlib.suppress(Exception):
            traceback.print_exc()


def _answer(agent: "_Agent", returns: object, schema: Message | None, value: object) -> Message:
    """The result for what the function returned, stored first if it is declared Ref[...]. A
    function that returns rows lazily, from an input's rows say, runs on in here."""
    if returns in (None, types.NoneType):
        return {"result": {"outputs": []}}
    if schema is None:
        return {"result": {"outputs": [{"name": OUTPUT, "value": _encode(returns, value)}]}}
    _store(agent, schema, value)
    return {"result": {"outputs": [{"name": OUTPUT, "schema": schema}]}}


def _schema(returns: object) -> Message:
    """What the agent is told of an output it stored: the codec and the declared type. Known
    before the function runs, so one over the core's bound fails the task before its code runs."""
    descriptor = describe(returns)
    codec = TABLE_CODEC if descriptor["kind"] == "table" else VALUE_CODEC
    return _within_bound(OUTPUT, {"codec": codec, "type": descriptor})


def _within_bound(name: str, schema: Message) -> Message:
    size = len(_dumps(schema).encode())
    if size > SCHEMA_MAX:
        raise _UnfitError(
            f"the schema of output `{name}` is {size} bytes of JSON, more than the "
            f"{SCHEMA_MAX} the platform keeps"
        )
    return schema


def _store(agent: "_Agent", schema: Message, value: object) -> None:
    """Writes the value to storage through a URL the agent gives. The rows of a table go to an
    unnamed temporary file one at a time, so they are never all in memory, and the file is gone
    however the process ends."""
    descriptor = schema["type"]
    with tempfile.TemporaryFile() as file:
        if descriptor["kind"] == "table":
            row = {"kind": "record", "fields": descriptor["columns"]}
            try:
                rows = iter(typing.cast(Iterable[object], value))
            except TypeError:
                raise _UnfitError(
                    f"a table is returned as an iterable of rows, not {type(value).__name__}"
                ) from None
            for number, item in enumerate(rows):
                file.write(_json_text(row, item, f"row {number}") + b"\n")
        else:
            file.write(_json_text(descriptor, value, "the return value"))
        _upload(agent, OUTPUT, file, file.tell())


class _Body(typing.Protocol):
    """What a request's body is read from, rewound before each try."""

    def seek(self, position: int, /) -> int: ...

    def read(self, most: int = -1, /) -> bytes: ...


class _Exactly:
    """The first `size` bytes of a file, as the body of a request that declares as many. A file that
    has grown is not sent past them. One that has shrunk ends the request at once, saying `short`,
    instead of leaving the store to wait for the rest."""

    def __init__(self, file: typing.IO[bytes], size: int, short: str) -> None:
        self._file, self._size, self._short = file, size, short
        self._left = size

    def seek(self, position: int) -> int:
        self._left = self._size - position
        return self._file.seek(position)

    def read(self, most: int = -1) -> bytes:
        part = self._file.read(self._left if most < 0 else min(most, self._left))
        if not part and self._left:
            raise _RetryError(self._short)
        self._left -= len(part)
        return part


def _upload(agent: "_Agent", name: str, file: _Body, size: int) -> None:
    url = agent.url("write_url", "output", name)
    connection, _ = _call("PUT", url, f"the upload of output `{name}`", (file, size))
    connection.close()


def _arguments(
    agent: "_Agent",
    fn: Callable[..., object],
    hints: dict[str, object],
    inputs: list[Message],
    tables: list["_Rows"],
) -> inspect.BoundArguments:
    """The function's arguments. Every input is checked before any is read from storage: one
    that does not fit fails the task before anything else is asked."""
    signature = inspect.signature(fn)
    values: dict[str, object] = {}
    stored: list[tuple[str, object, Message]] = []
    for given in inputs:
        name = given["name"]
        if name not in signature.parameters:
            raise _UnfitError(f"input `{name}` is not a parameter of the task")
        annotation, inline = unref(hints[name])
        if "ref" in given:
            if inline:
                raise _UnfitError(
                    f"input `{name}` is passed by reference, but its parameter is not Ref[...]"
                )
            _check_stored(name, annotation, given["ref"])
            stored.append((name, annotation, given["ref"]))
        elif not inline:
            raise _UnfitError(f"input `{name}` is declared Ref[...] but came inline")
        else:
            values[name] = _decode(annotation, given["value"], f"input `{name}`")
    for name, annotation, ref in stored:
        values[name] = _fetch(agent, name, annotation, ref, tables)
    only = inspect.Parameter.POSITIONAL_ONLY
    params = signature.parameters.values()
    args = [values.pop(p.name) for p in params if p.kind is only and p.name in values]
    try:
        return signature.bind(*args, **values)
    except TypeError as error:
        raise _UnfitError(f"the inputs do not match the task's parameters: {error}") from error


def _decode(annotation: object, value: object, where: str) -> object:
    """The value of the declared type that the compiler would write as `value`."""
    origin, args = typing.get_origin(annotation), typing.get_args(annotation)
    if origin in (typing.Union, types.UnionType):
        inner = next(arg for arg in args if arg is not types.NoneType)
        return None if value is None else _decode(inner, value, where)
    if annotation is dict or origin is dict:
        return _mapping(args, value, where)
    if origin is list and type(value) is list:
        return [_decode(args[0], item, f"{where}, item {n}") for n, item in enumerate(value)]
    if origin is Table:
        raise _UnfitError(f"{where} is a table, which travels only by reference, as Ref[...]")
    if annotation in SCALARS:
        return _scalar(annotation, value, where)
    if isinstance(annotation, type) and issubclass(annotation, enum.Enum):
        return _member(annotation, value, where)
    if isinstance(annotation, type) and origin is None and type(value) is dict:
        return _record(annotation, value, where)
    raise _UnfitError(f"{where}: expected {_expected(annotation)}, got {_json_kind(value)}")


def _mapping(args: tuple[object, ...], value: object, where: str) -> object:
    if len(args) < 2 or args[1] in PLAIN_JSON:  # noqa: PLR2004 - key and value
        return value  # JSON: nothing declared inside to decode by
    if type(value) is not dict:
        raise _UnfitError(f"{where}: expected a mapping, got {_json_kind(value)}")
    return {key: _decode(args[1], item, f"{where}, key {key!r}") for key, item in value.items()}


def _member(kind: type[enum.Enum], value: object, where: str) -> enum.Enum:
    # By value and JSON kind: `true` is not the member whose value is 1.
    for member in kind:
        if member.value == value and type(member.value) is type(value):
            return member
    raise _UnfitError(f"{where}: {value!r} is not one of {_expected(kind)}")


def _scalar(kind: object, value: object, where: str) -> object:
    if kind is bytes:
        raise _UnfitError(f"{where}: bytes have no JSON form yet")
    if kind is float and isinstance(value, int | float) and not isinstance(value, bool):
        return float(value)
    if kind is int and type(value) is int and value in I64:
        return value
    if kind in (str, bool) and type(value) is kind:
        return value
    if kind in (date, datetime, Decimal) and isinstance(value, str):
        with contextlib.suppress(ValueError, InvalidOperation):
            parsed = Decimal(value) if kind is Decimal else _iso(kind).fromisoformat(value)
            # Only the form the compiler writes: no date-only datetime, no `1_0` or spaces.
            written = str(parsed) if isinstance(parsed, Decimal) else parsed.isoformat()
            if type(parsed) is kind and written == value:
                return parsed
    raise _UnfitError(f"{where}: expected {_expected(kind)}, got {_json_kind(value)}")


def _iso(kind: object) -> type[date]:
    assert kind is date or kind is datetime
    return kind


def _record(record: type, value: dict[str, object], where: str) -> object:
    """A Schema or dataclass from an object. Fields it does not name are left out; a missing
    optional field is None."""
    fields: dict[str, object] = {}
    for name, hint in typing.get_type_hints(record).items():
        if name in value:
            fields[name] = _decode(hint, value[name], f"{where}, field `{name}`")
        elif describe(hint)["kind"] == "optional":
            fields[name] = None
        else:
            raise _UnfitError(f"{where}: field `{name}` is missing")
    try:
        return record(**fields)
    except Exception as error:  # noqa: BLE001 - its own __init__ or __post_init__ refuses the value
        raise _UnfitError(
            f"{where}: `{record.__qualname__}` cannot be made: {_reason(error)}"
        ) from None


def _encode(annotation: object, value: object) -> object:
    """The return value as JSON, written as the compiler writes constants."""
    descriptor = describe(annotation)
    if descriptor["kind"] == "table":
        raise _UnfitError("the output is a table, which travels only by reference, as Ref[...]")
    return _inline(descriptor, value, "the return value")


def _inline(descriptor: Descriptor, value: object, where: str) -> object:
    """A value of the declared type as it may travel inline."""
    text = _json_text(descriptor, value, where)
    if len(text) > LONGEST_VALUE:
        raise _UnfitError(
            f"{where} is {len(text)} bytes of JSON, more than the {LONGEST_VALUE} a "
            "value may have inline: declare it Ref[...] to pass it through storage"
        )
    return json.loads(text)


def _json_text(descriptor: Descriptor, value: object, where: str) -> bytes:
    """A value of the declared type as JSON text, written as the compiler writes constants."""
    if (why := fits(descriptor, value)) is not None:
        raise _UnfitError(f"{where} does not fit {render(descriptor)}: {why}")
    try:
        encoded = encode(value)
        text = _dumps(encoded).encode()
    except UnicodeEncodeError as error:
        raise _UnfitError(f"{where} holds a lone surrogate: {error}") from error
    except (TypeError, ValueError) as error:
        raise _UnfitError(f"{where} is not JSON: {error}") from error
    if too_big(encoded):
        raise _UnfitError(f"{where} holds an integer outside the 64-bit signed range")
    return text


# What the stored schema of an input may hold, read from text another task process wrote.
_UNREADABLE = (KeyError, TypeError, ValueError, AttributeError, AssertionError, RecursionError)


def _check_stored(name: str, annotation: object, ref: Message) -> None:
    """Whether what was stored for an input may be read as its parameter's type: structurally,
    as the compiler checks an edge. Asks nothing, so a mismatch fails the task before it reads."""
    where = f"input `{name}`"
    reader = describe(annotation)
    try:
        schema = json.loads(ref["schema_json"])
        codec, writer = schema["codec"], schema["type"]
        if codec not in (TABLE_CODEC, VALUE_CODEC):
            raise _UnfitError(f"{where} is stored as {codec!r}, a codec this runner cannot read")
        if (codec == TABLE_CODEC) != (writer["kind"] == "table"):
            raise _UnfitError(f"{where}: its stored schema does not parse")
        why = mismatch(reader, writer)
        if why is None and (reader["kind"] == "table") != (codec == TABLE_CODEC):
            why = f"expected {render(reader)}, got {render(writer)}"
    except _UnfitError:
        raise
    except _UNREADABLE:
        raise _UnfitError(f"{where}: its stored schema does not parse") from None
    if why is not None:
        raise _UnfitError(f"{where} was stored as a type its parameter does not accept: {why}")


def _fetch(
    agent: "_Agent", name: str, annotation: object, ref: Message, tables: list["_Rows"]
) -> object:
    """An input by reference: a table as rows read as the task iterates, anything else whole."""
    url = agent.url("read_url", "input", name)
    connection, response = _call("GET", url, f"the download of input `{name}`")
    if typing.get_origin(annotation) is Table:
        tables.append(
            _Rows(name, typing.get_args(annotation)[0], ref["size"], connection, response)
        )
        return tables[-1]
    try:
        body = _read_whole(name, response, ref["size"])
    finally:
        connection.close()
    try:
        value = json.loads(body)
    except (ValueError, RecursionError):
        raise _UnfitError(f"input `{name}`: what storage holds is not JSON") from None
    return _decode(annotation, value, f"input `{name}`")


def _read_whole(name: str, response: typing.BinaryIO, size: int) -> bytes:
    """The body of a non-table input, which must be `size` bytes. One byte past it is enough
    to know the body is not what the reference says, so no more is read."""
    try:
        body = response.read(size + 1)
    except (OSError, http.client.HTTPException) as error:
        raise _RetryError(_lost(name, error)) from None
    if len(body) != size:
        raise _RetryError(_wrong_size(name, len(body), size))
    return body


class _Rows:
    """The rows of a table input, each decoded and checked as the task iterates: they are never
    all in memory. What goes wrong is kept as the runner's verdict, which stands even if the task
    catches what was raised."""

    def __init__(
        self,
        name: str,
        row: object,
        size: int,
        connection: http.client.HTTPConnection | typing.BinaryIO,
        response: typing.BinaryIO,
    ) -> None:
        self.verdict: Message | None = None
        self._connection = connection
        self._rows = self._read(name, row, size, response)

    def __iter__(self) -> "_Rows":
        return self

    def __next__(self) -> object:
        try:
            return next(self._rows)
        except (_UnfitError, _RetryError) as error:
            if self.verdict is None:
                self.verdict = _failure(retry=isinstance(error, _RetryError), reason=str(error))
            raise

    def close(self) -> None:
        self._connection.close()

    @staticmethod
    def _read(name: str, row: object, size: int, response: typing.BinaryIO) -> Iterator[object]:
        read = 0
        for number in itertools.count():
            try:
                # Never past the reference's size: more than it is the failure, before it is read.
                line = response.readline(size - read + 1)
            except (OSError, http.client.HTTPException) as error:
                raise _RetryError(_lost(name, error)) from None
            if not line:
                break
            read += len(line)
            # Every row ends with a newline: one cut short is the store's doing, not a bad row.
            if read > size or (not line.endswith(b"\n") and read != size):
                raise _RetryError(_wrong_size(name, read, size))
            where = f"input `{name}`, row {number}"
            try:
                value = json.loads(line)
            except (ValueError, RecursionError):
                raise _UnfitError(f"{where} is not JSON") from None
            yield _decode(row, value, where)
        # A store that closes early ends the body without an error: a short table is not a table.
        if read != size:
            raise _RetryError(_wrong_size(name, read, size))


def _lost(name: str, error: BaseException) -> str:
    return f"storage stopped answering while input `{name}` was read ({type(error).__name__})"


def _wrong_size(name: str, read: int, size: int) -> str:
    """`read` is at most `size + 1`: a body longer than its reference is not read further."""
    told = f"more than {size}" if read > size else str(read)
    return f"storage gave {told} bytes of input `{name}`, whose reference says {size}"


def _program(entrypoint: str) -> tuple[list[str], str]:
    """The command of a command task and the file of its program, found as a shell finds it. None of
    it runs."""
    written = json.loads(entrypoint)
    command = written.get("command")
    # One that names an image is not for this worker's own programs; the agent forks none for it.
    if not (
        list(written) == ["command"]
        and isinstance(command, list)
        and command
        and all(isinstance(part, str) for part in command)
    ):
        raise LookupError(f"the entrypoint is not a command: {entrypoint}")
    found = shutil.which(command[0])
    if found is None:
        raise LookupError(
            f"`{command[0]}` is not a program here: a command's program is in the pool's image, "
            "on PATH or at the path given"
        )
    # The command runs in another directory, where a relative path would name something else.
    return command, str(Path(found).absolute())


def _run_command(
    agent: "_Agent", command: list[str], program: str, start: Message, logged: bool
) -> Message:
    """Runs a command task's command in a directory of the attempt's own, and answers for it."""
    directory, why = None, ""
    try:
        directory = _attempt_directory()
        inside, out = directory / "in", directory / "out"
        inside.mkdir()
        out.mkdir()
        for given in start["inputs"]:
            _input_file(agent, inside, given)
        environment = os.environ | {
            # The number of this arrangement of files and variables. A change that a program
            # written for it could not live with gets the next number.
            "OSTRO_CONTRACT": "1",
            "OSTRO_IN": str(inside),
            "OSTRO_OUT": str(out),
            "OSTRO_ATTEMPT": str(start["attempt"]),
            "OSTRO_IDEMPOTENCY_KEY": start["idempotency_key"],
        }
        for name in ("OSTRO_PARTITION", "OSTRO_SECRETS_IN"):
            environment.pop(name, None)
        if start["partition"] is not None:
            environment["OSTRO_PARTITION"] = start["partition"]
        if secrets := start.get("secrets"):
            # Files and no variables: a program shows those to whatever it starts, and to every
            # other process of this user.
            environment["OSTRO_SECRETS_IN"] = str(_secret_files(directory / "secrets", secrets))
        _flush()
        # Its output is this process's, which is the attempt's log, and its process group too, so
        # that the agent's signals reach it.
        status = subprocess.run(
            command,
            executable=program,
            cwd=directory,
            env=environment,
            stdin=subprocess.DEVNULL,
            check=False,
        ).returncode
        if status != 0:
            how = f"exited with status {status}" if status > 0 else f"was ended by signal {-status}"
            raise _RetryError(f"the command {how}")
        answer: Message = {"result": {"outputs": _manifest(agent, out, start["outputs"])}}
    except (_UnfitError, _RetryError) as error:
        why = str(error)
        answer = _failure(retry=isinstance(error, _RetryError), reason=why)
    except Exception as error:  # noqa: BLE001 - the system's: a full disk, a program it cannot start
        why = _words(error)
        answer = _failure(retry=True, reason=why)
    finally:
        if directory is not None and (stayed := _remove(directory)) is not None:
            _warn(stayed)
    if logged and why:
        # After the command's own lines, which say more than a reason can. Not cut as the reason is:
        # the agent looks in the log for whole secrets.
        with contextlib.suppress(Exception):
            print(why, file=sys.stderr)
    return answer


def _secret_files(directory: Path, secrets: dict[str, str]) -> Path:
    """A file for each, which goes with the attempt's directory."""
    directory.mkdir(mode=0o700)
    for name, text in secrets.items():
        file = os.open(directory / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(file, "w", encoding="utf-8", newline="") as opened:
            opened.write(text)
    return directory


def _work() -> Path | None:
    """Where command tasks have their directories; None without an agent's directory."""
    agent = os.environ.get(AGENT_DIR)
    return None if agent is None else Path(agent).absolute() / "work"


def _attempt_directory() -> Path:
    """A new directory for one attempt, its user's alone, locked while this process lives."""
    work = _work()
    if work is not None:
        work.mkdir(mode=0o700, parents=True, exist_ok=True)
    # Named for this process, so that the host knows whose it is once it has reaped it.
    prefix = f"ostro-{os.getpid()}."
    # Resolved, so that what is under it is told by its path alone.
    directory = Path(os.path.realpath(tempfile.mkdtemp(prefix=prefix, dir=work)))
    fcntl.flock(os.open(directory, os.O_RDONLY), fcntl.LOCK_EX)
    return directory


def _in_work(pattern: str) -> list[Path]:
    work = _work()
    if work is None:
        return []
    # There may be none yet; and whatever is wrong with it must not stop the Python tasks.
    with contextlib.suppress(OSError):
        return list(work.glob(pattern))
    return []


def _empty_work() -> None:
    """Removes what killed processes of an earlier host left. A host may start again while a task of
    the one before still runs: that task holds the lock on its directory, which stays."""
    for left in _in_work("*"):
        _discard_aloud(left)


def _remove_left(
    agent: socket.socket, left: dict[Path, tuple[int, float]], removers: set[int]
) -> None:
    """Removes the directories that reaped task processes left, each once its process group is
    empty: a command that outlives its task process works there for the agent's grace."""
    for directory, (group, until) in list(left.items()):
        if not _has_members(group):
            with contextlib.suppress(OSError):  # no process to be had: tried again at the next turn
                removers.add(_remove_aside(agent, directory))
                del left[directory]
        elif time.monotonic() >= until:
            del left[directory]
            _warn(f"left for the next start, a process of its task still runs: {str(directory)!r}")


def _has_members(group: int) -> bool:
    try:
        os.killpg(group, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass  # it has, if none that may be signalled
    return True


def _remove_aside(agent: socket.socket, directory: Path) -> int:
    """Removes it in a process of its own, which then ends: a large tree takes seconds, and the host
    would start no task meanwhile."""
    _flush()
    pid = os.fork()
    if pid == 0:
        try:
            signal.set_wakeup_fd(-1)
            signal.signal(signal.SIGCHLD, signal.SIG_DFL)
            agent.close()
            _discard_aloud(directory)
        finally:
            os._exit(0)
    return pid


def _discard_aloud(left: Path) -> None:
    if (why := _discard(left)) is not None:
        _warn(why)


def _warn(line: str) -> None:
    """A line about a removal. One that cannot be written, as to a full disk, ends nothing."""
    with contextlib.suppress(Exception):
        print(line, file=sys.stderr, flush=True)


def _discard(left: Path) -> str | None:
    """Removes what a task process left in `work`, unless one that lives holds it. What to say if
    some of it stays."""
    try:
        if left.is_symlink() or not left.is_dir():
            left.unlink(missing_ok=True)
            return None
        try:
            held = os.open(left, os.O_RDONLY)
        except PermissionError:  # its command shut it
            _give_back(left)
            held = os.open(left, os.O_RDONLY)
        try:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return _remove(left)
        finally:
            os.close(held)
    except BlockingIOError:
        return None  # its task lives
    except OSError as error:
        return f"cannot remove {str(left)!r}: {error}"


def _remove(directory: Path) -> str | None:
    """Removes an attempt's directory; what to say if some of it stays. A command may leave
    directories that give no permission to write or to list, as Go's module cache does: that is
    given back first."""
    stayed: list[str] = []
    try:
        shutil.rmtree(directory, ignore_errors=True)
        if not os.path.lexists(directory):
            return None
        if not directory.is_symlink():  # a walk would follow it
            _give_back(directory)
            for path, names, _ in os.walk(directory):  # each is changed before the walk lists it
                for name in names:
                    _give_back(Path(path) / name)
        shutil.rmtree(
            directory,
            onexc=lambda _, path, error: stayed.append(f"{str(path)!r}: {_reason(error)}"),
        )
    except RecursionError:  # rmtree goes down a tree by calling itself
        stayed.append(f"{str(directory)!r}: it is nested too deeply")
    return f"cannot remove an attempt's directory: {stayed[0]}" if stayed else None


def _give_back(path: Path) -> None:
    """Gives a directory's user every permission on it again; a link to one is left alone."""
    with contextlib.suppress(OSError):
        mode = path.lstat().st_mode
        if stat.S_ISDIR(mode):
            path.chmod(stat.S_IMODE(mode) | stat.S_IRWXU)


def _input_file(agent: "_Agent", directory: Path, given: Message) -> None:
    """One input as a file: `x.json` holds an inline value; an input by reference is `x`, the
    object's bytes as they are, beside `x.ref.json`, which holds what was said of it."""
    name = given["name"]
    if not name.isidentifier():
        raise _UnfitError(f"input `{name}` is not a name, so it can be no file")
    if "ref" not in given:
        (directory / f"{name}.json").write_bytes(_json_file(given["value"]))
        return
    ref = dict(given["ref"])
    try:
        ref["schema"] = json.loads(ref.pop("schema_json"))
    except (ValueError, RecursionError):
        raise _UnfitError(f"input `{name}`: its stored schema does not parse") from None
    (directory / f"{name}.ref.json").write_bytes(_json_file(ref))
    url = agent.url("read_url", "input", name)
    connection, response = _call("GET", url, f"the download of input `{name}`")
    try:
        with (directory / name).open("wb") as file:
            _save(name, response, ref["size"], file)
    finally:
        connection.close()


def _json_file(value: object) -> bytes:
    # A lone surrogate, which UTF-8 has no form for, comes out as the escape JSON has for it.
    return _dumps(value).encode(errors="backslashreplace")


def _save(name: str, response: typing.BinaryIO, size: int, file: typing.IO[bytes]) -> None:
    """As `_read_whole`, a part at a time into a file."""
    read = 0
    while True:
        try:
            part = response.read(min(CHUNK, size + 1 - read))
        except (OSError, http.client.HTTPException) as error:
            raise _RetryError(_lost(name, error)) from None
        read += len(part)
        if not part or read > size:
            break
        file.write(part)
    if read != size:
        raise _RetryError(_wrong_size(name, read, size))


def _manifest(agent: "_Agent", out: Path, declared: list[Message]) -> list[Message]:
    """The outputs to answer with, as the command's manifest names them; one declared by reference
    is stored first."""
    if not os.path.lexists(out / MANIFEST):
        if not declared:
            return []
        raise _RetryError(f"it wrote no manifest at $OSTRO_OUT/{MANIFEST}")
    manifest = _read_manifest(out)
    entries = manifest.get("outputs") if isinstance(manifest, dict) else None
    if not isinstance(entries, dict):
        raise _RetryError('its manifest does not parse: it is not {"outputs": {...}}')
    for name in entries.keys() - {output["name"] for output in declared}:
        raise _RetryError(
            f"its manifest names the output `{name}`, which the task does not declare"
        )
    answers = []
    for output in declared:
        name = output["name"]
        if name not in entries:
            raise _RetryError(f"its manifest lacks the output `{name}`")
        answers.append(_output(agent, out, name, output["inline"], entries[name]))
    return answers


def _read_manifest(out: Path) -> object:
    try:
        opened = _open_under(out, MANIFEST)
        if opened is None:
            raise ValueError("it is not a file")
        file, size = opened
        with file:
            if size > MANIFEST_MAX:
                raise _RetryError(
                    f"its manifest is {size} bytes, more than the {MANIFEST_MAX} one may have"
                )
            text = file.read(size + 1)
        if len(text) != size:
            raise ValueError("its file changed while it was read")
        return json.loads(text)
    except (OSError, ValueError, RecursionError) as error:
        raise _RetryError(f"its manifest does not parse: {error}") from None


def _open_under(out: Path, file: str) -> tuple[typing.IO[bytes], int] | None:
    """The regular file that `file` names under `out`, opened once, and its size: what is checked is
    what is read. None where it names something else. Links are resolved first, and the path is then
    followed from `out` through no link at all, without waiting for a pipe's writer."""
    path = Path(os.path.realpath(out / file))
    if not path.is_relative_to(out):
        raise _RetryError(f"the file `{file}` is not under its out directory")
    held = os.open(out, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in path.relative_to(out).parts:
            below = os.open(part, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=held)
            os.close(held)
            held = below
        status = os.fstat(held)
        if not stat.S_ISREG(status.st_mode):
            return None
        opened, held = os.fdopen(held, "rb"), -1
        return opened, status.st_size
    finally:
        if held >= 0:
            os.close(held)


def _output(agent: "_Agent", out: Path, name: str, inline: bool, entry: object) -> Message:
    """One output of a command, from its manifest entry."""
    fields = entry if isinstance(entry, dict) else {}
    if inline:
        if fields.keys() != {"value"}:
            raise _RetryError(f'output `{name}` is inline: its manifest entry is {{"value": ...}}')
        try:
            # The agent is told no type of an output, so this is the check of any JSON value.
            value = _inline({"kind": "json"}, fields["value"], f"the value of `{name}`")
        except _UnfitError as error:
            raise _RetryError(str(error)) from None
        except RecursionError:
            raise _RetryError(f"the value of `{name}` is nested too deeply") from None
        return {"name": name, "value": value}
    file, schema = fields.get("file"), fields.get("schema")
    if fields.keys() != {"file", "schema"} or not (
        isinstance(file, str) and isinstance(schema, dict)
    ):
        raise _RetryError(
            f"output `{name}` is by reference: its manifest entry is "
            '{"file": ..., "schema": {...}}'
        )
    _store_file(agent, out, name, file, schema)
    return {"name": name, "schema": schema}


def _store_file(agent: "_Agent", out: Path, name: str, file: str, schema: Message) -> None:
    """Writes to storage the file a command's manifest names for an output, as it is."""
    try:
        _within_bound(name, schema)
    except _UnfitError as error:
        raise _RetryError(str(error)) from None
    except (ValueError, RecursionError) as error:  # a lone surrogate, say, or NaN
        raise _RetryError(f"the schema of output `{name}` is not JSON: {error}") from None
    try:
        opened = _open_under(out, file)
    except FileNotFoundError:
        opened = None
    except (OSError, ValueError) as error:  # not to be read, or no path at all
        raise _RetryError(f"cannot read the file of output `{name}`: {error}") from None
    if opened is None:
        raise _RetryError(f"it wrote no file at $OSTRO_OUT/{file}")
    body, size = opened
    changed = (
        f"the file of output `{name}` changed while it was read: the command must not exit before "
        "what it started has finished writing"
    )
    with body:
        _upload(agent, name, _Exactly(body, size, changed), size)
        if os.fstat(body.fileno()).st_size != size:
            raise _RetryError(changed)


class _Agent:
    """The task process's connection after `start`. One request at a time: each is answered
    before the next is sent, and nothing else is asked."""

    def __init__(self, sock: socket.socket, answers: "queue.Queue[bytes]") -> None:
        self._sock, self._answers = sock, answers

    def url(self, kind: str, field: str, name: str) -> str:
        """The URL the agent gives for `{kind: {field: name}}`. Never logged or put in an error:
        it is a credential for as long as it works."""
        _say(self._sock, {kind: {field: name}})
        asked = f"a URL for {field} `{name}`"
        try:
            line = self._answers.get(timeout=ANSWER_WAIT)
        except queue.Empty:
            raise _RetryError(f"the agent did not answer {asked} within {ANSWER_WAIT} s") from None
        try:
            message = json.loads(line)
        except (ValueError, RecursionError):
            message = None
        if isinstance(message, dict) and len(message) == 1:
            given, refused = message.get(kind), message.get("refused")
            if (
                isinstance(given, dict)
                and given.keys() == {field, "url"}
                and given[field] == name
                and isinstance(given["url"], str)
            ):
                return given["url"]
            if isinstance(refused, dict) and isinstance(refused.get("reason"), str):
                raise _UnfitError(f"the agent refused {asked}: {refused['reason']}")
        # Not quoted: it may hold a URL.
        raise _UnfitError(
            f"the agent answered {asked} with a line this runner does not know; "
            "the agent may be of another version"
        )


def _call(
    method: str, url: str, what: str, body: tuple[_Body, int] | None = None
) -> tuple[http.client.HTTPConnection | typing.BinaryIO, typing.BinaryIO]:
    """The store's 2xx answer to one request through a URL the agent gave, and its connection,
    which the caller closes. No answer or a 5xx is tried again with the same URL; any other
    status is not, since the same request would get it again. Only `Host` and, for a body,
    `Content-Length` are sent: the store refuses an unsigned `x-amz-` header. A failure names
    `what`, never the URL. An agent that keeps values as files gives the URL of one: that file is
    both the answer and what the caller closes."""
    if url.startswith("file:"):
        file = _call_file(url, what, body)
        return file, file
    why = ""
    for pause in (*PAUSES, None):
        connection = None
        try:
            # Inside: a malformed URL is the store request's failure like any other, told by type.
            parts = urllib.parse.urlsplit(url)
            target = parts.path + (f"?{parts.query}" if parts.query else "")
            connection = http.client.HTTPConnection(parts.netloc, timeout=HTTP_WAIT)
            response = _request(connection, method, target, body)
        except (OSError, ValueError, http.client.HTTPException) as error:
            # The type only: the message of some, such as InvalidURL, quotes the URL.
            if connection is None:
                why = f"a URL that cannot be used ({type(error).__name__})"
                break  # nothing was sent, and the same URL fails the same way
            connection.close()
            why = f"no answer ({type(error).__name__})"
        else:
            if 200 <= response.status < 300:  # noqa: PLR2004 - HTTP's success range
                return connection, response
            connection.close()
            why = f"status {response.status}"
            if response.status < 500:  # noqa: PLR2004 - HTTP's server errors
                break
        if pause is not None:
            time.sleep(pause)
    raise _RetryError(f"storage failed {what}: {why}")


def _call_file(url: str, what: str, body: tuple[_Body, int] | None) -> typing.BinaryIO:
    """As `_call`, of a file: written if there is a body, else opened. Tried once: an error of a
    disk does not pass in the time of a few tries."""
    file: typing.BinaryIO | None = io.BytesIO()
    try:
        # The bytes of the path as they are, whatever the locale's encoding is.
        path = Path(os.fsdecode(urllib.parse.unquote_to_bytes(urllib.parse.urlsplit(url).path)))
        if body is None:
            file = _open_regular(path)
        else:
            _write_whole(path, body[0])
    except (OSError, ValueError) as error:  # by its type only: its message quotes the path
        raise _RetryError(f"storage failed {what}: no answer ({type(error).__name__})") from None
    if file is None:
        raise _RetryError(f"storage failed {what}: status 404")
    return file


def _open_regular(path: Path) -> typing.BinaryIO | None:
    """The file at `path`, None if there is none. Looked at first: a pipe's open would wait."""
    try:
        return path.open("rb") if stat.S_ISREG(path.lstat().st_mode) else None
    except FileNotFoundError:
        return None


def _write_whole(path: Path, body: _Body) -> None:
    """Under another name until it is whole, so that what is at `path` is never a part."""
    part = path.with_name(f"{path.name}.part")
    # Whatever is there already, a link say, is not this upload's: neither written to nor removed.
    file = part.open("xb")
    try:
        with file:
            body.seek(0)
            shutil.copyfileobj(body, file)
        part.replace(path)
    finally:
        with contextlib.suppress(OSError):  # gone once it is whole; else why it is not is told
            part.unlink()


def _request(
    connection: http.client.HTTPConnection,
    method: str,
    target: str,
    body: tuple[_Body, int] | None,
) -> http.client.HTTPResponse:
    connection.putrequest(method, target, skip_accept_encoding=True)
    if body is not None:
        connection.putheader("Content-Length", str(body[1]))
    connection.endheaders()
    if body is not None:
        body[0].seek(0)
        try:
            connection.send(body[0])
        except _RetryError:  # it cannot be sent whole, which is not the store's doing
            connection.close()
            raise
    return connection.getresponse()


def _expected(annotation: object) -> str:
    try:
        return render(describe(annotation))
    except UnsupportedTypeError:
        return str(annotation)


def _json_kind(value: object) -> str:
    return "null" if value is None else type(value).__name__


def _failure(*, retry: bool, reason: str) -> Message:
    return {"failure": {"retry": retry, "reason": _bounded(reason)}}


def _reason(error: BaseException) -> str:
    return _bounded(_words(error))


def _words(error: BaseException) -> str:
    try:
        message = str(error)
    except Exception:  # noqa: BLE001 - a task's own exception type may fail to print
        message = "<unprintable>"
    return f"{type(error).__name__}: {message}"


def _bounded(text: str) -> str:
    """At most LONGEST_REASON bytes of UTF-8, cut between characters. A lone surrogate becomes
    `?`: it has no UTF-8 form."""
    return text.encode(errors="replace")[:LONGEST_REASON].decode(errors="ignore")


def _dumps(message: object) -> str:
    return json.dumps(message, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _say(sock: socket.socket, message: Message) -> None:
    sock.sendall(_dumps(message).encode() + b"\n")


def _line(sock: socket.socket, size: int = CHUNK) -> bytes | None:
    """The next line, or None at the end. Nothing after its newline is taken, and at most `size`
    bytes are copied at a time: the host reads one, so that the next line, which may be a `fork`
    with another attempt's id, is never in its memory when it forks."""
    parts = []
    while True:
        peeked = sock.recv(size, socket.MSG_PEEK)
        if not peeked:
            return None
        end = peeked.find(b"\n") + 1
        parts.append(sock.recv(end or len(peeked)))
        if end:
            return b"".join(parts)


def _wait_for_close(sock: socket.socket) -> None:
    with contextlib.suppress(OSError):
        while sock.recv(CHUNK):
            pass


def _listen(sock: socket.socket, answers: "queue.Queue[bytes]", command: bool) -> None:
    """Takes every line the agent says after `start`, for the request waiting for its answer. The
    socket's close ends the process, also while the function runs. A command task's process leads a
    group that holds its command and what that started: the whole group goes."""
    with contextlib.suppress(OSError):
        while (line := _line(sock)) is not None:
            answers.put(line)
    if command and os.getpgrp() == os.getpid():  # never a group of another's
        with contextlib.suppress(OSError):
            os.killpg(0, signal.SIGKILL)
            threading.Event().wait()  # an exit now can be over before the signal is delivered
    os._exit(0)


if __name__ == "__main__":
    host(sys.argv[1:])
