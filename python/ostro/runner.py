"""The runner: runs the Python tasks of compiled flows for the agent on this machine.

`python -m ostro.runner MODULE...` is the runner host. It imports every MODULE once, connects to
the Unix socket the agent names in OSTRO_RUNNER_SOCKET and forks a task process for each attempt
the agent asks for. A task process connects on its own, gets its inputs, runs the task's
function, answers, and lives until the agent closes its socket. The agent's side of the protocol
decides its messages; they are JSON lines.

The contract for task code: importing a module has no side effects, because the host imports it
once and every task process starts from that copy. A task's code is its function's body, and it
runs only after the agent says `start`. A task's annotations are evaluated before `start`, as
they are when the flow is compiled, so they are plain types. A descriptor a module opens at
import does not work in a task: in a task process it points at /dev/null.

With storage, the agent names a file for each attempt. What the task and its subprocesses print then
goes there, and so do the traceback of a failure and what `logging` is told from INFO up.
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
import signal
import socket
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
from .authoring import Task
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
    """Trouble another attempt may not meet: storage that failed, an agent that did not answer.
    The task's own failure all the same: nothing a task process says may be the platform's."""


def host(modules: list[str]) -> None:
    for name in modules:
        try:
            importlib.import_module(name)
        except BaseException:  # noqa: BLE001 - user code; its own tasks then say why they are broken
            traceback.print_exc()
    # A child's end interrupts select() through this pipe: a no-op handler alone would not.
    wakeup, wake = os.pipe()
    os.set_blocking(wake, False)
    signal.set_wakeup_fd(wake)
    signal.signal(signal.SIGCHLD, lambda _signal, _frame: None)
    agent = socket.socket(socket.AF_UNIX)
    agent.connect(os.environ[SOCKET])
    _say(agent, {"host": {}})
    while True:
        readable, _, _ = select.select([agent.fileno(), wakeup], [], [])
        if wakeup in readable:
            os.read(wakeup, CHUNK)
        # Before any fork: a pid reaped now may be the next child's, and the agent must hear that
        # the old process ended before it hears of the new one.
        _reap(agent)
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
        _fork(agent, fork["id"], fork["entrypoint"], fork.get("log"))
    return True


def _reap(agent: socket.socket) -> None:
    while True:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if pid == 0:
            return
        # The exit code, or the negative number of the signal that ended it.
        _say(agent, {"exited": {"pid": pid, "status": os.waitstatus_to_exitcode(status)}})


def _fork(agent: socket.socket, id: str, entrypoint: str, log: str | None) -> None:
    _flush()  # or the child would write the host's pending output again
    pid = os.fork()
    if pid == 0:
        _child(agent, id, entrypoint, log)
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


def _child(host_connection: socket.socket, id: str, entrypoint: str, log: str | None) -> NoReturn:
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
        _task(id, entrypoint, logged)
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


def _task(id: str, entrypoint: str, logged: bool) -> None:
    agent = socket.socket(socket.AF_UNIX)
    agent.connect(os.environ[SOCKET])
    _say(agent, {"hello": {"id": id}})
    try:
        fn, hints = _resolve(entrypoint)
    except BaseException as error:  # noqa: BLE001 - importing runs user code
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
    threading.Thread(target=_listen, args=(agent, answers), daemon=True).start()
    if logged:
        # To stderr, unless a module of the flow has set up logging at import.
        logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    answer = _run(_Agent(agent, answers), fn, hints, start, logged)
    # Before the answer: the agent may end the process at once, and os._exit does not flush.
    _flush()
    _say(agent, answer)
    threading.Event().wait()


def _resolve(entrypoint: str) -> tuple[Callable[..., object], dict[str, object]]:
    module, _, name = entrypoint.partition(":")
    target: object = importlib.import_module(module)
    for part in name.split("."):
        # Static: a module's __getattr__, a property or a metaclass would run user code.
        target = inspect.getattr_static(target, part)
        if isinstance(target, staticmethod):
            target = target.__func__
    # `task(fn)` without the decorator leaves `fn` itself in the module, under its own name.
    fn = target.fn if isinstance(target, Task) else target
    if not inspect.isfunction(fn):
        raise LookupError(f"`{entrypoint}` is not a Python task")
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
        )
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
    schema: Message = {"codec": codec, "type": descriptor}
    size = len(_dumps(schema).encode())
    if size > SCHEMA_MAX:
        raise _UnfitError(
            f"the schema of output `{OUTPUT}` is {size} bytes of JSON, more than the "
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
        size = file.tell()
        url = agent.url("write_url", "output", OUTPUT)
        connection, _ = _call("PUT", url, f"the upload of output `{OUTPUT}`", (file, size))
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
    text = _json_text(descriptor, value, "the return value")
    if len(text) > LONGEST_VALUE:
        raise _UnfitError(
            f"the return value is {len(text)} bytes of JSON, more than the {LONGEST_VALUE} a "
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
        connection: http.client.HTTPConnection,
        response: http.client.HTTPResponse,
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
    def _read(
        name: str, row: object, size: int, response: http.client.HTTPResponse
    ) -> Iterator[object]:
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
    method: str, url: str, what: str, body: tuple[typing.IO[bytes], int] | None = None
) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse]:
    """The store's 2xx answer to one request through a URL the agent gave, and its connection,
    which the caller closes. No answer or a 5xx is tried again with the same URL; any other
    status is not, since the same request would get it again. Only `Host` and, for a body,
    `Content-Length` are sent: the store refuses an unsigned `x-amz-` header. A failure names
    `what`, never the URL."""
    why = ""
    for pause in (*PAUSES, None):
        connection = None
        try:
            # Inside: a malformed URL is the store request's failure like any other, told by type.
            parts = urllib.parse.urlsplit(url)
            target = parts.path + (f"?{parts.query}" if parts.query else "")
            connection = http.client.HTTPConnection(parts.netloc, timeout=HTTP_WAIT)
            connection.putrequest(method, target, skip_accept_encoding=True)
            if body is not None:
                connection.putheader("Content-Length", str(body[1]))
            connection.endheaders()
            if body is not None:
                body[0].seek(0)
                connection.send(body[0])
            response = connection.getresponse()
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
    try:
        message = str(error)
    except Exception:  # noqa: BLE001 - a task's own exception type may fail to print
        message = "<unprintable>"
    return _bounded(f"{type(error).__name__}: {message}")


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


def _listen(sock: socket.socket, answers: "queue.Queue[bytes]") -> None:
    """Takes every line the agent says after `start`, for the request waiting for its answer. The
    socket's close ends the process, also while the function runs."""
    with contextlib.suppress(OSError):
        while (line := _line(sock)) is not None:
            answers.put(line)
    os._exit(0)


if __name__ == "__main__":
    host(sys.argv[1:])
