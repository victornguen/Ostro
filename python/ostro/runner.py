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
"""

import contextlib
import enum
import importlib
import inspect
import io
import json
import os
import select
import signal
import socket
import sys
import threading
import traceback
import types
import typing
from collections.abc import Callable, Iterable
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, NoReturn

from . import runtime
from .authoring import Task
from .compiler import I64, OUTPUT, encode, too_big
from .types import PLAIN_JSON, SCALARS, Table, UnsupportedTypeError, describe, fits, render, unref

SOCKET = "OSTRO_RUNNER_SOCKET"
# Larger values travel by reference, through object storage.
LONGEST_VALUE = 4096
LONGEST_REASON = 2000
CHUNK = 65536
# stdin, stdout and stderr: a task's output goes where the agent sent the host's.
KEPT = 3
WAITS = "values by reference wait for the data plane"

type Message = dict[str, Any]


class _UnfitError(ValueError):
    """A value the declared types do not allow: a retry would get the same."""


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
        _fork(agent, fork["id"], fork["entrypoint"])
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


def _fork(agent: socket.socket, id: str, entrypoint: str) -> None:
    _flush()  # or the child would write the host's pending output again
    pid = os.fork()
    if pid == 0:
        _child(agent, id, entrypoint)
    # The child sets it too; whichever is first, it holds before the agent hears the pid.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.setpgid(pid, pid)
    _say(agent, {"forked": {"id": id, "pid": pid}})


def _child(host_connection: socket.socket, id: str, entrypoint: str) -> NoReturn:
    code = 0
    try:
        os.setpgid(0, 0)
        signal.set_wakeup_fd(-1)
        signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        host_connection.close()
        _silence_inherited()
        # A task ended by a signal never flushes: each line it prints is written as it goes.
        if isinstance(sys.stdout, io.TextIOWrapper):
            sys.stdout.reconfigure(line_buffering=True)
        _task(id, entrypoint)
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


def _task(id: str, entrypoint: str) -> None:
    agent = socket.socket(socket.AF_UNIX)
    agent.connect(os.environ[SOCKET])
    _say(agent, {"hello": {"id": id}})
    try:
        fn, hints = _resolve(entrypoint)
    except BaseException as error:  # noqa: BLE001 - importing runs user code
        _say(agent, {"broken": {"reason": _reason(error)}})
        _wait_for_close(agent)
        return
    _say(agent, {"ready": {}})
    line = _line(agent)
    if line is None:
        return
    start = json.loads(line)["start"]
    # From here the socket's close ends the process, also while the function runs.
    threading.Thread(target=_exit_on_close, args=(agent,), daemon=True).start()
    answer = _run(fn, hints, start)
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


def _run(fn: Callable[..., object], hints: dict[str, object], start: Message) -> Message:
    returns, inline = unref(hints["return"])
    try:
        if not inline:
            raise _UnfitError(f"the output is declared Ref[...]: {WAITS}")
        bound = _arguments(fn, hints, start["inputs"])
    except _UnfitError as error:
        return _failure(retry=False, reason=str(error))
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
    except BaseException as error:  # noqa: BLE001 - whatever the task raises fails the attempt
        return _failure(retry=True, reason=_reason(error))
    if returns in (None, types.NoneType):
        return {"result": {"outputs": []}}
    try:
        encoded = _encode(returns, value)
    except _UnfitError as error:
        return _failure(retry=False, reason=str(error))
    return {"result": {"outputs": [{"name": OUTPUT, "value": encoded}]}}


def _arguments(
    fn: Callable[..., object], hints: dict[str, object], inputs: list[Message]
) -> inspect.BoundArguments:
    signature = inspect.signature(fn)
    values: dict[str, object] = {}
    for given in inputs:
        name = given["name"]
        if "ref" in given:
            raise _UnfitError(f"input `{name}` is passed by reference: {WAITS}")
        if name not in signature.parameters:
            raise _UnfitError(f"input `{name}` is not a parameter of the task")
        values[name] = _decode(unref(hints[name])[0], given["value"], f"input `{name}`")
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
        raise _UnfitError(f"{where} is a table, which travels by reference: {WAITS}")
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
        raise _UnfitError(f"the output is a table, which travels by reference: {WAITS}")
    if (why := fits(descriptor, value)) is not None:
        raise _UnfitError(f"the return value does not fit {render(descriptor)}: {why}")
    try:
        encoded = encode(value)
        size = len(_dumps(encoded).encode())
    except UnicodeEncodeError as error:
        raise _UnfitError(f"the return value holds a lone surrogate: {error}") from error
    except (TypeError, ValueError) as error:
        raise _UnfitError(f"the return value is not JSON: {error}") from error
    if too_big(encoded):
        raise _UnfitError("the return value holds an integer outside the 64-bit signed range")
    if size > LONGEST_VALUE:
        raise _UnfitError(
            f"the return value is {size} bytes of JSON, more than the {LONGEST_VALUE} a value "
            f"may have inline: {WAITS}"
        )
    return encoded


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


def _exit_on_close(sock: socket.socket) -> None:
    _wait_for_close(sock)
    os._exit(0)


if __name__ == "__main__":
    host(sys.argv[1:])
