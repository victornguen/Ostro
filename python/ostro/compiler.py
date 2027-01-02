"""Compiles a flow to the IR the core runs. The core trusts the IR, so everything it would refuse,
and every edge whose types do not fit, is found here and reported together."""

import dataclasses
import enum
import graphlib
import hashlib
import inspect
import json
import math
import re
import types
import typing
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal

from .authoring import Flow, Handle, Limit, LimitUse, Node, Problem, Retry, Trace, trace
from .schedule import LONGEST, ms, schedule_ir
from .types import Descriptor, UnsupportedTypeError, describe, fits, mismatch, render, unref

FORMAT = 2
# The largest flow the core accepts. The core is the authority: keep this equal to its bound.
MAX_TASKS = 4_000
U32 = 2**32 - 1  # counts are u32 in the core
# The core reads JSON integers as 64-bit signed numbers, exactly; anything wider it cannot hold.
I64 = range(-(2**63), 2**63)
LEASE = timedelta(minutes=5)
ID = re.compile(r"[A-Za-z0-9_.-]{1,250}")
SECRET = re.compile(r"[a-z][a-z0-9_-]{0,63}")
MOST_SECRETS = 32  # of one task; the core is the authority
MODES = ("warm", "pod")
RULES = ("all_success", "all_done", "any_failed")
OUTPUT = "return"
SHORT = 60  # characters of a value quoted in a message
PLAIN = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)


@dataclass(frozen=True)
class Compiled:
    ir: dict[str, object]
    limits: dict[str, int]  # capacity per limit name; the IR has no place for them
    sources: dict[str, str]  # by id of a Python task, the text its code_hash is of


class CompileError(Exception):
    def __init__(self, problems: list[str]) -> None:
        super().__init__("\n".join(problems))
        self.problems = problems


@dataclass(frozen=True)
class Typed:
    """A value's type as an edge sees it."""

    descriptor: Descriptor
    inline: bool

    def __str__(self) -> str:
        return render(self.descriptor) if self.inline else f"Ref[{render(self.descriptor)}]"


@dataclass(frozen=True)
class Signature:
    params: dict[str, Typed]
    output: Typed | None  # None: the task returns nothing


@dataclass
class Compilation:
    """One flow being compiled: what is known so far and what is wrong."""

    flow: Flow[..., object]
    trace: Trace = dataclasses.field(default_factory=Trace)
    problems: list[str] = dataclasses.field(default_factory=list)
    param_types: dict[str, Typed] = dataclasses.field(default_factory=dict)
    signatures: dict[Node, Signature] = dataclasses.field(default_factory=dict)  # good ones only
    limits: dict[str, int] = dataclasses.field(default_factory=dict)
    sources: dict[str, str] = dataclasses.field(default_factory=dict)

    def problem(self, message: str, node: Node | None = None, param: str | None = None) -> None:
        self.add(Problem(message, node.id, node.at) if node else Problem(message), param)

    def add(self, problem: Problem, param: str | None = None) -> None:
        where = f"flow `{self.flow.id}`"
        where += f", task `{problem.task}`" if problem.task else ""
        where += f" ({problem.at})" if problem.at else ""
        where += f", parameter `{param}`" if param else ""
        self.problems.append(f"{where}: {problem.message}")


def compile_flow(target: Flow[..., object], *, image: str, pool: str) -> Compiled:
    """The flow's IR and the capacities of the limits it uses. Same input, same bytes."""
    c = Compilation(target)
    for what, text in (("id", target.id), ("namespace", target.namespace)):
        if _bad_id(text):
            c.problem(f"the {what} must be 1 to 250 letters, digits, `_`, `.` or `-`, not {text!r}")
    params = _params(c)
    c.trace = trace(target)
    for problem in c.trace.problems:
        c.add(problem)
    for node in c.trace.nodes:
        signature = _signature(node, c)
        if signature is not None:
            c.signatures[node] = signature
    tasks = [_task(node, c) for node in c.trace.nodes]
    _check_graph(c)
    if len(tasks) > MAX_TASKS:
        c.problem(f"more than {MAX_TASKS} tasks")
    schedule, problems = schedule_ir(target.schedule)
    for message in problems:
        c.problem(message)
    ir: dict[str, object] = {
        "format": FORMAT,
        "id": target.id,
        "namespace": target.namespace,
        "version": "",
        "image": image,
        "pool": pool,
        "params": params,
        "schedule": schedule,
        "catch_up": _catch_up(target.catch_up, c),
        "max_active_runs": _count(target.max_active_runs, "max_active_runs", c),
        "max_active_tasks": _count(target.max_active_tasks, "max_active_tasks", c),
        "tasks": tasks,
    }
    if c.problems:
        raise CompileError(c.problems)
    ir["version"] = hashlib.sha256(canonical(ir).encode()).hexdigest()
    return Compiled(ir, c.limits, c.sources)


def canonical(ir: dict[str, object]) -> str:
    # ASCII only: a lone surrogate in a string would come out as `\ud800`, which the core refuses.
    return json.dumps(ir, sort_keys=True, separators=(",", ":"))


def _bad_id(text: object) -> bool:
    return not isinstance(text, str) or not ID.fullmatch(text) or text in (".", "..")


def _params(c: Compilation) -> dict[str, object]:
    """The parameter schema for the IR. Fills in the parameters' types for the edges."""
    hints = _hints(c.flow.fn, c, None)
    schema: dict[str, object] = {}
    for name, parameter in inspect.signature(c.flow.fn).parameters.items():
        if parameter.kind not in PLAIN:
            c.problem("flow parameters are passed by name: no *args, **kwargs or `/`", param=name)
            continue
        typed = _typed(hints, name, c, None, name)
        if typed is None:
            continue
        if not typed.inline:
            c.problem("flow parameters are passed inline, Ref is not allowed", param=name)
        c.param_types[name] = typed
        entry: dict[str, object] = {"type": typed.descriptor}
        if parameter.default is not inspect.Parameter.empty:
            entry["default"] = _constant(parameter.default, typed, c, None, name)
        elif c.flow.schedule is not None:
            c.problem(
                "a scheduled flow gets no parameters, so this one needs a default "
                "(partitions are not available yet)",
                param=name,
            )
        schema[name] = entry
    return schema


def _hints(fn: object, c: Compilation, node: Node | None) -> dict[str, object]:
    try:
        return typing.get_type_hints(fn)
    except (NameError, TypeError) as error:
        c.problem(f"the annotations cannot be read: {error}", node)
        return {}


def _typed(
    hints: dict[str, object], name: str, c: Compilation, node: Node | None, param: str | None
) -> Typed | None:
    if name not in hints:
        c.problem("no type annotation", node, param)
        return None
    try:
        annotation, inline = unref(hints[name])
        descriptor = describe(annotation)
    except UnsupportedTypeError as error:
        c.problem(str(error), node, param)
        return None
    if inline and _holds(descriptor, "bytes"):
        c.problem("bytes have no JSON form yet, so they cannot be passed inline", node, param)
        return None
    return Typed(descriptor, inline)


def _holds(descriptor: object, kind: str) -> bool:
    """Whether a descriptor is of `kind` or has one inside, in an item, field or column."""
    if not isinstance(descriptor, dict):
        return False
    return descriptor.get("kind") == kind or any(_holds(v, kind) for v in descriptor.values())


def _signature(node: Node, c: Compilation) -> Signature | None:
    """The task's parameter and output types. None if an annotation is missing or wrong."""
    task = node.task
    if task.fn is None:
        hints = {p.name: p.annotation for p in task.signature.parameters.values()}
        hints["return"] = task.signature.return_annotation
    else:
        hints = _hints(task.fn, c, node)
    count = len(c.problems)
    params: dict[str, Typed] = {}
    for name, parameter in task.signature.parameters.items():
        if parameter.kind not in PLAIN and parameter.kind != parameter.POSITIONAL_ONLY:
            return None  # *args or **kwargs: the call was refused already
        if (typed := _typed(hints, name, c, node, name)) is not None:
            params[name] = typed
    output = None
    if "return" not in hints:
        c.problem("the return type is not annotated (`-> None` if it returns nothing)", node)
    elif hints["return"] not in (None, type(None)):
        output = _typed(hints, "return", c, node, None)
    return Signature(params, output) if len(c.problems) == count else None


def _task(node: Node, c: Compilation) -> dict[str, object]:
    task = node.task
    for key in sorted(task.options.keys() - OPTIONS.keys()):
        c.problem(f"unknown task option `{key}`", node)
    retry = typing.cast(Retry, _option(node, "retry", Retry, c))
    signature = c.signatures.get(node)
    output = signature.output if signature else None
    entrypoint, code_hash = _code(node, c)
    timeout = _option(node, "timeout", timedelta | types.NoneType, c)
    secrets = _secrets(_option(node, "secrets", list | tuple, c), node, c)
    compiled: dict[str, object] = {
        "id": node.id,
        "kind": "python" if task.container is None else "container",
        "entrypoint": entrypoint,
        "code_hash": code_hash,
        "inputs": [_input(node, name, value, c) for name, value in node.arguments.items()],
        # Sorted: the order of after() arguments says nothing, so it must not change the version.
        "after": sorted({other.id for other in node.after}),
        "rule": _choice(_option(node, "rule", str, c), RULES, "rule", node, c),
        "outputs": []
        if output is None
        else [{"name": OUTPUT, "type": output.descriptor, "inline": output.inline}],
        "retry": {
            "max_attempts": _count(retry.max_attempts, "max_attempts", c, node),
            "delay_ms": _duration(retry.delay, "retry delay", 0, c, node),
            "backoff": _backoff(retry.backoff, node, c),
            "max_delay_ms": _duration(retry.max_delay, "retry max_delay", 0, c, node),
        },
        "timeout_ms": None if timeout is None else _duration(timeout, "timeout", 1, c, node),
        "lease_ms": _duration(_option(node, "lease", timedelta, c), "lease", 1, c, node),
        "limits": _limits(_option(node, "limits", list | tuple, c), node, c),
        "resources": _constant(_option(node, "resources", Mapping, c), None, c, node, None),
        "mode": _choice(_option(node, "mode", str, c), MODES, "mode", node, c),
    }
    # Left out when there is none: a core from before secrets refuses a field it does not know, and
    # every other flow keeps its bytes and its version.
    return {**compiled, "secrets": secrets} if secrets else compiled


# Each task option: its default, and how a message names what it must be.
OPTIONS: dict[str, tuple[object, str]] = {
    "retry": (Retry(), "a Retry(...)"),
    "limits": ((), "a list of Limit or Limit.use(n)"),
    "resources": ({}, "a dict"),
    "mode": ("warm", "'warm' or 'pod'"),
    "timeout": (None, "a timedelta or None"),
    "rule": ("all_success", "one of " + ", ".join(RULES)),
    "lease": (LEASE, "a timedelta"),
    "secrets": ((), "a list of names"),
}


def _option(node: Node, key: str, kind: type | types.UnionType, c: Compilation) -> object:
    """The option, or its default after recording that it has the wrong type."""
    default, what = OPTIONS[key]
    value = typing.cast(Mapping[str, object], node.task.options).get(key, default)
    if not isinstance(value, kind):
        c.problem(f"option `{key}` must be {what}, not {value!r}", node)
        return default
    return value


def _input(node: Node, name: str, value: object, c: Compilation) -> dict[str, object]:
    """The IR input for one argument, after checking the edge it makes."""
    signature = c.signatures.get(node)
    reader = signature.params.get(name) if signature else None
    if not isinstance(value, Handle):
        return {"name": name, "from": {"constant": _constant(value, reader, c, node, name)}}
    if value.trace is not c.trace:
        what = (
            f"task `{value.source.id}`'s output"
            if isinstance(value.source, Node)
            else f"flow parameter `{value.source}`"
        )
        c.problem(
            f"gets {what} from another flow or an earlier compile; "
            "handles cannot be shared between flows",
            node,
            name,
        )
        return {"name": name, "from": {"constant": None}}
    if isinstance(value.source, str):
        source: dict[str, object] = {"param": value.source}
        known, writer = value.source in c.param_types, c.param_types.get(value.source)
        origin = f"flow parameter `{value.source}`"
    else:
        upstream = value.source
        source = {"output": {"task": upstream.id, "name": OUTPUT}}
        found = c.signatures.get(upstream)
        known, writer = found is not None, found.output if found else None
        origin = f"task `{upstream.id}`"
    # An unknown side has a problem of its own already; one report per mistake.
    if known and writer is None:
        c.problem(f"{origin} returns nothing", node, name)
    elif reader and writer and (problem := _edge_problem(reader, writer, origin)) is not None:
        c.problem(problem, node, name)
    return {"name": name, "from": source}


def _edge_problem(reader: Typed, writer: Typed, origin: str) -> str | None:
    if reader.inline != writer.inline:
        return (
            f"expects {reader} but {origin} gives {writer}; "
            "a Ref and an inline value do not convert into each other"
        )
    if (why := mismatch(reader.descriptor, writer.descriptor)) is None:
        return None
    problem = f"expects {reader} but {origin} gives {writer}"
    # The detail names the field that differs; for two plain types it would only repeat them.
    plain = f"expected {render(reader.descriptor)}, got {render(writer.descriptor)}"
    return problem if why == plain else f"{problem}: {why}"


def _code(node: Node, c: Compilation) -> tuple[str, str]:
    """The entrypoint and the hash of the code behind it."""
    task = node.task
    if task.fn is None:
        assert task.container is not None
        image, command = task.container.image, task.container.command
        if image is not None and (not isinstance(image, str) or not image):
            c.problem("image is a non-empty string, or left out to run in the pool's image", node)
        if (
            not isinstance(command, list | tuple)
            or not command
            or not all(isinstance(part, str) for part in command)
        ):
            c.problem("command must be a non-empty list of strings, such as ['run', '--x']", node)
            command = []
        command = list(command)
        # The IR has no image per task yet, so the hash covers it: a new image is new code.
        code = json.dumps({"image": image, "command": command}, sort_keys=True)
        # An object, so that it says where the command runs: without `image`, in the pool's image.
        entrypoint = {"command": command} if image is None else {"image": image, "command": command}
        return json.dumps(entrypoint), _sha256(code)
    fn = task.fn
    if (
        inspect.iscoroutinefunction(fn)
        or inspect.isgeneratorfunction(fn)
        or inspect.isasyncgenfunction(fn)
    ):
        c.problem("a task is a plain function; `async def` and generators are not supported", node)
    module, qualname = task.fn.__module__, task.fn.__qualname__
    if module == "__main__" or "<" in qualname:
        c.problem(
            "the runner imports a task by module and name, so define it at the top level of a "
            f"module that is not run as a script (it is `{module}:{qualname}`)",
            node,
        )
    try:
        # Only this function's source: a change in a decorator around it is not seen here, but
        # it changes the image, and the image is in the version.
        code = c.sources[node.id] = inspect.getsource(task.fn)
    except (OSError, TypeError) as error:
        c.problem(f"the source cannot be read: {error}", node)
        code = ""
    return f"{module}:{qualname}", _sha256(code)


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _check_graph(c: Compilation) -> None:
    nodes = c.trace.nodes
    ids = [node.id for node in nodes]
    first: dict[str, Node] = {}
    for node in nodes:
        first.setdefault(node.id, node)
    for node in nodes:
        if _bad_id(node.id):
            c.problem("the id must be 1 to 250 letters, digits, `_`, `.` or `-`", node)
        elif first[node.id] is not node:
            c.problem("the id is used by more than one task; give each its own with named()", node)
    if len(set(ids)) != len(ids):
        return
    graph = {node.id: {other.id for other in node.after} for node in nodes}
    for node in nodes:
        for value in node.arguments.values():
            if (
                isinstance(value, Handle)
                and value.trace is c.trace
                and isinstance(value.source, Node)
            ):
                graph[node.id].add(value.source.id)
    try:
        graphlib.TopologicalSorter(graph).prepare()
    except graphlib.CycleError as error:
        c.problem(f"tasks wait for each other in a cycle: {' -> '.join(error.args[1])}")


def _limits(uses: object, node: Node, c: Compilation) -> list[object]:
    result: list[object] = []
    names: set[object] = set()
    for item in typing.cast(list[object], uses):
        use = LimitUse(item, 1) if isinstance(item, Limit) else item
        if not isinstance(use, LimitUse) or not isinstance(use.limit.name, str):
            c.problem(f"limits must hold Limit(...) or Limit(...).use(n), not {item!r}", node)
            continue
        name, capacity = use.limit.name, use.limit.capacity
        if name in names:
            c.problem(f"limit `{name}` is named twice", node)
        names.add(name)
        if c.limits.setdefault(name, capacity) != capacity:
            c.problem(f"limit `{name}` is declared with capacities {c.limits[name]} and {capacity}")
        weight = _count(use.weight, f"the weight of limit `{name}`", c, node)
        _count(capacity, f"the capacity of limit `{name}`", c, node)
        if type(weight) is int and type(capacity) is int and weight > capacity:
            c.problem(
                f"needs {weight} of limit `{name}`, whose capacity is {capacity}, so it never runs",
                node,
            )
        result.append({"name": name, "weight": weight})
    return result


def _secrets(names: object, node: Node, c: Compilation) -> list[str]:
    """Sorted: the order says nothing, so it must not change the version."""
    result: set[str] = set()
    for name in typing.cast(list[object], names):
        if not isinstance(name, str) or not SECRET.fullmatch(name):
            c.problem(
                "the name of a secret must be 1 to 64 of a-z, 0-9, `_` and `-`, and start with a "
                f"letter, not {_short(name)}",
                node,
            )
        elif name in result:
            c.problem(f"secret `{name}` is named twice", node)
        else:
            result.add(name)
    if len(result) > MOST_SECRETS:
        c.problem(f"declares {len(result)} secrets; a task may have {MOST_SECRETS}", node)
    return sorted(result)


def _catch_up(policy: object, c: Compilation) -> object:
    if isinstance(policy, str) and policy in ("none", "latest"):
        return policy
    if isinstance(policy, timedelta):
        return {"all": {"window_ms": _duration(policy, "the catch_up window", 1, c, None)}}
    c.problem(f"catch_up must be 'none', 'latest' or a timedelta, not {policy!r}")
    return "none"


def _count(value: object, what: str, c: Compilation, node: Node | None = None) -> object:
    """A count the core keeps as u32 and needs positive. `bool` is an `int` to Python: refused."""
    if type(value) is not int or not 1 <= value <= U32:
        c.problem(f"{what} must be a whole number from 1 to {U32}, not {value!r}", node)
    return value


def _duration(value: object, what: str, least: int, c: Compilation, node: Node | None) -> object:
    if not isinstance(value, timedelta):
        c.problem(f"{what} must be a timedelta, not {value!r}", node)
        return None
    if not least <= ms(value) <= LONGEST:
        c.problem(f"{what} must be between {least} ms and ten years, not {value}", node)
    return ms(value)


def _backoff(backoff: object, node: Node, c: Compilation) -> object:
    # The core uses at least 1, so a smaller number would be ignored without a word.
    if (
        isinstance(backoff, int | float)
        and not isinstance(backoff, bool)
        and math.isfinite(backoff)
        and backoff >= 1
    ):
        return float(backoff)
    c.problem(f"retry backoff must be a finite number of 1 or more, not {backoff!r}", node)
    return backoff


def _choice(
    value: object, allowed: tuple[str, ...], what: str, node: Node, c: Compilation
) -> object:
    if value not in allowed:
        c.problem(f"{what} must be one of {', '.join(allowed)}, not {value!r}", node)
    return value


class _HandleInsideError(TypeError):
    pass


def _constant(
    value: object, typed: Typed | None, c: Compilation, node: Node | None, param: str | None
) -> object:
    """A value as JSON, checked against the parameter's type. Dates, times and decimals are
    written as strings, enum members as their values and records as objects. Keys become strings
    and tuples lists, as JSON has it."""
    try:
        encoded = encode(value)
    except _HandleInsideError:
        c.problem(
            "a task's output or a flow parameter inside a list, dict or record is not supported; "
            "pass it as an argument of its own",
            node,
            param,
        )
        return None
    except (TypeError, ValueError) as error:
        c.problem(f"a constant must be JSON: {error}", node, param)
        return None
    if too_big(encoded):
        c.problem(
            f"integers outside the 64-bit signed range are not supported: {_short(value)}",
            node,
            param,
        )
    elif typed is not None and not typed.inline:
        c.problem(f"expects {typed}, which only a task's output can give", node, param)
    elif typed is not None and (why := fits(typed.descriptor, value)) is not None:
        c.problem(f"the constant {_short(value)} does not fit {typed}: {why}", node, param)
    return encoded


def encode(value: object) -> object:
    """A value as JSON, as constants are written; the runner writes outputs the same way.
    Raises a TypeError or ValueError for what JSON cannot hold."""
    return json.loads(json.dumps(value, default=_json, allow_nan=False))


def _json(value: object) -> object:
    if isinstance(value, Handle):  # a dataclass too, so first
        raise _HandleInsideError
    if isinstance(value, enum.Enum):
        return value.value
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {field.name: getattr(value, field.name) for field in dataclasses.fields(value)}
    if isinstance(value, date):  # a datetime too
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"{type(value).__name__} is not JSON")


def too_big(value: object) -> bool:
    """Whether JSON holds an integer outside the 64-bit signed range."""
    if isinstance(value, list):
        return any(too_big(item) for item in value)
    if isinstance(value, dict):
        return any(too_big(item) for item in value.values())
    return type(value) is int and value not in I64


def _short(value: object) -> str:
    text = repr(value)
    return text if len(text) <= SHORT else text[: SHORT - 3] + "..."
