"""Compiles a flow to the IR the core runs. The core trusts the IR, so everything it would refuse,
and every edge whose types do not fit, is found here and reported together."""

import graphlib
import hashlib
import inspect
import json
import math
import re
import typing
import zoneinfo
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal

from .authoring import (
    EPOCH,
    Cron,
    Every,
    Flow,
    Handle,
    Limit,
    LimitUse,
    Node,
    Retry,
    Schedule,
    Task,
    trace,
)
from .types import Descriptor, UnsupportedTypeError, accepts, describe, render, unref

FORMAT = 2
MAX_TASKS = 65_535  # the core numbers tasks with 16 bits
LEASE = timedelta(minutes=5)
ID = re.compile(r"[A-Za-z0-9_.-]{1,250}")
MODES = ("warm", "pod")
RULES = ("all_success", "all_done", "any_failed")
OUTPUT = "return"
# What the core accepts: dates in the years 1 to 9998, intervals from a second to ten years.
TIMES = range(-62_135_596_800_000, 253_370_764_799_999 + 1)
LONGEST = 10 * 366 * 24 * 3_600_000  # ten years: the longest duration the core accepts
INTERVALS = range(1000, LONGEST + 1)
MS = timedelta(milliseconds=1)
MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
WEEKDAYS = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"]


@dataclass(frozen=True)
class Compiled:
    ir: dict[str, object]
    limits: dict[str, int]  # capacity per limit name; the IR has no place for them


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
    problems: list[str]
    param_types: dict[str, Typed]
    signatures: dict[Node, Signature]  # only tasks whose annotations are all right
    limits: dict[str, int]

    def problem(self, message: str, task: str | None = None, param: str | None = None) -> None:
        where = f"flow `{self.flow.id}`"
        where += f", task `{task}`" if task else ""
        where += f", parameter `{param}`" if param else ""
        self.problems.append(f"{where}: {message}")


def compile_flow(target: Flow[..., object], *, image: str, pool: str) -> Compiled:
    """The flow's IR and the capacities of the limits it uses. Same input, same bytes."""
    c = Compilation(target, [], {}, {}, {})
    if not ID.fullmatch(target.id):
        c.problem("the id must be 1 to 250 letters, digits, `_`, `.` or `-`")
    params = _params(c)
    traced = trace(target)
    for problem in traced.problems:
        c.problem(problem)
    for node in traced.nodes:
        signature = _signature(node.task, node.id, c)
        if signature is not None:
            c.signatures[node] = signature
    tasks = [_task(node, c) for node in traced.nodes]
    _check_graph(traced.nodes, c)
    if len(tasks) > MAX_TASKS:
        c.problem(f"more than {MAX_TASKS} tasks")
    ir: dict[str, object] = {
        "format": FORMAT,
        "id": target.id,
        "namespace": target.namespace,
        "version": "",
        "image": image,
        "pool": pool,
        "params": params,
        "schedule": _schedule(target.schedule, c),
        "catch_up": _catch_up(target.catch_up, c),
        "max_active_runs": _positive(target.max_active_runs, "max_active_runs", c),
        "max_active_tasks": _positive(target.max_active_tasks, "max_active_tasks", c),
        "tasks": tasks,
    }
    if c.problems:
        raise CompileError(c.problems)
    ir["version"] = hashlib.sha256(canonical(ir).encode()).hexdigest()
    return Compiled(ir, c.limits)


def canonical(ir: dict[str, object]) -> str:
    return json.dumps(ir, sort_keys=True, separators=(",", ":"))


def _params(c: Compilation) -> dict[str, object]:
    """The parameter schema for the IR. Fills in the parameters' types for the edges."""
    hints = _hints(c.flow.fn, c, None)
    schema: dict[str, object] = {}
    for name, parameter in inspect.signature(c.flow.fn).parameters.items():
        typed = _typed(hints, name, c, None, name)
        if typed is None:
            continue
        if not typed.inline:
            c.problem("flow parameters are passed inline, Ref is not allowed", param=name)
        c.param_types[name] = typed
        entry: dict[str, object] = {"type": typed.descriptor}
        if parameter.default is not inspect.Parameter.empty:
            entry["default"] = _constant(parameter.default, c, None, name)
        elif c.flow.schedule is not None:
            c.problem(
                "a scheduled flow gets no parameters, so this one needs a default "
                "(partitions are not available yet)",
                param=name,
            )
        schema[name] = entry
    return schema


def _hints(fn: object, c: Compilation, task: str | None) -> dict[str, object]:
    try:
        return typing.get_type_hints(fn)
    except (NameError, TypeError) as error:
        c.problem(f"the annotations cannot be read: {error}", task)
        return {}


def _typed(
    hints: dict[str, object], name: str, c: Compilation, task: str | None, param: str | None
) -> Typed | None:
    if name not in hints:
        c.problem("no type annotation", task, param)
        return None
    annotation, inline = unref(hints[name])
    try:
        return Typed(describe(annotation), inline)
    except UnsupportedTypeError as error:
        c.problem(str(error), task, param)
        return None


def _signature(task: Task[..., object], task_id: str, c: Compilation) -> Signature | None:
    """The task's parameter and output types. None if an annotation is missing or wrong."""
    if task.fn is None:
        hints = {p.name: p.annotation for p in task.signature.parameters.values()}
        hints["return"] = task.signature.return_annotation
    else:
        hints = _hints(task.fn, c, task_id)
    count = len(c.problems)
    params: dict[str, Typed] = {}
    for name, parameter in task.signature.parameters.items():
        if parameter.kind in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD):
            c.problem("*args and **kwargs are not supported", task_id, name)
        elif (typed := _typed(hints, name, c, task_id, name)) is not None:
            params[name] = typed
    output = None
    if "return" not in hints:
        c.problem("the return type is not annotated (`-> None` if it returns nothing)", task_id)
    elif hints["return"] not in (None, type(None)):
        output = _typed(hints, "return", c, task_id, None)
    return Signature(params, output) if len(c.problems) == count else None


def _task(node: Node, c: Compilation) -> dict[str, object]:
    task, options = node.task, node.task.options
    signature = c.signatures.get(node)
    entrypoint, code_hash = _code(task, node.id, c)
    retry = options.get("retry", Retry())
    output = signature.output if signature else None
    return {
        "id": node.id,
        "kind": "python" if task.container is None else "container",
        "entrypoint": entrypoint,
        "code_hash": code_hash,
        "inputs": [_input(node, name, value, c) for name, value in node.arguments.items()],
        "after": list(dict.fromkeys(other.id for other in node.after)),
        "rule": _choice(options.get("rule", "all_success"), RULES, "rule", node.id, c),
        "outputs": []
        if output is None
        else [{"name": OUTPUT, "type": output.descriptor, "inline": output.inline}],
        "retry": {
            "max_attempts": _positive(retry.max_attempts, "max_attempts", c, node.id),
            "delay_ms": _duration(retry.delay, "retry delay", 0, c, node.id),
            "backoff": _finite(retry.backoff, node.id, c),
            "max_delay_ms": _duration(retry.max_delay, "retry max_delay", 0, c, node.id),
        },
        "timeout_ms": _timeout(options.get("timeout"), node.id, c),
        "lease_ms": _duration(options.get("lease", LEASE), "lease", 1, c, node.id),
        "limits": _limits(options.get("limits", []), node.id, c),
        "resources": _constant(dict(options.get("resources", {})), c, node.id, None),
        "mode": _choice(options.get("mode", "warm"), MODES, "mode", node.id, c),
    }


def _input(node: Node, name: str, value: object, c: Compilation) -> dict[str, object]:
    """The IR input for one argument, after checking the edge it makes."""
    signature = c.signatures.get(node)
    reader = signature.params.get(name) if signature else None
    if not isinstance(value, Handle):
        if reader and not reader.inline:
            c.problem(f"expects {reader}, which only a task's output can give", node.id, name)
        return {"name": name, "from": {"constant": _constant(value, c, node.id, name)}}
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
        c.problem(f"{origin} returns nothing", node.id, name)
    elif reader and writer and reader.inline != writer.inline:
        c.problem(
            f"expects {reader} but {origin} gives {writer}; "
            "a Ref and an inline value do not convert into each other",
            node.id,
            name,
        )
    elif reader and writer and not accepts(reader.descriptor, writer.descriptor):
        c.problem(f"expects {reader} but {origin} gives {writer}", node.id, name)
    return {"name": name, "from": source}


def _code(task: Task[..., object], task_id: str, c: Compilation) -> tuple[str, str]:
    """The entrypoint and the hash of the code behind it."""
    if task.fn is None:
        assert task.container is not None
        command = list(task.container.command)
        # The IR has no image per task, so the hash covers it: a new image is new code.
        code = json.dumps({"image": task.container.image, "command": command}, sort_keys=True)
        return json.dumps(command), _sha256(code)
    try:
        code = inspect.getsource(task.fn)
    except (OSError, TypeError) as error:
        c.problem(f"the source cannot be read: {error}", task_id)
        code = ""
    return f"{task.fn.__module__}:{task.fn.__qualname__}", _sha256(code)


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _check_graph(nodes: list[Node], c: Compilation) -> None:
    ids = [node.id for node in nodes]
    for task_id in dict.fromkeys(ids):
        if not ID.fullmatch(task_id):
            c.problem("the id must be 1 to 250 letters, digits, `_`, `.` or `-`", task_id)
        if ids.count(task_id) > 1:
            c.problem(
                "the id is used by more than one task; give each its own with named()", task_id
            )
    if len(set(ids)) != len(ids):
        return
    graph = {node.id: {other.id for other in node.after} for node in nodes}
    for node in nodes:
        for value in node.arguments.values():
            if isinstance(value, Handle) and isinstance(value.source, Node):
                graph[node.id].add(value.source.id)
    try:
        graphlib.TopologicalSorter(graph).prepare()
    except graphlib.CycleError as error:
        c.problem(f"tasks wait for each other in a cycle: {' -> '.join(error.args[1])}")


def _limits(uses: Sequence[Limit | LimitUse], task_id: str, c: Compilation) -> list[object]:
    result: list[object] = []
    names: set[str] = set()
    for item in uses:
        use = item if isinstance(item, LimitUse) else LimitUse(item, 1)
        name, capacity = use.limit.name, use.limit.capacity
        if name in names:
            c.problem(f"limit `{name}` is named twice", task_id)
        names.add(name)
        if c.limits.setdefault(name, capacity) != capacity:
            c.problem(f"limit `{name}` is declared with capacities {c.limits[name]} and {capacity}")
        _positive(capacity, f"capacity of limit `{name}`", c, task_id)
        result.append({"name": name, "weight": _positive(use.weight, "weight", c, task_id)})
    return result


def _schedule(schedule: Schedule | None, c: Compilation) -> dict[str, object] | None:
    match schedule:
        case None:
            return None
        case Cron(expression, tz):
            if (problem := cron_problem(expression)) is not None:
                c.problem(f"cron `{expression}`: {problem}")
            try:
                zoneinfo.ZoneInfo(tz)
            except (zoneinfo.ZoneInfoNotFoundError, ValueError):
                c.problem(f"unknown time zone `{tz}`")
            return {"kind": "cron", "expression": expression, "tz": tz, "interval": False}
        case Every(interval, anchor):
            ms = _ms(interval)
            if ms not in INTERVALS:
                c.problem("an interval must be between one second and ten years")
            if anchor.tzinfo is None:
                c.problem("the anchor of every() needs a time zone")
                anchor = anchor.replace(tzinfo=EPOCH.tzinfo)
            if (start := _ms(anchor - EPOCH)) not in TIMES:
                c.problem("the anchor of every() is out of range")
            return {"kind": "every", "ms": ms, "anchor": start, "interval": False}
        case _:
            c.problem(f"schedule must come from cron(), daily() or every(), not {schedule!r}")
            return None


def cron_problem(expression: str) -> str | None:
    """What is wrong with a cron expression, by the grammar the core reads, or None."""
    match expression.lower().split():
        case [minutes, hours, days, months, weekdays]:
            pass
        case _:
            return "expected five fields"
    plain = []
    try:
        _field(minutes, 0, 59)
        _field(hours, 0, 23)
        if plain_days := [
            day for day in days.split(",") if day != "l"
        ]:  # `L`: the month's last day
            _field(",".join(plain_days), 1, 31)
        _field(months, 1, 12, MONTHS)
        for part in weekdays.split(","):
            day, nth, which = part.partition("#")  # `5#3`: the third Friday
            if nth:
                _number(day, 0, 7, WEEKDAYS)
                _number(which, 1, 5)
            else:
                plain.append(part)
        if plain:
            _field(",".join(plain), 0, 7, WEEKDAYS)
    except ValueError as error:
        return str(error)
    return None


def _field(text: str, low: int, high: int, names: Sequence[str] = ()) -> None:
    """`*`, `5`, `1-5`, `22-2`, `*/15`, `10-30/5`, `5/10` and lists of them."""
    for part in text.split(","):
        values, slash, step = part.partition("/")
        if slash:
            _number(step, 1, 127)
        if values != "*":
            start, dash, end = values.partition("-")
            _number(start, low, high, names)
            if dash:
                _number(end, low, high, names)


def _number(text: str, low: int, high: int, names: Sequence[str] = ()) -> None:
    value = low + names.index(text) if text in names else None
    if value is None and text.isascii() and text.isdigit():
        value = int(text)
    if value is None or not low <= value <= high:
        raise ValueError(f"`{text}` is not understood")


def _catch_up(policy: object, c: Compilation) -> object:
    if policy in ("none", "latest"):
        return policy
    if isinstance(policy, timedelta):
        return {"all": {"window_ms": _duration(policy, "the catch_up window", 1, c, None)}}
    c.problem(f"catch_up must be 'none', 'latest' or a positive timedelta, not {policy!r}")
    return "none"


def _timeout(timeout: timedelta | None, task_id: str, c: Compilation) -> int | None:
    return None if timeout is None else _duration(timeout, "timeout", 1, c, task_id)


def _positive(value: int, what: str, c: Compilation, task: str | None = None) -> int:
    if value < 1:
        c.problem(f"{what} must be positive, not {value}", task)
    return value


def _finite(backoff: float, task_id: str, c: Compilation) -> float:
    if not math.isfinite(backoff):
        c.problem(f"retry backoff must be a finite number, not {backoff}", task_id)
    return float(backoff)


def _choice(value: str, allowed: tuple[str, ...], what: str, task_id: str, c: Compilation) -> str:
    if value not in allowed:
        c.problem(f"{what} must be one of {', '.join(allowed)}, not {value!r}", task_id)
    return value


def _duration(duration: timedelta, what: str, least: int, c: Compilation, task: str | None) -> int:
    ms = _ms(duration)
    if not least <= ms <= LONGEST:
        c.problem(f"{what} must be between {least} ms and ten years, not {duration}", task)
    return ms


def _ms(duration: timedelta) -> int:
    return duration // MS


def _constant(value: object, c: Compilation, task: str | None, param: str | None) -> object:
    """A value as JSON. Dates, times and decimals are written as strings."""
    try:
        return json.loads(json.dumps(value, default=_scalar, allow_nan=False))
    except (TypeError, ValueError) as error:
        c.problem(
            f"a constant must be JSON ({error}); task outputs inside lists or dicts are not "
            "supported",
            task,
            param,
        )
        return None


def _scalar(value: object) -> str:
    if isinstance(value, date):  # a datetime too
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"{type(value).__name__} is not JSON")
