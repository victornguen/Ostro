"""What flows are written with: tasks, flows, limits, retries and schedules.

A flow body is ordinary Python that runs once at compile time. Tasks called inside it add nodes to
the graph and return handles instead of values, so edges come from the data passed between tasks.
"""

import contextvars
import inspect
import traceback
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, time, timedelta
from typing import Literal, NoReturn, TypedDict, Unpack, cast, overload


@dataclass(frozen=True)
class Limit:
    """A named capacity shared by every task that uses it, across flows."""

    name: str
    capacity: int

    def use(self, weight: int) -> "LimitUse":
        return LimitUse(self, weight)


@dataclass(frozen=True)
class LimitUse:
    limit: Limit
    weight: int


@dataclass(frozen=True)
class Retry:
    """Attempts that may fail in user code, the first included. One attempt means no retry."""

    max_attempts: int = 1
    delay: timedelta = timedelta(minutes=1)
    backoff: float = 1.0  # each delay is the one before times this
    max_delay: timedelta = timedelta(hours=1)


@dataclass(frozen=True)
class Cron:
    expression: str
    tz: str


@dataclass(frozen=True)
class Every:
    interval: timedelta
    anchor: datetime


type Schedule = Cron | Every
type CatchUp = Literal["none", "latest"] | timedelta

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def cron(expression: str, *, tz: str = "UTC") -> Cron:
    """Five-field cron in the time zone `tz`. Checked when the flow is compiled."""
    return Cron(expression, tz)


def daily(*, at: str = "00:00", tz: str = "UTC") -> Cron:
    """Every day at `at`, written `HH:MM`."""
    clock = time.fromisoformat(at)
    if clock.second or clock.microsecond:
        raise ValueError(f"daily(at={at!r}): runs start on whole minutes")
    return Cron(f"{clock.minute} {clock.hour} * * *", tz)


def every(interval: timedelta, *, anchor: datetime = EPOCH) -> Every:
    """Every `interval`, counted from `anchor`. The default anchor aligns runs to whole UTC hours
    and days."""
    return Every(interval, anchor)


class TaskOptions(TypedDict, total=False):
    retry: Retry
    limits: Sequence[Limit | LimitUse]
    resources: Mapping[str, object]
    mode: Literal["warm", "pod"]
    timeout: timedelta | None
    rule: Literal["all_success", "all_done", "any_failed"]
    lease: timedelta


@dataclass(frozen=True)
class ContainerSpec:
    image: str
    command: Sequence[str]


@dataclass(frozen=True)
class Task[**P, R]:
    """A task. Called inside a flow body it adds a node; called anywhere else it runs."""

    id: str
    fn: Callable[P, R] | None
    signature: inspect.Signature
    options: TaskOptions
    container: ContainerSpec | None = None
    named_by_user: bool = False

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        trace = _TRACE.get()
        if trace is not None:
            # The flow body sees a handle where its annotations promise a value: that is the point.
            return cast(R, trace.add(self, args, kwargs))
        if self.fn is None:
            raise TypeError(f"container task `{self.id}` runs only inside a flow")
        return self.fn(*args, **kwargs)

    def named(self, task_id: str) -> "Task[P, R]":
        """The same task under the id `task_id` in the flow."""
        return replace(self, id=task_id, named_by_user=True)


@overload
def task[**P, R](fn: Callable[P, R], /) -> Task[P, R]: ...
@overload
def task[**P, R](**options: Unpack[TaskOptions]) -> Callable[[Callable[P, R]], Task[P, R]]: ...
def task[**P, R](
    fn: Callable[P, R] | None = None, /, **options: Unpack[TaskOptions]
) -> Task[P, R] | Callable[[Callable[P, R]], Task[P, R]]:
    """`@task` or `@task(retry=..., limits=..., ...)`. Defaults: one attempt, a five-minute lease,
    warm mode, `all_success`, no timeout."""
    _check_options(options)

    def wrap(fn: Callable[P, R]) -> Task[P, R]:
        return Task(fn.__name__, fn, inspect.signature(fn), options)

    return wrap if fn is None else wrap(fn)


def container(
    *,
    image: str,
    command: Sequence[str],
    inputs: Mapping[str, object],
    output: object = None,
    name: str = "container",
    **options: Unpack[TaskOptions],
) -> Task[..., object]:
    """A task that runs `command` in `image`. `inputs` maps each input to its type, `output` is the
    type of its one output, None for none. Its id is `name`, `name_2`, ... unless named()."""
    _check_options(options)
    parameters = [
        inspect.Parameter(input_name, inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=kind)
        for input_name, kind in inputs.items()
    ]
    signature = inspect.Signature(parameters, return_annotation=output)
    spec = ContainerSpec(image, list(command))
    return Task(name, None, signature, options, spec)


def _check_options(options: Mapping[str, object]) -> None:
    unknown = sorted(options.keys() - TaskOptions.__annotations__.keys())
    if unknown:
        raise TypeError(f"unknown task options: {', '.join(unknown)}")


@dataclass(frozen=True)
class Flow[**P, R]:
    fn: Callable[P, R]
    namespace: str
    schedule: Schedule | None
    max_active_runs: int
    max_active_tasks: int
    catch_up: CatchUp

    @property
    def id(self) -> str:
        return self.fn.__name__

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        if _TRACE.get() is not None:
            raise FlowBodyError("calling a flow from a flow (sub-flows are not available yet)")
        return self.fn(*args, **kwargs)


def flow[**P, R](
    *,
    namespace: str,
    schedule: Schedule | None = None,
    max_active_runs: int = 16,
    max_active_tasks: int = 16,
    catch_up: CatchUp = "none",
) -> Callable[[Callable[P, R]], Flow[P, R]]:
    """`catch_up` after downtime: "none" skips missed runs, "latest" runs the most recent one, a
    timedelta runs every missed one within that window."""

    def wrap(fn: Callable[P, R]) -> Flow[P, R]:
        return Flow(fn, namespace, schedule, max_active_runs, max_active_tasks, catch_up)

    return wrap


class FlowBodyError(Exception):
    """The flow body did something that cannot be turned into a graph."""


@dataclass(eq=False)
class Node:
    """One task call in a flow body."""

    task: Task[..., object]
    id: str
    arguments: dict[str, object]  # values are handles or constants
    after: list["Node"] = field(default_factory=list)


def _refuse(what: str) -> Callable[..., NoReturn]:
    def method(_self: object, *_args: object) -> NoReturn:
        raise FlowBodyError(
            f"{what} on a task's output or a flow parameter: they have no value while the flow is "
            "compiled. Control flow must be declared in the graph, not computed at compile time"
        )

    return method


@dataclass(eq=False)
class Handle:
    """A task's output or a flow parameter, as the flow body sees it."""

    source: Node | str  # a node, or the name of a flow parameter

    def after(self, *handles: "Handle") -> "Handle":
        """Run this task only after `handles`' tasks are done, without passing their data."""
        if not isinstance(self.source, Node) or not all(
            isinstance(other.source, Node) for other in handles
        ):
            raise FlowBodyError("after() orders tasks; a flow parameter is not a task")
        self.source.after.extend(cast(Node, other.source) for other in handles)
        return self

    __bool__ = _refuse("`if`, `while`, `and`, `or` or `not`")
    __iter__ = _refuse("a `for` loop or unpacking")
    __len__ = _refuse("len()")
    __contains__ = _refuse("`in`")
    __getitem__ = _refuse("indexing")
    __format__ = __str__ = _refuse("an f-string, format() or str()")
    __index__ = __int__ = __float__ = _refuse("a conversion to a number")
    __eq__ = __ne__ = __lt__ = __le__ = __gt__ = __ge__ = _refuse("a comparison")
    __add__ = __radd__ = __sub__ = __rsub__ = __mul__ = __rmul__ = _refuse("arithmetic")
    __truediv__ = __rtruediv__ = __floordiv__ = __rfloordiv__ = __mod__ = __pow__ = _refuse(
        "arithmetic"
    )
    __neg__ = __pos__ = __abs__ = _refuse("arithmetic")
    __hash__ = object.__hash__


@dataclass
class Trace:
    """What one run of a flow body produced."""

    nodes: list[Node] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)

    def add(
        self, called: Task[..., object], args: tuple[object, ...], kwargs: dict[str, object]
    ) -> Handle:
        taken = {node.id for node in self.nodes}
        task_id, n = called.id, 1
        # A task used again gets `name_2`, `name_3`; an id from named() is kept, and checked later.
        while not called.named_by_user and task_id in taken:
            n += 1
            task_id = f"{called.id}_{n}"
        try:
            arguments = dict(called.signature.bind(*args, **kwargs).arguments)
        except TypeError as error:
            self.problems.append(f"task `{task_id}`: {error}")
            arguments = {}
        node = Node(called, task_id, arguments)
        self.nodes.append(node)
        return Handle(node)


_TRACE: contextvars.ContextVar[Trace | None] = contextvars.ContextVar("trace", default=None)


def trace(target: Flow[..., object]) -> Trace:
    """Runs the flow body with a handle for each parameter, recording the tasks it calls."""
    result = Trace()
    params = {name: Handle(name) for name in inspect.signature(target.fn).parameters}
    token = _TRACE.set(result)
    try:
        target.fn(**params)
    # Any other exception is a bug in the flow body: it goes up with its traceback.
    except FlowBodyError as error:
        result.problems.append(f"{error}{_line(error, target)}")
    finally:
        _TRACE.reset(token)
    return result


def _line(error: BaseException, target: Flow[..., object]) -> str:
    """Where in the flow's file the error was raised, as ` (line N)`."""
    file = inspect.getsourcefile(target.fn)
    walk = traceback.walk_tb(error.__traceback__)
    lines = [line for frame, line in walk if frame.f_code.co_filename == file]
    return f" (line {lines[-1]})" if lines else ""
