"""What flows are written with: tasks, flows, limits, retries and order-only dependencies.

A flow body is ordinary Python that runs once at compile time. Tasks called inside it add nodes to
the graph and return handles instead of values, so edges come from the data passed between tasks.
"""

import contextvars
import inspect
import keyword
import sys
import traceback
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import timedelta
from pathlib import Path
from types import FrameType
from typing import Any, Literal, NamedTuple, NoReturn, TypedDict, Unpack, cast, overload

from .schedule import Schedule

type CatchUp = Literal["none", "latest"] | timedelta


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
    backoff: float = 1.0  # each delay is the one before times this; 1 or more
    max_delay: timedelta = timedelta(hours=1)


class TaskOptions(TypedDict, total=False):
    """Checked when the flow is compiled, so every wrong option is reported with the others."""

    retry: Retry
    limits: Sequence[Limit | LimitUse]
    resources: Mapping[str, object]
    mode: Literal["warm", "pod"]
    timeout: timedelta | None
    rule: Literal["all_success", "all_done", "any_failed"]
    lease: timedelta
    secrets: Sequence[str]  # names in the flow's namespace; see ostro.secret and ostro.connection


@dataclass(frozen=True)
class ContainerSpec:
    image: object  # None: the pool's own. Checked when the flow is compiled, as `command` is.
    command: object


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
            return cast(R, trace.add(self, args, kwargs, _caller(sys._getframe(1))))
        if self.fn is None:
            raise TypeError(f"container task `{self.id}` runs only inside a flow")
        return self.fn(*args, **kwargs)

    def named(self, task_id: str) -> "Task[P, R]":
        """The same task under the id `task_id` in the flow.

        A task used more than once is otherwise `name`, `name_2`, ... in call order, so adding a
        call renames the ones after it; named() is the stable way to tell the uses apart.
        """
        return replace(self, id=task_id, named_by_user=True)


# Every function that `task` has made a task. Whoever publishes a flow names its entrypoints, so the
# runner runs these functions and no other.
TASK_FUNCTIONS: set[Callable[..., object]] = set()


@overload
def task[**P, R](fn: Callable[P, R], /) -> Task[P, R]: ...
@overload
def task[**P, R](**options: Unpack[TaskOptions]) -> Callable[[Callable[P, R]], Task[P, R]]: ...
def task[**P, R](
    fn: Callable[P, R] | None = None, /, **options: Unpack[TaskOptions]
) -> Task[P, R] | Callable[[Callable[P, R]], Task[P, R]]:
    """`@task` or `@task(retry=..., limits=..., ...)`. Defaults: one attempt, a five-minute lease,
    warm mode, `all_success`, no timeout, no secrets."""

    def wrap(fn: Callable[P, R]) -> Task[P, R]:
        if inspect.isfunction(fn):
            TASK_FUNCTIONS.add(fn)
        return Task(fn.__name__, fn, inspect.signature(fn), options)

    return wrap if fn is None else wrap(fn)


def container(
    *,
    command: Sequence[str],
    inputs: Mapping[str, object],
    output: object = None,
    image: str | None = None,
    name: str = "container",
    **options: Unpack[TaskOptions],
) -> Task[..., Any]:
    """A task that is a program in any language. `inputs` maps each input to its type, `output` is
    the type of its one output, None for none. Its id is `name`, `name_2`, ... unless named().

    Without `image` the command runs on a worker of the pool, in the pool's own image: its program
    must be there, and the worker's operator must allow it, by listing the command's first word as
    written here in OSTRO_COMMANDS. It is run without a shell, in a directory of the attempt's own.
    OSTRO_IN names a directory with an input per file (`x.json` holds the value of `x`; an input
    passed by reference is the file `x`, described by `x.ref.json`). OSTRO_OUT names the directory
    where it writes `manifest.json`, `{"outputs": {"return": {"value": ...}}}`, or for a `Ref[...]`
    output `{"outputs": {"return": {"file": "<a file under OSTRO_OUT>", "schema": {...}}}}`.

    It is also given OSTRO_ATTEMPT, which counts from 1; OSTRO_IDEMPOTENCY_KEY, the same for every
    attempt of this task in this run, by which it can tell a retry of work it has done already; and
    OSTRO_PARTITION, when the run has one. OSTRO_CONTRACT is the number of this whole arrangement,
    1 today: a program may refuse to run under a number it was not written for.

    OSTRO_SECRETS_IN, when the task declares `secrets`, names a directory with a file per secret,
    `crm` for the secret `crm`, which holds its text and goes when the attempt ends.

    The command must not exit before everything it started has finished writing: bash does not
    wait for `> >(gzip > "$OSTRO_OUT/part")`, say. It shares its process group with the process
    that runs it, so a signal to the group, as `kill 0` sends, ends that one too and fails the
    attempt.

    With `image` it compiles, but does not run yet: that needs a container runtime.

    Typed `Any` because its inputs are only known at run time: flow bodies type-check either way.
    """
    for input_name in inputs:
        if not str(input_name).isidentifier() or keyword.iskeyword(input_name):
            raise TypeError(f"container `{name}`: input {input_name!r} must be a Python name")
    parameters = [
        inspect.Parameter(input_name, inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=kind)
        for input_name, kind in inputs.items()
    ]
    signature = inspect.Signature(parameters, return_annotation=output)
    return Task(name, None, signature, options, ContainerSpec(image, command))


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


def after(downstream: object, *upstream: object) -> None:
    """Run `downstream`'s task only after the tasks of `upstream` are done, without passing data.

    Arguments are what task calls returned in this flow body. Outside a flow body it does
    nothing, so a flow called as plain Python still runs.
    """
    trace = _TRACE.get()
    if trace is None:
        return
    at = _caller(sys._getframe(1))
    nodes = [trace.node_of(value, at) for value in (downstream, *upstream)]
    if all(node is not None for node in nodes):
        cast(Node, nodes[0]).after.extend(cast(list[Node], nodes[1:]))


class FlowBodyError(Exception):
    """The flow body did something that cannot be turned into a graph."""


@dataclass(eq=False)
class Node:
    """One task call in a flow body."""

    task: Task[..., object]
    id: str
    arguments: dict[str, object]  # values are handles or constants
    at: str  # where the call is, `file.py:12`
    after: list["Node"] = field(default_factory=list)


class Problem(NamedTuple):
    """Something wrong found while the flow body ran."""

    message: str
    task: str | None = None
    at: str | None = None


NO_VALUE = (
    " on a task's output or a flow parameter: it has no value while the flow is compiled. "
    "Branch and map blocks are not available yet."
)


def _refuse(what: str, advice: str) -> Callable[..., NoReturn]:
    def method(_self: object, *_args: object) -> NoReturn:
        raise FlowBodyError(f"{what}{NO_VALUE} {advice}")

    return method


CONTROL = "Control flow must be declared in the graph, not computed at compile time."
COMPUTE = "Compute it inside a task, which gets the value."


@dataclass(eq=False)
class Handle:
    """A task's output or a flow parameter, as the flow body sees it."""

    source: Node | str  # a node, or the name of a flow parameter
    trace: "Trace"  # the flow body that made it; a handle is good only there

    def __getattr__(self, name: str) -> NoReturn:
        if name.startswith("__"):
            raise AttributeError(name)
        raise FlowBodyError(f"`.{name}`{NO_VALUE} {COMPUTE}")

    __bool__ = _refuse("`if`, `while`, `and`, `or` or `not`", CONTROL)
    __iter__ = _refuse("a `for` loop or unpacking", CONTROL)
    __len__ = _refuse("len()", CONTROL)
    __contains__ = _refuse("`in`", CONTROL)
    __getitem__ = _refuse("indexing", COMPUTE)
    __format__ = __str__ = _refuse("an f-string, format() or str()", COMPUTE)
    __index__ = __int__ = __float__ = _refuse("a conversion to a number", COMPUTE)
    __eq__ = __ne__ = __lt__ = __le__ = __gt__ = __ge__ = _refuse("a comparison", COMPUTE)
    __add__ = __radd__ = __sub__ = __rsub__ = __mul__ = __rmul__ = _refuse("arithmetic", COMPUTE)
    __truediv__ = __rtruediv__ = __floordiv__ = __rfloordiv__ = _refuse("arithmetic", COMPUTE)
    __mod__ = __pow__ = __neg__ = __pos__ = __abs__ = _refuse("arithmetic", COMPUTE)
    __hash__ = object.__hash__


@dataclass(eq=False)
class Trace:
    """What one run of a flow body produced."""

    nodes: list[Node] = field(default_factory=list)
    problems: list[Problem] = field(default_factory=list)

    def add(
        self,
        called: Task[..., object],
        args: tuple[object, ...],
        kwargs: dict[str, object],
        at: str,
    ) -> Handle:
        taken = {node.id for node in self.nodes}
        task_id, n = called.id, 1
        # A task used again gets `name_2`, `name_3`; an id from named() is kept, and checked later.
        while not called.named_by_user and task_id in taken:
            n += 1
            task_id = f"{called.id}_{n}"
        arguments: dict[str, object] = {}
        kinds = {parameter.kind for parameter in called.signature.parameters.values()}
        if kinds & {inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD}:
            self.problems.append(
                Problem(
                    "*args and **kwargs are not supported; a decorator under @task needs "
                    "functools.wraps to keep the function's own parameters",
                    task_id,
                    at,
                )
            )
        else:
            try:
                arguments = dict(called.signature.bind(*args, **kwargs).arguments)
            except TypeError as error:
                self.problems.append(Problem(str(error), task_id, at))
        node = Node(called, task_id, arguments, at)
        self.nodes.append(node)
        return Handle(node, self)

    def node_of(self, value: object, at: str) -> Node | None:
        """The node behind a value given to after(), or None after recording what is wrong."""
        problem = None
        if isinstance(value, Task):
            problem = f"after() got the task `{value.id}` itself; pass what calling it returned"
        elif not isinstance(value, Handle):
            problem = f"after() takes what task calls returned, not {type(value).__name__}"
        elif value.trace is not self:
            problem = "after() got a handle from another flow; handles cannot be shared"
        elif not isinstance(value.source, Node):
            problem = f"after() got flow parameter `{value.source}`; it orders tasks only"
        else:
            return value.source
        self.problems.append(Problem(problem, at=at))
        return None


_TRACE: contextvars.ContextVar[Trace | None] = contextvars.ContextVar("trace", default=None)
_PLAIN = {inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY}


def trace(target: Flow[..., object]) -> Trace:
    """Runs the flow body with a handle for each parameter, recording the tasks it calls."""
    result = Trace()
    parameters = inspect.signature(target.fn).parameters
    if any(parameter.kind not in _PLAIN for parameter in parameters.values()):
        return result  # the compiler reports the parameters; the body cannot be called by name
    params = {name: Handle(name, result) for name in parameters}
    token = _TRACE.set(result)
    try:
        target.fn(**params)
    # Any other exception is a bug in the flow body: it goes up with its traceback.
    except FlowBodyError as error:
        # The last line outside this module is the one in user code that did it.
        user = [
            f"{Path(frame.f_code.co_filename).name}:{line}"
            for frame, line in traceback.walk_tb(error.__traceback__)
            if frame.f_code.co_filename != __file__
        ]
        result.problems.append(Problem(str(error), at=user[-1] if user else None))
    finally:
        _TRACE.reset(token)
    return result


def _caller(frame: FrameType) -> str:
    return f"{Path(frame.f_code.co_filename).name}:{frame.f_lineno}"
