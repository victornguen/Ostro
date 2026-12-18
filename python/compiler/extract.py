"""Imports one DAG file and describes its DAGs as graphs. Runs in a process of its own, see
`build.py`.

Reads a request as JSON from stdin and writes the answer to the file that the request names,
because the DAG file may print. Everything here is about Airflow's meaning of a DAG; what a graph
looks like is defined in `crates/core/src/graph.rs`.

Order matters: `isolate()` cuts the network, and only after it may anything import Airflow,
because that can import the DAG file's own modules. So every import of Airflow is inside a function
that is only called after `isolate()`. Imports for annotations only sit under `TYPE_CHECKING`.

This file is run as a script: it cannot import its neighbours. `build.py` imports the types from
here.
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
import sys
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Literal, NotRequired, TypedDict, cast, final

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence, Sized
    from datetime import timedelta

    from airflow.sdk import DAG
    from airflow.sdk.bases.timetable import BaseTimetable
    from airflow.sdk.definitions.mappedoperator import MappedOperator
    from airflow.sdk.definitions.timetables.interval import (
        CronDataIntervalTimetable,
        DeltaDataIntervalTimetable,
    )
    from airflow.sdk.definitions.timetables.trigger import (
        CronTriggerTimetable,
        DeltaTriggerTimetable,
    )
    from airflow.sdk.execution_time.comms import ErrorResponse, VariableResult
    from airflow.sdk.types import Operator
    from airflow.timetables.base import DataInterval, Timetable

# Version of the graph's shape, as `FORMAT` in `crates/core/src/graph.rs`.
FORMAT = 1
# How many runs after `now` are asked from a timetable written in Python.
PLANNED_RUNS = 100
# Most runs that may lie between the start date and `now`. More is refused, not planned for ever.
MOST_PAST_RUNS = 10_000
MILLISECONDS_PER_SECOND = 1000
# Any port will do: connecting a UDP socket sends nothing.
PROBE_PORT = 9
# Documentation addresses (RFC 5737, RFC 3849) that no network may route.
PROBE_ADDRESSES = ((socket.AF_INET, "192.0.2.1"), (socket.AF_INET6, "2001:db8::1"))
# The key of `executor_config` that is meant for this orchestrator. Other executors ignore it.
SETTINGS_KEY = "ostro"
DEFAULT_MODE = "warm"
# As `Mode` in `crates/core/src/graph.rs`.
MODES = ("process", "warm")
DEFAULT_WORKER_GROUP = "default"
# Airflow has several timetables that wait for assets or partitions and no base class in common, and
# plugins add their own, even as subclasses of a cron timetable. What they share is the words in
# their names.
ASSET_WORD = "Asset"
PARTITION_WORD = "Partition"
# Matched by name along the base classes of an operator: the provider that defines it may not be
# installed.
HITL_OPERATOR = "airflow.providers.standard.operators.hitl.HITLOperator"


class UnsupportedError(Exception):
    """The DAG cannot be described as a graph."""


class GapName(StrEnum):
    """A feature that a DAG asks for and would silently not get. Its owner may accept it by name
    with `--allow`."""

    DEADLINE = "deadline"
    DAGRUN_TIMEOUT = "dagrun-timeout"
    FAIL_FAST = "fail-fast"
    PAUSE_AFTER_FAILURES = "pause-after-failures"
    DAG_CALLBACKS = "dag-callbacks"
    PAUSED_UPON_CREATION = "paused-upon-creation"
    DEPENDS_ON_PAST = "depends-on-past"
    MAX_ACTIVE_TIS = "max-active-tis"
    START_FROM_TRIGGER = "start-from-trigger"
    RUN_AS_USER = "run-as-user"
    EXECUTOR_CONFIG = "executor-config"
    ASSET_EVENTS = "asset-events"
    TASK_DATES = "task-dates"


# What the parent sends, and what this process answers. `build.py` reads these types; the graph is
# what the control plane reads.


class Request(TypedDict):
    bundle: str
    file: str
    now: str
    group: str | None
    variables: dict[str, str | None]


class ChildRequest(Request):
    answer: str  # the file that the answer goes to


class Gap(TypedDict):
    name: str
    what: str


class Run(TypedDict):
    at: int
    logical: int
    interval_start: int
    interval_end: int


class CronSchedule(TypedDict):
    kind: Literal["cron"]
    expression: str
    tz: str
    interval: bool


class EverySchedule(TypedDict):
    kind: Literal["every"]
    ms: int
    anchor: int
    interval: bool


class DatesSchedule(TypedDict):
    kind: Literal["dates"]
    runs: list[Run]


type Schedule = CronSchedule | EverySchedule | DatesSchedule


class TaskLength(TypedDict):
    task: str


class LiteralLength(TypedDict):
    literal: int


type Length = TaskLength | LiteralLength


class Task(TypedDict):
    id: str
    after: list[str]
    trigger_rule: str
    pool: str
    pool_slots: int
    priority: int
    retries: int
    retry_delay_ms: int
    retry_backoff: float
    max_retry_delay_ms: int | None
    mode: str
    expand: NotRequired[list[Length]]
    setup: NotRequired[bool]
    setups: NotRequired[list[str]]
    teardown: NotRequired[bool]
    fail_run: NotRequired[bool]
    scope: NotRequired[list[str]]


class Graph(TypedDict):
    format: int
    dag_id: str
    file: str
    worker_group: str
    schedule: Schedule | None
    catchup: bool
    start_ms: int | None
    end_ms: int | None
    max_active_runs: int
    max_active_tasks: int
    tasks: list[Task]


@final  # so that `"unsupported" in entry` tells the two apart
class DescribedDag(TypedDict):
    dag_id: str
    graph: Graph
    gaps: list[Gap]


@final
class RefusedDag(TypedDict):
    dag_id: str
    unsupported: str


type DagAnswer = DescribedDag | RefusedDag


class Answer(TypedDict):
    errors: list[str]
    undeclared: list[str]
    dags: list[DagAnswer]
    sources: dict[str, str]


def cut_off_network() -> str:
    """Cuts this process off from the network where it can. The result says what is wrong if a
    network is still there."""
    if sys.platform != "linux":
        # On macOS `build.py` has run this process under `sandbox-exec` already.
        return "the sandbox lets connections through"
    user, group = os.getuid(), os.getgid()
    try:
        os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNET)
    except OSError as error:
        return f"cannot create a network namespace ({error.strerror})"
    # The new namespace knows this user and group only, mapped to themselves. A process without
    # privileges may write the group map only after it has denied `setgroups`.
    Path("/proc/self/setgroups").write_text("deny")
    Path("/proc/self/uid_map").write_text(f"{user} {user} 1")
    Path("/proc/self/gid_map").write_text(f"{group} {group} 1")
    return "the network namespace has a network"


def isolate() -> None:
    """Cuts this process off from the network, or fails."""
    reason = cut_off_network()
    # Connecting a UDP socket sends nothing, it only looks for a route.
    for family, address in PROBE_ADDRESSES:
        with socket.socket(family, socket.SOCK_DGRAM) as probe:
            try:
                probe.connect((address, PROBE_PORT))
            except OSError:
                continue
        raise SystemExit(
            f"{reason}: run the compiler where it may create one, or in a container without network"
        )


class Comms:
    """Stands where a worker has the connection to its supervisor, so `Variable.get` takes the same
    path as there."""

    def __init__(self, variables: Mapping[str, str | None]) -> None:
        self.variables = variables
        self.undeclared: set[str] = set()

    def send(self, message: object) -> ErrorResponse | VariableResult | None:
        # Called from the DAG file's import, so after `isolate()`.
        from airflow.sdk.exceptions import ErrorType
        from airflow.sdk.execution_time.comms import (
            ErrorResponse,
            GetConnection,
            GetVariable,
            MaskSecret,
            VariableResult,
        )

        match message:
            case GetVariable():
                value = self.variables.get(message.key)
                if message.key not in self.variables:
                    self.undeclared.add(f"variable {message.key}")
                if value is not None:
                    return VariableResult(key=message.key, value=value)
                return ErrorResponse(error=ErrorType.VARIABLE_NOT_FOUND)
            case GetConnection():
                self.undeclared.add(f"connection {message.conn_id}")
                return ErrorResponse(error=ErrorType.CONNECTION_NOT_FOUND)
            case MaskSecret():
                return None
            case _:
                other = type(message).__name__
                self.undeclared.add(other)
                raise RuntimeError(f"{other} is not possible while a DAG file is imported")

    async def asend(self, message: object) -> ErrorResponse | VariableResult | None:
        return self.send(message)


def epoch_ms(moment: datetime) -> int:
    return round(moment.timestamp() * MILLISECONDS_PER_SECOND)


def optional_epoch_ms(moment: datetime | None) -> int | None:
    return None if moment is None else epoch_ms(moment)


def duration_ms(delta: timedelta) -> int:
    return round(delta.total_seconds() * MILLISECONDS_PER_SECOND)


def describe_schedule(
    dag: DAG, start: datetime | None, end: datetime | None, now: datetime
) -> Schedule | None:
    """The timetable as the control plane can follow it. None: the DAG runs only when triggered."""
    from airflow.sdk.definitions.timetables import (
        interval,
        simple,
        trigger,
    )

    table = dag.timetable
    cron_kinds = (interval.CronDataIntervalTimetable, trigger.CronTriggerTimetable)
    delta_kinds = (interval.DeltaDataIntervalTimetable, trigger.DeltaTriggerTimetable)
    if isinstance(table, cron_kinds):
        # A subclass of a partitioned timetable keeps the word in a base class only.
        if any(PARTITION_WORD in base.__name__ for base in type(table).__mro__):
            raise UnsupportedError(
                f"schedules that depend on assets or partitions ({type(table).__name__})"
            )
        return cron_schedule(table, start)
    if isinstance(table, delta_kinds):
        return delta_schedule(table, start)
    if type(table) is simple.NullTimetable:
        return None
    return dates_schedule(table, start, end, now, catchup=bool(dag.catchup))


def cron_schedule(
    table: CronDataIntervalTimetable | CronTriggerTimetable, start: datetime | None
) -> CronSchedule:
    from airflow.sdk.definitions.timetables.interval import (
        CronDataIntervalTimetable,
    )

    if getattr(table, "interval", None):
        raise UnsupportedError("a cron trigger with a data interval of its own")
    # False, True or a delay: every one of the last two needs a start date.
    run_immediately = getattr(table, "run_immediately", False)
    if run_immediately is not False and start is None:
        raise UnsupportedError("run_immediately without a start date")
    zone = table.timezone if isinstance(table.timezone, str) else table.timezone.name
    return {
        "kind": "cron",
        "expression": table.expression,
        "tz": zone,
        "interval": isinstance(table, CronDataIntervalTimetable),
    }


def delta_schedule(
    table: DeltaDataIntervalTimetable | DeltaTriggerTimetable, start: datetime | None
) -> EverySchedule:
    from airflow.sdk.definitions.timetables.interval import (
        DeltaDataIntervalTimetable,
    )
    from dateutil.relativedelta import relativedelta

    if isinstance(table.delta, relativedelta) or getattr(table, "interval", None):
        raise UnsupportedError(
            "a relative delta, or a delta trigger with a data interval of its own"
        )
    return {
        "kind": "every",
        "ms": duration_ms(table.delta),
        "anchor": optional_epoch_ms(start) or 0,
        "interval": isinstance(table, DeltaDataIntervalTimetable),
    }


def dates_schedule(
    table: BaseTimetable | Timetable,
    start: datetime | None,
    end: datetime | None,
    now: datetime,
    *,
    catchup: bool,
) -> DatesSchedule:
    """A timetable of the user: asks it for its runs now, as the control plane never runs Python."""
    from airflow.serialization.decoders import decode_timetable
    from airflow.serialization.encoders import encode_timetable
    from airflow.timetables.base import Timetable

    core = table if isinstance(table, Timetable) else decode_timetable(encode_timetable(table))
    refuse_timetable(core, start)
    now_ms = epoch_ms(now)
    runs = planned_runs(core, start, end, now_ms)
    if not catchup:
        runs = skip_missed_runs(runs, now_ms)
    return {"kind": "dates", "runs": runs}


def refuse_timetable(core: Timetable, start: datetime | None) -> None:
    from airflow.timetables.simple import (
        ContinuousTimetable,
        OnceTimetable,
    )

    name = type(core).__name__
    if ASSET_WORD in name or PARTITION_WORD in name:
        raise UnsupportedError(f"schedules that depend on assets or partitions ({name})")
    if type(core) is ContinuousTimetable:
        raise UnsupportedError("the @continuous schedule")
    if isinstance(core, OnceTimetable) and start is None:
        raise UnsupportedError("@once without a start date")


def planned_runs(
    core: Timetable, start: datetime | None, end: datetime | None, now_ms: int
) -> list[Run]:
    from airflow.timetables.base import TimeRestriction
    from pendulum import instance

    name = type(core).__name__
    earliest = instance(start) if start is not None else None
    latest = instance(end) if end is not None else None
    # catchup=True: nothing before `now` is skipped here, `skip_missed_runs` does it for DAGs
    # without catch-up.
    limits = TimeRestriction(earliest, latest, catchup=True)
    runs: list[Run] = []
    future_runs = 0
    last = None
    while future_runs < PLANNED_RUNS:
        info = core.next_dagrun_info(last_automated_data_interval=last, restriction=limits)
        if info is None:
            break
        # The logical date is the start of the data interval, and the control plane needs both.
        if info.data_interval is None:
            raise UnsupportedError(
                f"{name} plans a run without a data interval, so without a logical date"
            )
        run = planned_run(info.run_after, info.data_interval)
        runs.append(run)
        future_runs += run["at"] > now_ms
        if len(runs) > 1 and runs[-1]["at"] <= runs[-2]["at"]:
            raise UnsupportedError(f"{name} does not move forward in time")
        if len(runs) > MOST_PAST_RUNS + PLANNED_RUNS:
            raise UnsupportedError(
                f"{name} has more than {MOST_PAST_RUNS} runs between the start date and now"
            )
        last = info.data_interval
    return runs


def planned_run(run_after: datetime, data_interval: DataInterval) -> Run:
    return {
        "at": epoch_ms(run_after),
        "logical": epoch_ms(data_interval.start),
        "interval_start": epoch_ms(data_interval.start),
        "interval_end": epoch_ms(data_interval.end),
    }


def skip_missed_runs(runs: list[Run], now_ms: int) -> list[Run]:
    """Without catch-up only the latest run that is already due is kept, and those still to come."""
    past = [run for run in runs if run["at"] <= now_ms]
    return past[-1:] + runs[len(past) :]


def expand_length(task_id: str, value: object) -> Length:
    from airflow.sdk.bases.xcom import BaseXCom
    from airflow.sdk.definitions.xcom_arg import (
        MapXComArg,
        PlainXComArg,
    )

    while isinstance(value, MapXComArg):  # `.map` keeps the length
        value = value.arg
    if isinstance(value, PlainXComArg):
        if value.key != BaseXCom.XCOM_RETURN_KEY:
            raise UnsupportedError(
                f"{task_id} is mapped over XCom {value.key} instead of a return value"
            )
        return {"task": value.operator.task_id}
    if hasattr(value, "iter_references"):
        raise UnsupportedError(f"{task_id} is mapped over zipped or concatenated results")
    return {"literal": len(cast("Sized", value))}


def expand_lengths(operator: MappedOperator) -> list[Length]:
    """What a mapped task is expanded over. The number of instances is the product."""
    from airflow.sdk.definitions._internal.expandinput import (
        DictOfListsExpandInput,
    )

    source = operator._get_specified_expand_input()
    if isinstance(source, DictOfListsExpandInput):
        values = list(source.value.values())
    else:
        values = [source.value]
    return [expand_length(operator.task_id, value) for value in values]


def effective_priority(operator: Operator) -> int:
    """The priority weight with the weights of the tasks the strategy adds up."""
    from airflow.task.priority_strategy import (
        _AbsolutePriorityWeightStrategy,
        _DownstreamPriorityWeightStrategy,
        _UpstreamPriorityWeightStrategy,
        validate_and_load_priority_weight_strategy,
    )

    try:
        # The SDK and the core each declare their own protocol for the same strategy objects.
        weight_rule = operator.weight_rule
        strategy = validate_and_load_priority_weight_strategy(weight_rule)  # type: ignore[arg-type]
        rule = type(strategy)
    except ValueError as reason:
        raise UnsupportedError(f"priority weight strategies of plugins ({reason})") from reason
    if rule is _AbsolutePriorityWeightStrategy:
        return operator.priority_weight
    # A plugin's strategy is asked for each task instance while the DAG runs.
    if rule not in (_UpstreamPriorityWeightStrategy, _DownstreamPriorityWeightStrategy):
        raise UnsupportedError(f"priority weight strategies of plugins ({rule.__name__})")
    relatives = operator.get_flat_relative_ids(upstream=rule is _UpstreamPriorityWeightStrategy)
    siblings = sibling_tasks(operator)
    return operator.priority_weight + sum(siblings[task].priority_weight for task in relatives)


def retry_backoff_factor(backoff: float | bool) -> float:
    """1 is a constant delay, which is also what 0 and False say. True doubles it, as in Airflow."""
    return 2.0 if backoff is True else float(backoff or 1)


def sibling_tasks(operator: Operator) -> dict[str, Operator]:
    """All tasks of the DAG that the operator belongs to. A task found in a DAG file has one."""
    return cast("DAG", operator.dag).task_dict


def task_mode(operator: Operator) -> str:
    """How a worker starts the task, from what the author set for this orchestrator. Airflow passes
    `executor_config` to the executor as it is, so this part is checked here and nowhere else."""
    name = operator.task_id
    where = f"executor_config[{SETTINGS_KEY!r}]"
    settings = (operator.executor_config or {}).get(SETTINGS_KEY, {})
    if not isinstance(settings, dict):
        raise UnsupportedError(f"{name}: {where} is not a dict")
    unknown = settings.keys() - {"mode"}
    if unknown:
        raise UnsupportedError(
            f"{name}: unknown settings under {where}: {', '.join(sorted(unknown))}"
        )
    mode = settings.get("mode", DEFAULT_MODE)
    if mode not in MODES:
        raise UnsupportedError(f"{name}: mode {mode!r} is not one of: {', '.join(MODES)}")
    return str(mode)


def max_retry_delay_ms(operator: Operator) -> int | None:
    if operator.max_retry_delay is None:
        return None
    # Typed as `timedelta | float`, but Airflow converts a number when the operator is created.
    return duration_ms(operator.max_retry_delay)  # type: ignore[arg-type]


def describe_task(operator: Operator) -> Task:
    from airflow.sdk.definitions.mappedoperator import (
        MappedOperator,
    )

    task: Task = {
        "id": operator.task_id,
        "after": sorted(operator.upstream_task_ids),
        "trigger_rule": str(getattr(operator.trigger_rule, "value", operator.trigger_rule)),
        "pool": operator.pool,
        "pool_slots": operator.pool_slots,
        "priority": effective_priority(operator),
        "retries": operator.retries or 0,
        "retry_delay_ms": duration_ms(operator.retry_delay),
        "retry_backoff": retry_backoff_factor(operator.retry_exponential_backoff),
        "max_retry_delay_ms": max_retry_delay_ms(operator),
        "mode": task_mode(operator),
    }
    if isinstance(operator, MappedOperator):
        task["expand"] = expand_lengths(operator)
    if operator.is_setup:
        task["setup"] = True
    if operator.is_teardown:
        task["teardown"] = True
        task["fail_run"] = bool(operator.on_failure_fail_dagrun)
        scope = teardown_scope(operator)
        if scope:
            task["scope"] = sorted(scope)
    else:
        setups = distant_setups(operator)
        if setups:
            task["setups"] = sorted(setups)
    return task


def distant_setups(operator: Operator) -> set[str]:
    """Setup tasks further upstream that must succeed first. A direct dependency says it already."""
    setups = {setup.task_id for setup in operator.get_upstreams_only_setups()}
    return setups - operator.upstream_task_ids


def teardown_scope(operator: Operator) -> set[str]:
    """The tasks between a teardown and its setups."""
    # As `_evaluate_teardown_scope` in airflow/ti_deps/deps/trigger_rule_dep.py of Apache Airflow
    # 3.4.1 (Apache-2.0).
    tasks = sibling_tasks(operator)
    indirect = operator.get_flat_relative_ids(upstream=True) - operator.upstream_task_ids
    own_setups = [tasks[name] for name in operator.upstream_task_ids if tasks[name].is_setup]
    return {
        name
        for setup in own_setups
        for name in setup.get_flat_relative_ids(upstream=False) & indirect
    }


def refuse_unsupported_task(name: str, task: Operator) -> None:
    """Features that make the graph wrong: they are refused, not left out."""
    from airflow.sdk.definitions._internal.loop import (
        LoopTaskGroup,
    )
    from airflow.sdk.definitions.taskgroup import MappedTaskGroup

    group = task.task_group
    while group is not None:
        if isinstance(group, LoopTaskGroup):
            raise UnsupportedError(f"task loops ({group.group_id})")
        if isinstance(group, MappedTaskGroup) or getattr(group, "is_mapped", False):
            raise UnsupportedError(f"mapped task groups ({group.group_id})")
        group = group.parent_group
    if HITL_OPERATOR in base_class_names(task):
        raise UnsupportedError(f"human-in-the-loop tasks ({name})")


def base_class_names(task: Operator) -> set[str]:
    """`module.Class` of the operator and all its bases."""
    # A mapped task keeps the class of its operator in `operator_class`.
    kind = getattr(task, "operator_class", type(task))
    if not isinstance(kind, type):
        return set()
    return {f"{base.__module__}.{base.__name__}" for base in kind.__mro__}


def dag_gaps(dag: DAG) -> Iterator[Gap]:
    if dag.deadline:
        yield Gap(name=GapName.DEADLINE, what="deadline alerts")
    if dag.dagrun_timeout:
        yield Gap(name=GapName.DAGRUN_TIMEOUT, what="dagrun_timeout: a run may take any time")
    if dag.fail_fast:
        yield Gap(name=GapName.FAIL_FAST, what="fail_fast: other tasks go on after a failure")
    if dag.max_consecutive_failed_dag_runs:
        yield Gap(
            name=GapName.PAUSE_AFTER_FAILURES,
            what="max_consecutive_failed_dag_runs: the DAG is never paused by itself",
        )
    if dag.has_on_success_callback or dag.has_on_failure_callback:
        yield Gap(
            name=GapName.DAG_CALLBACKS,
            what="callbacks of the DAG are not called (those of tasks are)",
        )
    if dag.is_paused_upon_creation:
        yield Gap(
            name=GapName.PAUSED_UPON_CREATION,
            what="is_paused_upon_creation: the DAG is active as soon as it is published",
        )


def task_gaps(name: str, task: Operator, dag: DAG, start: datetime | None) -> Iterator[Gap]:
    if task.depends_on_past or task.wait_for_downstream:
        yield Gap(
            name=GapName.DEPENDS_ON_PAST, what=f"{name}: depends_on_past, wait_for_downstream"
        )
    if task.max_active_tis_per_dag is not None or task.max_active_tis_per_dagrun is not None:
        yield Gap(
            name=GapName.MAX_ACTIVE_TIS,
            what=f"{name}: max_active_tis_per_dag, max_active_tis_per_dagrun",
        )
    if getattr(task, "start_from_trigger", False):
        yield Gap(
            name=GapName.START_FROM_TRIGGER,
            what=f"{name}: start_from_trigger: a worker starts the task and it defers itself",
        )
    if task.run_as_user:
        yield Gap(name=GapName.RUN_AS_USER, what=f"{name}: run_as_user")
    if set(task.executor_config or {}) - {SETTINGS_KEY}:
        yield Gap(name=GapName.EXECUTOR_CONFIG, what=f"{name}: executor_config")
    if task.outlets:
        yield Gap(name=GapName.ASSET_EVENTS, what=f"{name}: events of its outlets are not recorded")
    if starts_after_dag(task, dag, start):
        yield Gap(name=GapName.TASK_DATES, what=f"{name}: a start date of its own")
    if task.end_date and task.end_date != dag.end_date:
        yield Gap(name=GapName.TASK_DATES, what=f"{name}: an end date of its own")


def starts_after_dag(task: Operator, dag: DAG, start: datetime | None) -> bool:
    if not (task.start_date and start):
        return False
    return task.start_date > max(start, dag.start_date or start)


def find_gaps(dag: DAG, start: datetime | None) -> list[Gap]:
    """What this DAG asks for and would silently not get, see `GapName`. Refuses what cannot be left
    out."""
    gaps = list(dag_gaps(dag))
    for name, task in sorted(dag.task_dict.items()):
        refuse_unsupported_task(name, task)
        gaps.extend(task_gaps(name, task, dag, start))
    return gaps


def time_bounds(dag: DAG) -> tuple[datetime | None, datetime | None]:
    """The first and the last moment that a run of the DAG may cover."""
    # As `_time_restriction` in airflow/serialization/definitions/dag.py.
    tasks = list(dag.task_dict.values())
    start_dates = [date for date in [dag.start_date, *(task.start_date for task in tasks)] if date]
    start = min(start_dates, default=None)
    end_dates = [task.end_date for task in tasks if task.end_date]
    # A task without an end date may run as long as the DAG does: then only the DAG's end counts.
    if tasks and len(end_dates) == len(tasks):
        if dag.end_date:
            end_dates.append(dag.end_date)
        return start, max(end_dates)
    return start, dag.end_date


def worker_group(tasks: Sequence[Operator], requested: str | None) -> str:
    """The group of workers that carries the DAG: the one asked for, or the queue of its tasks."""
    queues = {task.queue for task in tasks}
    group: str | None
    if requested:
        group = requested
    elif len(queues) == 1:
        group = queues.pop()
    else:
        group = None
    if tasks and group is None:
        raise UnsupportedError(
            f"tasks in different queues ({', '.join(sorted(queues))}): choose a worker group with"
            " --group"
        )
    return group or DEFAULT_WORKER_GROUP


def describe_dag(dag_id: str, dag: DAG, request: Request, now: datetime) -> DescribedDag:
    if dag.partial:
        raise UnsupportedError("a part of a DAG")
    tasks = list(dag.task_dict.values())
    start, end = time_bounds(dag)
    gaps = find_gaps(dag, start)
    group = worker_group(tasks, request["group"])
    graph: Graph = {
        "format": FORMAT,
        "dag_id": dag.dag_id,
        "file": request["file"],
        "worker_group": group,
        "schedule": describe_schedule(dag, start, end, now),
        "catchup": bool(dag.catchup),
        "start_ms": optional_epoch_ms(start),
        "end_ms": optional_epoch_ms(end),
        "max_active_runs": dag.max_active_runs,
        "max_active_tasks": dag.max_active_tasks,
        "tasks": [describe_task(task) for task in sorted(tasks, key=lambda task: task.task_id)],
    }
    return {"dag_id": dag_id, "graph": graph, "gaps": gaps}


def source_digests(bundle: Path, file: str) -> dict[str, str]:
    """Digests of the files in the bundle that the import has read."""
    paths = {bundle / file}
    for module in list(sys.modules.values()):
        path = getattr(module, "__file__", None)
        if isinstance(path, str) and Path(path).is_relative_to(bundle):
            paths.add(Path(path))
    return {
        str(path.relative_to(bundle)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(paths)
    }


def describe_file(request: Request) -> Answer:
    """Imports the DAG file as a worker would, and describes the DAGs it defines."""
    from airflow.dag_processing.dagbag import BundleDagBag
    from airflow.sdk.execution_time import task_runner

    bundle = Path(request["bundle"])
    comms = Comms(request["variables"])
    # A stand-in with the same `send` and `asend`, so it is not a `CommsDecoder`.
    task_runner.SUPERVISOR_COMMS = comms  # type: ignore[assignment]
    # Exactly as the worker does it later, in `task_runner.parse`.
    bag = BundleDagBag(
        dag_folder=str(bundle / request["file"]),
        safe_mode=False,
        load_op_links=False,
        bundle_path=bundle,
        bundle_name="dags",
    )
    errors = list(bag.import_errors.values())
    now = datetime.fromisoformat(request["now"])
    dags: list[DagAnswer] = []
    for dag_id, dag in sorted(bag.dags.items()):
        try:
            dags.append(describe_dag(dag_id, cast("DAG", dag), request, now))
        except UnsupportedError as reason:
            dags.append({"dag_id": dag_id, "unsupported": str(reason)})
    return {
        "errors": errors,
        # After the DAGs: a timetable that is asked for its runs may read a Variable as well.
        "undeclared": sorted(comms.undeclared),
        "dags": dags,
        "sources": source_digests(bundle, request["file"]),
    }


def main() -> None:
    request: ChildRequest = json.load(sys.stdin)
    isolate()
    Path(request["answer"]).write_text(json.dumps(describe_file(request)))


if __name__ == "__main__":
    main()
