"""Imports one DAG file and describes its DAGs as graphs. Runs in a process of its own, see `build.py`.

Reads a request as JSON from stdin and writes the answer to the file that the request names, because the DAG file may
print. Everything here is about Airflow's meaning of a DAG; what a graph looks like is defined in
`crates/core/src/graph.rs`.
"""

import hashlib
import json
import os
import socket
import sys
from datetime import datetime
from pathlib import Path

FORMAT = 1
PLANNED_RUNS = 100
MOST_PAST_RUNS = 10_000


class Unsupported(Exception):
    """The DAG cannot be described as a graph."""


def isolate():
    """Cuts this process off from the network, or fails. On macOS `build.py` has done it already."""
    if sys.platform == "linux":
        user, group = os.getuid(), os.getgid()
        try:
            os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNET)
        except OSError as error:
            reason = f"cannot create a network namespace ({error.strerror})"
        else:
            Path("/proc/self/setgroups").write_text("deny")
            Path("/proc/self/uid_map").write_text(f"{user} {user} 1")
            Path("/proc/self/gid_map").write_text(f"{group} {group} 1")
            reason = "the network namespace has a network"
    else:
        reason = "the sandbox lets connections through"
    # Addresses reserved for documentation. Connecting a UDP socket sends nothing, it only looks for a route.
    for family, address in (socket.AF_INET, "192.0.2.1"), (socket.AF_INET6, "2001:db8::1"):
        with socket.socket(family, socket.SOCK_DGRAM) as probe:
            try:
                probe.connect((address, 9))
            except OSError:
                continue
        raise SystemExit(
            f"{reason}: run the compiler where it may create one, or in a container without network"
        )


class Comms:
    """Stands where a worker has the connection to its supervisor, so `Variable.get` takes the same path as there."""

    def __init__(self, variables):
        self.variables = variables
        self.undeclared = set()

    def send(self, message):
        from airflow.sdk.exceptions import ErrorType
        from airflow.sdk.execution_time.comms import ErrorResponse, VariableResult

        match type(message).__name__:
            case "GetVariable":
                value = self.variables.get(message.key)
                if message.key not in self.variables:
                    self.undeclared.add(f"variable {message.key}")
                if value is not None:
                    return VariableResult(key=message.key, value=value)
                return ErrorResponse(error=ErrorType.VARIABLE_NOT_FOUND)
            case "GetConnection":
                self.undeclared.add(f"connection {message.conn_id}")
                return ErrorResponse(error=ErrorType.CONNECTION_NOT_FOUND)
            case "MaskSecret":
                return None
            case other:
                self.undeclared.add(other)
                raise RuntimeError(f"{other} is not possible while a DAG file is imported")

    async def asend(self, message):
        return self.send(message)


def ms(moment):
    return None if moment is None else round(moment.timestamp() * 1000)


def span(delta):
    return round(delta.total_seconds() * 1000)


def schedule(dag, start, end, now):
    from airflow.sdk.definitions.timetables import interval, simple, trigger
    from airflow.serialization.decoders import decode_timetable
    from airflow.serialization.encoders import encode_timetable
    from airflow.timetables.base import TimeRestriction, Timetable
    from airflow.timetables.simple import OnceTimetable
    from dateutil.relativedelta import relativedelta
    from pendulum import instance

    table = dag.timetable
    if (
        isinstance(table, (interval.CronDataIntervalTimetable, trigger.CronTriggerTimetable))
        and "Partition" not in type(table).__name__
    ):
        if getattr(table, "interval", None):
            raise Unsupported("a cron trigger with a data interval of its own")
        if getattr(table, "run_immediately", False) is not False and start is None:
            raise Unsupported("run_immediately without a start date")
        zone = table.timezone if isinstance(table.timezone, str) else table.timezone.name
        return {
            "kind": "cron",
            "expression": table.expression,
            "tz": zone,
            "interval": isinstance(table, interval.CronDataIntervalTimetable),
        }
    if isinstance(table, (interval.DeltaDataIntervalTimetable, trigger.DeltaTriggerTimetable)):
        if isinstance(table.delta, relativedelta) or getattr(table, "interval", None):
            raise Unsupported(
                "a relative delta, or a delta trigger with a data interval of its own"
            )
        return {
            "kind": "every",
            "ms": span(table.delta),
            "anchor": ms(start) or 0,
            "interval": isinstance(table, interval.DeltaDataIntervalTimetable),
        }
    if type(table) is simple.NullTimetable:
        return None

    core = table if isinstance(table, Timetable) else decode_timetable(encode_timetable(table))
    name = type(core).__name__
    if "Asset" in name or "Partition" in name:
        raise Unsupported(f"schedules that depend on assets or partitions ({name})")
    if name == "ContinuousTimetable":
        raise Unsupported("the @continuous schedule")
    if isinstance(core, OnceTimetable) and start is None:
        raise Unsupported("@once without a start date")
    # A timetable of the user: ask it for its runs now, because the control plane never runs Python.
    runs, last = [], None
    limits = TimeRestriction(start and instance(start), end and instance(end), True)
    while sum(run["at"] > ms(now) for run in runs) < PLANNED_RUNS:
        info = core.next_dagrun_info(last_automated_data_interval=last, restriction=limits)
        if info is None:
            break
        runs.append(
            {
                "at": ms(info.run_after),
                "logical": ms(info.logical_date),
                "interval_start": ms(info.data_interval.start),
                "interval_end": ms(info.data_interval.end),
            }
        )
        if len(runs) > 1 and runs[-1]["at"] <= runs[-2]["at"]:
            raise Unsupported(f"{name} does not move forward in time")
        if len(runs) > MOST_PAST_RUNS + PLANNED_RUNS:
            raise Unsupported(
                f"{name} has more than {MOST_PAST_RUNS} runs between the start date and now"
            )
        last = info.data_interval
    if not dag.catchup:
        past = [run for run in runs if run["at"] <= ms(now)]
        runs = past[-1:] + runs[len(past) :]
    return {"kind": "dates", "runs": runs}


def lengths(operator):
    """What a mapped task is expanded over. The number of instances is the product."""
    from airflow.sdk.definitions._internal.expandinput import DictOfListsExpandInput
    from airflow.sdk.definitions.xcom_arg import MapXComArg, PlainXComArg

    def length(value):
        while isinstance(value, MapXComArg):  # `.map` keeps the length
            value = value.arg
        if isinstance(value, PlainXComArg):
            if value.key != "return_value":
                raise Unsupported(
                    f"{operator.task_id} is mapped over XCom {value.key} instead of a return value"
                )
            return {"task": value.operator.task_id}
        if hasattr(value, "iter_references"):
            raise Unsupported(f"{operator.task_id} is mapped over zipped or concatenated results")
        return {"literal": len(value)}

    source = operator._get_specified_expand_input()
    values = source.value.values() if isinstance(source, DictOfListsExpandInput) else [source.value]
    return [length(value) for value in values]


def priority(operator):
    from airflow.task.priority_strategy import (
        _AbsolutePriorityWeightStrategy,
        _DownstreamPriorityWeightStrategy,
        _UpstreamPriorityWeightStrategy,
        validate_and_load_priority_weight_strategy,
    )

    try:
        rule = type(validate_and_load_priority_weight_strategy(operator.weight_rule))
    except ValueError as reason:
        raise Unsupported(f"priority weight strategies of plugins ({reason})") from reason
    if rule is _AbsolutePriorityWeightStrategy:
        return operator.priority_weight
    relatives = operator.get_flat_relative_ids(upstream=rule is _UpstreamPriorityWeightStrategy)
    return operator.priority_weight + sum(
        operator.dag.task_dict[task].priority_weight for task in relatives
    )


def describe(operator):
    from airflow.sdk.definitions.mappedoperator import MappedOperator

    tasks = operator.dag.task_dict
    backoff = operator.retry_exponential_backoff
    task = {
        "id": operator.task_id,
        "after": sorted(operator.upstream_task_ids),
        "trigger_rule": str(getattr(operator.trigger_rule, "value", operator.trigger_rule)),
        "pool": operator.pool,
        "pool_slots": operator.pool_slots,
        "priority": priority(operator),
        "retries": operator.retries or 0,
        "retry_delay_ms": span(operator.retry_delay),
        "retry_backoff": 2.0 if backoff is True else float(backoff or 1),
        "max_retry_delay_ms": None
        if operator.max_retry_delay is None
        else span(operator.max_retry_delay),
        "mode": settings(operator).get("mode", "warm"),
    }
    if isinstance(operator, MappedOperator):
        task["expand"] = lengths(operator)
    if operator.is_setup:
        task["setup"] = True
    if not operator.is_teardown:
        setups = {
            setup.task_id for setup in operator.get_upstreams_only_setups()
        } - operator.upstream_task_ids
        if setups:
            task["setups"] = sorted(setups)
        return task
    # As `_evaluate_teardown_scope` in airflow/ti_deps/deps/trigger_rule_dep.py of Apache Airflow 3.4.1 (Apache-2.0).
    task["teardown"] = True
    task["fail_run"] = bool(operator.on_failure_fail_dagrun)
    indirect = operator.get_flat_relative_ids(upstream=True) - operator.upstream_task_ids
    own = [tasks[name] for name in operator.upstream_task_ids if tasks[name].is_setup]
    scope = {
        name for setup in own for name in setup.get_flat_relative_ids(upstream=False) & indirect
    }
    if scope:
        task["scope"] = sorted(scope)
    return task


def settings(operator):
    """What the author set for this orchestrator. Others ignore it."""
    return (operator.executor_config or {}).get("ostro", {})


def gaps(dag, start):
    """Pairs of a name and an explanation: what this DAG asks for and would silently not get. The owner of the DAG may
    accept these by name. Features that make the graph wrong raise `Unsupported` instead."""
    from airflow.sdk.definitions._internal.loop import LoopTaskGroup

    if dag.deadline:
        yield "deadline", "deadline alerts"
    if dag.dagrun_timeout:
        yield "dagrun-timeout", "dagrun_timeout: a run may take any time"
    if dag.fail_fast:
        yield "fail-fast", "fail_fast: other tasks go on after a failure"
    if dag.max_consecutive_failed_dag_runs:
        yield (
            "pause-after-failures",
            "max_consecutive_failed_dag_runs: the DAG is never paused by itself",
        )
    if dag.has_on_success_callback or dag.has_on_failure_callback:
        yield "dag-callbacks", "callbacks of the DAG are not called (those of tasks are)"
    if dag.is_paused_upon_creation:
        yield (
            "paused-upon-creation",
            "is_paused_upon_creation: the DAG is active as soon as it is published",
        )
    for name, task in sorted(dag.task_dict.items()):
        group = task.task_group
        while group is not None:
            if isinstance(group, LoopTaskGroup):
                raise Unsupported(f"task loops ({group.group_id})")
            if getattr(group, "is_mapped", False) or type(group).__name__ == "MappedTaskGroup":
                raise Unsupported(f"mapped task groups ({group.group_id})")
            group = group.parent_group
        kind = getattr(task, "operator_class", type(task))
        bases = (
            {f"{base.__module__}.{base.__name__}" for base in kind.__mro__}
            if isinstance(kind, type)
            else set()
        )
        if "airflow.providers.standard.operators.hitl.HITLOperator" in bases:
            raise Unsupported(f"human-in-the-loop tasks ({name})")
        if task.depends_on_past or task.wait_for_downstream:
            yield "depends-on-past", f"{name}: depends_on_past, wait_for_downstream"
        if task.max_active_tis_per_dag is not None or task.max_active_tis_per_dagrun is not None:
            yield "max-active-tis", f"{name}: max_active_tis_per_dag, max_active_tis_per_dagrun"
        if getattr(task, "start_from_trigger", False):
            yield (
                "start-from-trigger",
                f"{name}: start_from_trigger: a worker starts the task and it defers itself",
            )
        if task.run_as_user:
            yield "run-as-user", f"{name}: run_as_user"
        if set(task.executor_config or {}) - {"ostro"}:
            yield "executor-config", f"{name}: executor_config"
        if task.outlets:
            yield "asset-events", f"{name}: events of its outlets are not recorded"
        if task.start_date and start and task.start_date > max(start, dag.start_date or start):
            yield "task-dates", f"{name}: a start date of its own"
        if task.end_date and task.end_date != dag.end_date:
            yield "task-dates", f"{name}: an end date of its own"


def graph(dag, request, now):
    if dag.partial:
        raise Unsupported("a part of a DAG")
    tasks = list(dag.task_dict.values())
    # As `_time_restriction` in airflow/serialization/definitions/dag.py.
    start = min(
        (date for date in [dag.start_date, *(task.start_date for task in tasks)] if date),
        default=None,
    )
    ends = [task.end_date for task in tasks]
    end = (
        max([*ends, *([dag.end_date] if dag.end_date else [])])
        if ends and all(ends)
        else dag.end_date
    )
    found = [{"name": name, "what": what} for name, what in gaps(dag, start)]
    queues = {task.queue for task in tasks}
    group = request["group"] or (queues.pop() if len(queues) == 1 else None)
    if tasks and group is None:
        raise Unsupported(
            f"tasks in different queues ({', '.join(sorted(queues))}): choose a worker group with --group"
        )
    return {
        "format": FORMAT,
        "dag_id": dag.dag_id,
        "file": request["file"],
        "worker_group": group or "default",
        "schedule": schedule(dag, start, end, now),
        "catchup": bool(dag.catchup),
        "start_ms": ms(start),
        "end_ms": ms(end),
        "max_active_runs": dag.max_active_runs,
        "max_active_tasks": dag.max_active_tasks,
        "tasks": [describe(task) for task in sorted(tasks, key=lambda task: task.task_id)],
    }, found


def sources(bundle, file):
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


def extract(request):
    from airflow.dag_processing.dagbag import BundleDagBag
    from airflow.sdk.execution_time import task_runner

    bundle = Path(request["bundle"])
    comms = task_runner.SUPERVISOR_COMMS = Comms(request["variables"])
    # Exactly as the worker does it later, in `task_runner.parse`.
    bag = BundleDagBag(
        dag_folder=str(bundle / request["file"]),
        safe_mode=False,
        load_op_links=False,
        bundle_path=bundle,
        bundle_name="dags",
    )
    answer = {
        "errors": list(bag.import_errors.values()),
        "undeclared": sorted(comms.undeclared),
        "dags": [],
    }
    for dag_id, dag in sorted(bag.dags.items()):
        entry = {"dag_id": dag_id}
        try:
            entry["graph"], entry["gaps"] = graph(
                dag, request, datetime.fromisoformat(request["now"])
            )
        except Unsupported as reason:
            entry["unsupported"] = str(reason)
        answer["dags"].append(entry)
    answer["undeclared"] = sorted(comms.undeclared)
    answer["sources"] = sources(bundle, request["file"])
    return answer


if __name__ == "__main__":
    ask = json.load(sys.stdin)
    isolate()
    Path(ask["answer"]).write_text(json.dumps(extract(ask)))
