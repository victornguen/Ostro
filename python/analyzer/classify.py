"""What the rules say about a name or an expression. Pure: nothing here keeps state or reports."""

import ast
import builtins
import sys
from collections.abc import Mapping
from typing import NamedTuple

from . import rules
from .model import Severity, TaskKind, Verdict
from .project import Definition, FunctionNode, decorator_target
from .resolve import LOCAL_PREFIX, MAX_INHERITANCE_DEPTH, UNRESOLVED, Scope


def is_within(name: str, parent: str) -> bool:
    """`name` is `parent` or lies below it. A `parent` that ends in a dot is a prefix already."""
    prefix = parent if parent.endswith(".") else f"{parent}."
    return name == parent or name.startswith(prefix)


def matches(name: str, table: Mapping[str, str]) -> str | None:
    """The value of the first key in `table` that `name` is or lies within."""
    for key, value in table.items():
        if is_within(name, key):
            return value
    return None


def is_airflow(name: str) -> bool:
    return name.partition(".")[0] == "airflow"


def import_verdict(name: str) -> Verdict | None:
    """What importing `name` means for a DAG, or None when it is fine or not an Airflow import."""
    manual = matches(name, rules.MANUAL_MODULES) or matches(name, rules.MANUAL_NAMES)
    if manual:
        return Verdict(Severity.MANUAL, f"imports {name}: {manual}")
    uncovered = matches(name, rules.UNCOVERED)
    if uncovered:
        return Verdict(Severity.UNKNOWN, f"uses {uncovered}, which no design decision covers yet")
    if is_airflow(name) and not _is_known_airflow(name):
        return Verdict(Severity.UNKNOWN, f"imports {name}: not known to work through the Task SDK")
    return None


def _is_known_airflow(name: str) -> bool:
    return (
        name == "airflow"
        or name in rules.KNOWN_NAMES
        or any(is_within(name, module) for module in rules.KNOWN_MODULES)
    )


def classify_call(name: str, arguments: int) -> Verdict | None:
    """What calling `name` with `arguments` arguments at parse time means, or None for nothing."""
    source = matches(name, rules.INPUT_CALLS)
    if source is None and arguments < rules.CLOCK_UNLESS_GIVEN.get(name, 0):
        source = "current time"
    if source:
        return Verdict(Severity.NEEDS_INPUTS, f"reads {source} ({name}) while the file is parsed")
    if name in rules.DYNAMIC_CODE:
        return Verdict(Severity.UNKNOWN, f"runs dynamic code ({name})")
    method_source = rules.INPUT_METHODS.get(name.rpartition(".")[2])
    if method_source:
        return Verdict(
            Severity.NEEDS_INPUTS, f"reads a {method_source} ({name}) while the file is parsed"
        )
    return None


def is_from_unanalyzed_package(name: str) -> bool:
    """Whether `name` points into third-party code that is neither read nor known to be harmless."""
    head = name.partition(".")[0]
    harmless = (
        name.startswith(LOCAL_PREFIX)
        or head == "airflow"
        or hasattr(builtins, head)
        or head in sys.stdlib_module_names
        or name.startswith(rules.PURE_PREFIXES)
    )
    return not harmless


def inherits(scope: Scope, definition: Definition, suffix: str, depth: int = 0) -> bool:
    """Whether a class of the scanned tree derives from an Airflow class ending in `suffix`."""
    module, node = definition
    if not isinstance(node, ast.ClassDef) or depth > MAX_INHERITANCE_DEPTH:
        return False
    in_class_module = scope.in_module(module)
    for base in node.bases:
        name = in_class_module.qualify(base) or ""
        if name.startswith("airflow.") and name.endswith(suffix):
            return True
        parent = in_class_module.definition(name)
        if (
            parent is not None
            and parent.node is not node
            and inherits(in_class_module, parent, suffix, depth + 1)
        ):
            return True
    return False


def task_kind(scope: Scope, name: str | None) -> TaskKind | None:
    """What calling `name` creates, or None when it is not a task."""
    if name is None:
        return None
    label = name.rpartition(".")[2]
    operator_like = label.endswith(rules.OPERATOR_SUFFIXES)
    if name.startswith("airflow."):
        return TaskKind(label, "Sensor" in label, trusted=True) if operator_like else None
    found = scope.definition(name)
    if found is None:
        outside_the_tree = operator_like and "." in name
        return TaskKind(label, "Sensor" in label, trusted=False) if outside_the_tree else None
    if isinstance(found.node, ast.ClassDef):
        return _kind_from_class(scope, found, label, operator_like)
    return _kind_from_decorated_function(scope.in_module(found.module), found.node)


def _kind_from_class(
    scope: Scope, found: Definition, label: str, operator_like: bool
) -> TaskKind | None:
    if inherits(scope, found, "Sensor") or inherits(scope, found, "BaseSensorOperator"):
        return TaskKind(label, is_sensor=True, trusted=True)
    if inherits(scope, found, "Operator"):
        return TaskKind(label, is_sensor=False, trusted=True)
    if operator_like:
        return TaskKind(label, "Sensor" in label, trusted=False)
    return None


def _kind_from_decorated_function(scope: Scope, function: FunctionNode) -> TaskKind | None:
    """`@task`, `@task.sensor`, `@setup` and the like; the scope is the function's own module."""
    for decorator in function.decorator_list:
        target = scope.qualify(decorator_target(decorator)) or ""
        is_task = any(is_within(target, name) for name in rules.TASK_DECORATORS)
        if is_task or target in rules.OTHER_DECORATORS:
            _, separator, variant = target.rpartition("task.")
            kind = variant if separator else ""
            return TaskKind(f"@task.{kind}" if kind else "@task", kind == "sensor", trusted=True)
    return None


class Schedule(NamedTuple):
    label: str  # how the schedule is counted under "timetables"
    problem: str | None = None  # why it limits the DAG, when it does


def classify_schedule(scope: Scope, node: ast.expr | None) -> Schedule:
    if node is None:
        return Schedule("none")
    value = scope.const(node)
    if value is None or isinstance(value, str):
        return _literal_schedule(value)
    return _computed_schedule(scope, node)


def _literal_schedule(value: str | None) -> Schedule:
    if value is None:
        return Schedule("none")
    if value == "@continuous":
        return Schedule(value, "uses the @continuous schedule, which the prototype does not have")
    return Schedule(value if value.startswith("@") else "cron")


def _computed_schedule(scope: Scope, node: ast.expr) -> Schedule:
    name = scope.qualify(node.func if isinstance(node, ast.Call) else node) or ""
    if name.startswith(rules.TIMEDELTA_PREFIXES):
        return Schedule("timedelta")
    if name.startswith("airflow.timetables.") or (
        name.startswith("airflow.sdk.") and "Timetable" in name
    ):
        return Schedule(name.rpartition(".")[2])
    if is_asset_schedule(scope, node):
        return Schedule(
            "assets", "its schedule depends on assets, which the prototype does not have"
        )
    found = scope.definition(name)
    if found is not None and inherits(scope, found, "Timetable"):
        return Schedule("custom timetable")
    return Schedule("unknown", "schedule cannot be determined statically")


def is_asset_schedule(scope: Scope, node: ast.expr) -> bool:
    """Whether a schedule is built only from assets: `Asset(...)`, a list of them, or `a | b`."""
    if (
        isinstance(node, ast.Name)
        and node.id in scope.module.constants
        and node.id not in scope.env
    ):
        node = scope.module.constants[node.id]
    if isinstance(node, ast.List | ast.Tuple):
        return bool(node.elts) and all(is_asset_schedule(scope, item) for item in node.elts)
    if isinstance(node, ast.BinOp):
        return is_asset_schedule(scope, node.left) and is_asset_schedule(scope, node.right)
    name = scope.qualify(node.func) if isinstance(node, ast.Call) else None
    return (
        name is not None
        and name.startswith("airflow.")
        and name.rpartition(".")[2] in rules.ASSET_CLASSES
    )


def is_configured(scope: Scope, value: ast.expr | None, *, zero_is_a_limit: bool = False) -> bool:
    """Whether an argument was given something other than the value that leaves its feature off.

    That is None or another falsy value (False, 0, "", an empty list or dict), read through
    constant names too. For a limit, only None leaves it off: 0 is a limit.
    """
    if value is None:
        return False
    known = scope.const(value)
    if known is UNRESOLVED:
        entries = scope.dict_entries(value)
        return entries is None or bool(entries)
    return known is not None if zero_is_a_limit else bool(known)
