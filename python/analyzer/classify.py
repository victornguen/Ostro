"""What the rules say about a name or an expression. Pure: nothing here keeps state or reports."""

import ast
import builtins
import sys
from collections.abc import Mapping
from typing import NamedTuple

from . import rules
from .model import Severity, TaskKind, Verdict
from .project import Definition, FunctionNode, decorator_target, dotted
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
        return Verdict(Severity.BLOCKED, f"uses {uncovered}, which the prototype does not have")
    if is_airflow(name) and not _is_known_airflow(name):
        message = f"imports {name}: not a module of Airflow that the analyzer knows"
        return Verdict(Severity.UNKNOWN, message)
    return None


def provider_of(name: str) -> str | None:
    """The provider package of a qualified name, or the old Airflow module of its kind."""
    parts = name.split(".")
    if parts[:2] == ["airflow", "providers"] and parts[2:]:
        return ".".join(parts[: 4 if parts[2] in rules.PROVIDER_NAMESPACES else 3])
    if name.startswith(rules.OLD_OPERATOR_MODULES):
        standard = parts[-1] in rules.STANDARD_CLASSES
        return "airflow.providers.standard" if standard else rules.OLD_PATH
    return None


def takes_a_connection(name: str) -> bool:
    """A provider's operator or sensor uses a connection, its default one when none is named."""
    package, label = provider_of(name), name.rpartition(".")[2]
    if label in rules.STANDARD_WITH_CONNECTION:
        return package is not None
    return (
        package is not None
        and label.endswith(rules.OPERATOR_SUFFIXES)
        and package not in rules.PROVIDERS_WITHOUT_CONNECTION
        and label not in rules.OPERATORS_WITHOUT_CONNECTION
        and not label.startswith("Base")
    )


def airflow_classes(scope: Scope, name: str | None, depth: int = 0) -> list[str]:
    """`name` when it is Airflow's; for a class of the tree, what it derives from in Airflow."""
    if name is None:
        return []
    if name.startswith("airflow."):
        return [name]
    found = scope.definition(name)
    if found is None or not isinstance(found.node, ast.ClassDef) or depth > MAX_INHERITANCE_DEPTH:
        return []
    inside = scope.in_module(found.module)
    return [
        base
        for parent in found.node.bases
        for base in airflow_classes(inside, inside.qualify(parent), depth + 1)
    ]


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


def task_kind(scope: Scope, name: str | None, *, has_task_id: bool) -> TaskKind | None:
    """What calling `name` creates, or None when it is not a task."""
    if name is None:
        return None
    label = name.rpartition(".")[2]
    operator_like = label.endswith(rules.OPERATOR_SUFFIXES)
    if name.startswith("airflow."):
        # A class that is given a `task_id` is a task whatever its name says.
        is_task = operator_like or (has_task_id and label[:1].isupper())
        return TaskKind(label, "Sensor" in label, trusted=True) if is_task else None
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


def makes_tasks(node: ast.AST) -> bool:
    """Whether anything in a piece of source looks as if it makes a task, by its names alone."""
    for child in ast.walk(node):
        if isinstance(child, ast.Call):
            name = (dotted(child.func) or "").rpartition(".")[2]
            if name.endswith(rules.OPERATOR_SUFFIXES) or any(
                keyword.arg == "task_id" for keyword in child.keywords
            ):
                return True
        elif isinstance(child, FunctionNode) and child is not node:
            names = [dotted(decorator_target(one)) or "" for one in child.decorator_list]
            if any("task" in name.split(".") for name in names):
                return True
    return False


class Schedule(NamedTuple):
    label: str  # how the schedule is counted under "timetables"
    problem: Verdict | None = None  # why it limits the DAG, when it does


def classify_schedule(scope: Scope, node: ast.expr | None) -> Schedule:
    if node is None:
        return Schedule("none")
    node, scope = _behind(scope, node)
    value = scope.const(node)
    if value is None or isinstance(value, str):
        return _literal_schedule(value)
    return _computed_schedule(scope, node)


def _behind(scope: Scope, node: ast.expr) -> tuple[ast.expr, Scope]:
    """What a name, an attribute or an entry stands for, also in another file of the tree."""
    if isinstance(node, ast.Name | ast.Attribute | ast.Subscript) and (found := scope.single(node)):
        return found.value, found.scope
    return node, scope


def _literal_schedule(value: str | None) -> Schedule:
    if value is None:
        return Schedule("none")
    if value == "@continuous":
        message = "uses the @continuous schedule, which the prototype does not have"
        return Schedule(value, Verdict(Severity.BLOCKED, message))
    return Schedule(value if value.startswith("@") else "cron")


def _computed_schedule(scope: Scope, node: ast.expr) -> Schedule:
    name = scope.qualify(node.func if isinstance(node, ast.Call) else node) or ""
    if name.startswith(rules.TIMEDELTA_PREFIXES):
        given = [keyword.arg for keyword in node.keywords] if isinstance(node, ast.Call) else []
        fixed = rules.CALENDAR_ARGUMENTS.isdisjoint(filter(None, given))
        return Schedule("timedelta" if fixed else "calendar interval")
    if name.startswith("airflow.timetables.") or (
        name.startswith("airflow.sdk.") and "Timetable" in name
    ):
        return Schedule(name.rpartition(".")[2])
    if is_asset_schedule(scope, node):
        message = "its schedule depends on assets, which the prototype does not have"
        return Schedule("assets", Verdict(Severity.BLOCKED, message))
    found = scope.definition(name)
    if name.endswith("Timetable") or (found and inherits(scope, found, "Timetable")):
        return Schedule("custom timetable")
    unread = Verdict(Severity.UNKNOWN, "schedule cannot be determined statically")
    return Schedule("unknown", unread)


def is_asset_schedule(scope: Scope, node: ast.expr) -> bool:
    """Whether a schedule is built only from assets: `Asset(...)`, a list of them, or `a | b`."""
    node, scope = _behind(scope, node)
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
