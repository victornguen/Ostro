"""What a file names, whether or not a DAG was found in it or the code is ever reached.

Following code by rule can always meet a style that the rules do not know. This reads only the names
in the syntax tree of one file, so it counts too much and cannot miss what is written there. The
values are the ones that the walk counts, so `rules.SUPPORT` turns both into the same needs.
"""

import ast
import re
from collections.abc import Iterator

from . import rules
from .classify import is_airflow, matches, provider_of, takes_a_connection
from .model import Feature, Support, is_branch, support
from .project import decorator_target, dotted
from .reads import PULL_OF, joined, template_names

type Mark = tuple[Feature, str]

# Needs that no name shows: an argument that is not there, a task's result given to another task.
WITHOUT_MARK = (
    "no schedule",
    "values passed between tasks",
    "mapping over a value the analyzer cannot follow",
)
CRON = re.compile(r"[\d*/,\-]+( [\w*/,\-#?]+){4,5}")
# A text that names a class, such as an entry of a table that DAGs are made from.
CLASS_PATH = re.compile(
    r"airflow\.(?!providers\.)([a-z]\w*\.)+[A-Z]\w*"
    r"|airflow\.providers\.([a-z]\w*\.)+(operators|sensors|hooks|transfers|notifications)"
    r"\.([a-z]\w*\.)*[A-Z]\w*"
    r"|[A-Z]\w*(Operator|Sensor|Hook)"
)
SCHEDULE_TEXTS = frozenset(
    value
    for feature, values, *_ in rules.SUPPORT
    for value in values
    if feature == "timetables" and value.startswith("@")
) | {"@continuous"}
TASK_ARGUMENTS = frozenset(rules.UNBUILT_TASK_ARGUMENTS)
DAG_ARGUMENTS = frozenset(rules.UNBUILT_DAG_ARGUMENTS)
CONTEXT = frozenset({*rules.RUN_TIME_NAMES, *rules.CONTEXT_NAMES})
MAPPED = ("a value of the run", "a task's output", "values in the file")


def needs_named(tree: ast.Module) -> dict[str, Support]:
    """The needs of `rules.SUPPORT` that something in the file is a mark of."""
    found = (support(*mark) for mark in set(_marks(tree)))
    return dict(row for row in found if row)


def _marks(tree: ast.Module) -> Iterator[Mark]:  # noqa: C901, PLR0912 -- a case for each node
    nodes = list(ast.walk(tree))
    names = _imported(nodes)
    for name in {*names.values(), *_modules(nodes)}:
        yield from _of_name(name)
    inner: set[ast.AST] = set()  # parts of a text that is put together, and of a longer name
    for node in nodes:
        match node:
            case ast.Name() | ast.Attribute() if node not in inner:
                if isinstance(node, ast.Attribute):
                    inner.update(_owners(node))
                    yield from _of_method(node.attr)
                yield from _of_name(_qualified(node, names))
            case ast.Attribute():
                yield from _of_method(node.attr)
            case ast.Constant(value=str(text)):
                yield from _of_text(text)
            case ast.JoinedStr() | ast.BinOp(op=ast.Add()) if node not in inner:
                inner.update(ast.walk(node) if isinstance(node, ast.BinOp) else ())
                yield from _of_template(joined(node))
            case ast.Call():
                yield from _of_call(node)
            case ast.keyword(arg=str(key)):
                yield from _of_setting(key, node.value)
            case ast.Dict():
                for entry, value in zip(node.keys, node.values, strict=True):
                    if isinstance(entry, ast.Constant) and isinstance(entry.value, str):
                        yield from _of_setting(entry.value, value)
            case ast.Assign():
                for target in node.targets:
                    yield from _of_setting(_key_of(target), node.value)
            case ast.AnnAssign(value=ast.expr() as value):
                yield from _of_setting(_key_of(node.target), value)
            case ast.Subscript(slice=ast.Constant(value=str(key)), ctx=ast.Load()):
                yield from _of_context(key)
            case ast.arg():
                yield from _of_context(node.arg)
            case ast.FunctionDef() | ast.AsyncFunctionDef():
                yield from _of_function(node, names)


def _imported(nodes: list[ast.AST]) -> dict[str, str]:
    """What each imported name stands for, wherever in the file it is imported."""
    names: dict[str, str] = {}
    for node in nodes:
        if isinstance(node, ast.Import):
            names |= {alias.asname: alias.name for alias in node.names if alias.asname}
        elif isinstance(node, ast.ImportFrom):
            base = f"{node.module}." if node.module else ""
            names |= {alias.asname or alias.name: base + alias.name for alias in node.names}
    return names


def _modules(nodes: list[ast.AST]) -> Iterator[str]:
    for node in nodes:
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            yield from (f"{node.module}.{alias.name}" for alias in node.names if node.module)


def _owners(node: ast.Attribute) -> Iterator[ast.AST]:
    owner: ast.expr = node.value
    while isinstance(owner, ast.Attribute):
        yield owner
        owner = owner.value
    yield owner


def _qualified(node: ast.expr, names: dict[str, str]) -> str:
    """A name through the imports of the file; of anything else only its last part."""
    name = dotted(node)
    if name is None:
        return node.attr if isinstance(node, ast.Attribute) else ""
    head, dot, rest = name.partition(".")
    return f"{names.get(head, head)}{dot}{rest}"


def _of_name(name: str) -> Iterator[Mark]:  # noqa: C901 -- one test for each kind of name
    label = name.rpartition(".")[2]
    is_class = label[:1].isupper()
    uncovered = matches(name, rules.UNCOVERED) or UNCOVERED_LABELS.get(label)
    if uncovered:
        yield Feature.OTHER_FEATURES, uncovered
    if (Feature.OPERATORS, label) in OPERATORS:
        yield Feature.OPERATORS, label
    if label in rules.CONTROL_CLASSES:
        yield Feature.CONTROL_FLOW, rules.CONTROL_CLASSES[label]
    if is_class and is_branch(label):
        yield Feature.CONTROL_FLOW, "branch"
    if is_class and "Sensor" in label:
        yield Feature.SENSORS, label
    if label.endswith("AirflowSkipException"):
        yield Feature.CONTROL_FLOW, "short circuit"
    if label in rules.ASSET_CLASSES and (label != "Model" or is_airflow(name)):
        yield Feature.TIMETABLES, "assets"
    if is_class and label.endswith(("Timetable", "TimeSchedule")):
        known = is_airflow(name) and label not in ("Timetable", "BaseTimetable")
        yield Feature.TIMETABLES, label if known else "custom timetable"
    if name.startswith(rules.TIMEDELTA_PREFIXES) or label in ("timedelta", "relativedelta"):
        fixed = label == "timedelta"
        yield Feature.TIMETABLES, "timedelta" if fixed else "calendar interval"
    if label.lower() in RULES and label.isupper():
        yield Feature.TRIGGER_RULES, RULES[label.lower()]
    yield from _of_decorator_name(name)
    yield from _of_connection(name, label)


def _of_connection(name: str, label: str) -> Iterator[Mark]:
    package = provider_of(name)
    named = label[:1].isupper() and not label.startswith("Base")
    if package and (named or package not in rules.PROVIDERS_WITHOUT_CONNECTION):
        yield Feature.PROVIDER_CLASSES, f"{package} {label}"
    if (
        (label.endswith("Hook") and label not in rules.HOOKS_WITHOUT_CONNECTION)
        or (is_airflow(name) and (label == "Connection" or ".Connection." in name))
        or takes_a_connection(name)
        or (package and ".notifications." in name)
    ):
        yield Feature.CONNECTIONS, "*"
    if label == "Variable" or "Variable" in name.split("."):
        yield Feature.VARIABLES_AT_PARSE, "*"
        yield Feature.VARIABLES_IN_TASKS, "*"


def _of_decorator_name(name: str) -> Iterator[Mark]:
    """`task.sensor`, `team.task.branch`: also where it is called as a function."""
    _, separator, variant = f".{name}".rpartition(".task.")
    label = f"@task.{variant}"
    if separator and "." not in variant:
        if label in rules.CONTROL_CLASSES:
            yield Feature.CONTROL_FLOW, rules.CONTROL_CLASSES[label]
        if is_branch(label):
            yield Feature.CONTROL_FLOW, "branch"
        if variant == "sensor":
            yield Feature.SENSORS, label
        if (Feature.OPERATORS, label) in OPERATORS:
            yield Feature.OPERATORS, label
    if name in rules.OTHER_DECORATORS:
        yield Feature.CONTROL_FLOW, name.rpartition(".")[2]


def _of_function(
    node: ast.FunctionDef | ast.AsyncFunctionDef, names: dict[str, str]
) -> Iterator[Mark]:
    if node.name == "poke":
        yield Feature.SENSORS, "*"
    for decorator in node.decorator_list:
        name = _qualified(decorator_target(decorator), names)
        _, separator, variant = f".{name}".rpartition(".task.")
        if separator:
            yield Feature.OPERATORS, f"@task.{variant}"
        elif name.rpartition(".")[2] == "task":
            yield Feature.OPERATORS, "@task"


def _of_method(method: str) -> Iterator[Mark]:
    if method in rules.SETUP_METHODS:
        yield Feature.CONTROL_FLOW, rules.SETUP_METHODS[method]
    if method in rules.MAPPING_METHODS:  # the name does not say what it is mapped over
        yield from ((Feature.CONTROL_FLOW, f"mapped over {over}") for over in MAPPED)
    if method in rules.CONNECTION_METHODS:
        yield Feature.CONNECTIONS, "*"
    if method in ("xcom_pull", "xcom_push"):
        yield Feature.XCOM, method
    if method == "defer":
        yield Feature.SCHEDULING, "deferrable=True"


def _of_call(node: ast.Call) -> Iterator[Mark]:
    method = node.func.attr if isinstance(node.func, ast.Attribute) else None
    given = {keyword.arg: keyword.value for keyword in node.keywords}
    if method == "xcom_pull":
        dag = given.get("dag_id", node.args[1] if len(node.args) > 1 else None)
        if dag is not None and not (isinstance(dag, ast.Attribute) and dag.attr == "dag_id"):
            yield Feature.XCOM, "xcom_pull from another DAG"
    if method == "loop" and given.keys() & rules.TASK_LOOP_ARGUMENTS:
        yield Feature.OTHER_FEATURES, "task loops"
    if method == "get" and node.args and isinstance(node.args[0], ast.Constant):
        yield from _of_context(node.args[0].value)
    if method == "setdefault" and len(node.args) > 1 and isinstance(node.args[0], ast.Constant):
        yield from _of_setting(node.args[0].value, node.args[1])


def _of_context(key: object) -> Iterator[Mark]:
    if isinstance(key, str) and key in CONTEXT:
        yield Feature.CONTEXT, key


def _key_of(target: ast.expr) -> object:
    """`settings["pool"] = ...` and `task.pool = ...`; an id is also kept in a name."""
    match target:
        case ast.Subscript(slice=ast.Constant(value=key)):
            return key
        case ast.Attribute(attr=name):
            return name
        case ast.Name(id=name) if name.lower().endswith("conn_id"):
            return name.lower()
    return None


def _of_setting(key: object, value: ast.expr) -> Iterator[Mark]:
    """An argument by its name. One that is written as off is none: `depends_on_past=False`."""
    if not isinstance(key, str) or _is_off(value, key):
        return
    if key == "conn_id" or key.endswith("_conn_id"):
        yield Feature.CONNECTIONS, "*"
    if key == "pool":
        yield Feature.POOLS, "*"
    if key in rules.CALLBACKS:
        yield Feature.CALLBACKS, key
    if key in TASK_ARGUMENTS:
        yield Feature.TASK_ARGUMENTS, key
    if key in DAG_ARGUMENTS:
        yield Feature.DAG_ARGUMENTS, key
    if key in ("catchup", "deferrable"):
        yield Feature.SCHEDULING, f"{key}=True"
    if key == "timetable":
        yield Feature.TIMETABLES, "custom timetable"
    if key in ("poke_interval", "soft_fail") or (
        key == "mode" and isinstance(value, ast.Constant) and value.value in ("poke", "reschedule")
    ):
        yield Feature.SENSORS, "*"


def _is_off(value: ast.expr, key: str) -> bool:
    if isinstance(value, ast.List | ast.Tuple | ast.Dict):
        return not (value.keys if isinstance(value, ast.Dict) else value.elts)
    if not isinstance(value, ast.Constant):
        return False
    return value.value is None if key in rules.LIMIT_ARGUMENTS else not value.value


def _of_text(text: str) -> Iterator[Mark]:
    if (rule := RULES.get(text)) is not None:
        yield Feature.TRIGGER_RULES, rule
    if text in SCHEDULE_TEXTS:
        yield Feature.TIMETABLES, text
    elif CRON.fullmatch(text):
        yield Feature.TIMETABLES, "cron"
    if CLASS_PATH.fullmatch(text):
        for feature, value in _of_name(text):
            # A text can be anything, so a name from it is shown only when `rules` has it.
            unnamed = feature is Feature.TIMETABLES and (feature, value) not in KNOWN
            yield feature, "custom timetable" if unnamed else value
    yield from _of_template(text)


def _of_template(text: str) -> Iterator[Mark]:
    for feature, value in template_names(text):
        # Which DAG this is, and so whether it is another one, only the walk can tell.
        another = value.startswith(PULL_OF)
        yield feature, "xcom_pull from another DAG" if another else value


RULES = {rule: rule for rule in rules.TRIGGER_RULES} | rules.OLD_TRIGGER_RULES
KNOWN = frozenset((feature, value) for feature, values, *_ in rules.SUPPORT for value in values)
OPERATORS = frozenset(
    (Feature.OPERATORS, value)
    for feature, values, *_ in rules.SUPPORT
    if feature == "operators"
    for value in values
)
UNCOVERED_LABELS = {
    name.rpartition(".")[2]: value
    for name, value in rules.UNCOVERED.items()
    if name.rpartition(".")[2][:1].isupper()
}
