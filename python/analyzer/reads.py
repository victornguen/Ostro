"""What code reads and passes: connections, Variables, XCom, hooks and template names.

Two readers use it: the parse-time walk, and the scan of the code that runs inside tasks, which
that walk never enters. Only ids and names are taken, never a value.
"""

import ast
import re
from collections.abc import Iterator, Mapping
from typing import NamedTuple

from . import rules
from .classify import airflow_classes, provider_of
from .inherit import Given, hand_on
from .model import Feature, Use
from .project import (
    FunctionNode,
    Module,
    Project,
    decorator_target,
    simple_assignment,
)
from .resolve import Entry, Keywords, Receiver, Scope

# What is printed as an id. Anything else may be a value, such as a URI with its password.
CONNECTION_ID = re.compile(r"[\w.\-]{1,250}")
VARIABLE_NAME = re.compile(r"[\w.\-/]{1,250}")
# How well-known credentials begin. They would pass for ids, so one given where an id belongs is
# not printed either: Slack, GitHub, GitLab, AWS and API keys, and signed tokens.
CREDENTIAL = re.compile(
    r"xox[a-z]-|gh[pousr]_|github_pat_|glpat-|AKIA|ASIA[0-9A-Z]{16}|sk-|eyJ[\w-]+\."
)
QUOTED = r"""'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*\""""
# The inside of a closed {{ ... }}; a {# comment #} is matched to be passed over. Text with no end
# of its block gives nothing: what follows an unclosed {{ can be anything, also a password.
BLOCK = re.compile(
    rf"""\{{\#.*?\#\}}|\{{\{{((?:{QUOTED}|(?!\{{\{{|\}}\}})[^'"])*)\}}\}}""", re.DOTALL
)
# What is not a name in a block: strings, filters, tests, attributes and keyword arguments.
NOT_NAMES = re.compile(QUOTED + r"|\|\s*\w+|\bis\s+(?:not\s+)?\w+|\.\s*\w+|\w+\s*=(?!=)")
# `${{NAME:-text}}` in a text for `.format`: a shell variable with a default, which can be a secret.
SHELL_DEFAULT = re.compile(r"\s*\w+\s*:[-=?+]")
UNKNOWN_PIECE = "\x00"  # stands in a joined text for what only running the code tells
# The DAG a template pulls from: as `dag_id=`, or second by position.
PULL_FROM = re.compile(
    r"""\bdag_id\s*=\s*(?P<named>[^,)]+)"""
    r"""|xcom_pull\(\s*(?:'[^']*'|"[^"]*"|\[[^\]]*\])\s*,\s*(?P<second>'[^']*'|"[^"]*")"""
)
PULL_OF = "xcom_pull of "  # a pull from a DAG with this id, until the DAG that pulls is known
DEEP = 3  # dicts, lists and partials inside each other that are looked into for functions
NAME = re.compile(r"\b[A-Za-z_]\w*")
# var.value.x, var.json.get("x"), conn.x and conn["x"].
STORED = re.compile(
    r"""\b(var\.(?:value|json)|conn)(?:\.get\(\s*['"]([^'"]*)|\.(\w+)|\[\s*['"]([^'"]*))?"""
)


# Name -> the value last assigned to it; None when it holds a task, which has no text of its own.
type Kept = Mapping[str, ast.expr | None]


class Target(NamedTuple):
    """A function or lambda that runs inside a task."""

    module: Module
    node: FunctionNode | ast.Lambda
    receiver: Receiver | None = None  # what the first parameter of a method holds
    home: Scope | None = None  # the scope of the function that it is written in


def _use(scope: Scope, feature: Feature, value: str, at: ast.expr | ast.stmt | ast.arg) -> Use:
    return Use(feature, value, scope.module.file, at.lineno, at.col_offset)


def _id(scope: Scope, node: ast.expr, allowed: re.Pattern[str]) -> str | None:
    """The id an expression gives: None for None, "computed" when only running the code tells."""
    value = scope.const(node)
    if value is None:
        return None
    return _shown(value, allowed) if isinstance(value, str) else "computed"


def _shown(text: str, allowed: re.Pattern[str]) -> str:
    """The text when it can be printed as an id, else that it is none."""
    return text if allowed.fullmatch(text) and not CREDENTIAL.match(text) else "not an id"


def connection_arguments(keywords: Keywords) -> list[ast.expr]:
    return [
        value
        for key, value in keywords.items()
        if isinstance(key, str) and (key == "conn_id" or key.endswith("_conn_id"))
    ]


def connection_uses(scope: Scope, ids: list[ast.expr]) -> set[Use]:
    return {
        _use(scope, Feature.CONNECTIONS, conn_id, node)
        for node in ids
        if (conn_id := _id(scope, node, CONNECTION_ID)) is not None
    }


def call_uses(  # noqa: C901 -- one test for each kind of call
    scope: Scope,
    call: ast.Call,
    keywords: Keywords,
    *,
    in_task: bool,
    arrived: Mapping[str, Entry] | None = None,
) -> set[Use]:
    """The connections, Variables, XCom and hooks of one call."""
    found: set[Use] = set()
    name = scope.qualify(call.func) or ""
    method = call.func.attr if isinstance(call.func, ast.Attribute) else None
    from_airflow = name.startswith("airflow.")
    first = call.args[0] if call.args else None

    arrived = arrived or {}
    ids = connection_arguments({k: v for k, v in keywords.items() if k not in arrived})
    named = bool(ids)
    if method in rules.CONNECTION_METHODS or (from_airflow and name.endswith(".Connection.get")):
        if from_airflow or _is_of_airflow(scope, call.func):
            ids += [first] if first is not None else []
        elif not ids:  # of a library of its own, which can take a secret there
            found.add(_use(scope, Feature.CONNECTIONS, "not named", call))
    found |= connection_uses(scope, ids)
    for argument, (written, where) in arrived.items():
        theirs = connection_arguments({argument: written})
        named = named or bool(theirs)
        found |= connection_uses(where, theirs)

    if from_airflow and name.endswith(".Variable.get"):
        key = first if first is not None else keywords.get("key")
        if key is not None and (variable := _id(scope, key, VARIABLE_NAME)) is not None:
            feature = Feature.VARIABLES_IN_TASKS if in_task else Feature.VARIABLES_AT_PARSE
            found.add(_use(scope, feature, variable, key))

    if method in ("xcom_pull", "xcom_push"):
        value = _pull(scope, call, keywords) if method == "xcom_pull" else method
        found.add(_use(scope, Feature.XCOM, value, call))

    if method == "defer" and in_task:  # an operator of the tree that gives up its place
        found.add(_use(scope, Feature.SCHEDULING, "deferrable=True", call))

    notifies = name.startswith("airflow.providers.") and ".notifications." in name
    if notifies and not named and not in_task:  # it takes its default connection
        found.add(_use(scope, Feature.CONNECTIONS, "not named", call))

    for base in airflow_classes(scope, name or None):
        label = base.rpartition(".")[2]
        if label.endswith("Hook") and not label.startswith("Base"):
            found |= class_uses(scope, base, call)
            if not named and label not in rules.HOOKS_WITHOUT_CONNECTION:
                given = Given(keywords, arrived)
                own = set() if from_airflow else _from_class(scope, name, call, given)
                found |= own or _hook_connection(scope, call, label if from_airflow else None)
    return found


def _is_of_airflow(scope: Scope, called: ast.expr) -> bool:
    """Whether a method is called on a class or an object of Airflow, or of the tree."""
    if not isinstance(called, ast.Attribute):
        return False
    behind, _ = scope.values(called.value)
    return any(
        airflow_classes(where, where.qualify(value.func if isinstance(value, ast.Call) else value))
        for value, where, _ in behind
    ) or bool(scope.called_methods(called) or scope.receivers_of(called.value)[0])


def _from_class(scope: Scope, name: str, call: ast.Call, given: Given) -> set[Use]:
    """The connection that a hook class of the tree gives Airflow's class itself."""
    cls = scope.definition(name)
    if cls is None or not isinstance(cls.node, ast.ClassDef):
        return set()
    found: set[Use] = set()
    for key, (value, where) in hand_on(scope, cls, call, given, {}).arguments.items():
        found |= connection_uses(where, connection_arguments({key: value}))
    return found


def _hook_connection(scope: Scope, call: ast.Call, label: str | None) -> set[Use]:
    """The connection of a hook that is given none by keyword."""
    given = call.args[:1] if label in rules.HOOKS_WITH_ID_FIRST else []
    return connection_uses(scope, given) or {_use(scope, Feature.CONNECTIONS, "not named", call)}


def _pull(scope: Scope, call: ast.Call, keywords: Keywords) -> str:
    """An `xcom_pull`, by the DAG it names."""
    second = call.args[1] if len(call.args) > 1 else None
    target = keywords.get("dag_id", second)
    # `dag.dag_id`, `ti.dag_id`, `context["dag"].dag_id`: the DAG that is running.
    if target is None or (isinstance(target, ast.Attribute) and target.attr == "dag_id"):
        return "xcom_pull"
    value = scope.const(target)
    if value is None:
        return "xcom_pull"
    return PULL_OF + value if isinstance(value, str) else "xcom_pull from another DAG"


def _pull_in_block(block: str) -> str:
    match = PULL_FROM.search(block)
    if match is None:
        return "xcom_pull"
    target = (match["named"] or match["second"]).strip()
    if target[:1] in ("'", '"'):
        return PULL_OF + target[1:-1]
    own = target.endswith(".dag_id") or target == "None"
    return "xcom_pull" if own else "xcom_pull from another DAG"


def class_uses(scope: Scope, name: str, at: ast.expr) -> set[Use]:
    """An operator, sensor or hook class of Airflow, counted under its provider package."""
    package = provider_of(name)
    label = name.rpartition(".")[2]
    if package is None or label.startswith("Base"):
        return set()
    found = {_use(scope, Feature.PROVIDER_CLASSES, f"{package} {label}", at)}
    if package.startswith("airflow.providers."):
        found.add(_use(scope, Feature.PROVIDERS, package, at))
    return found


def joined(node: ast.expr) -> str:
    """The text an f-string or a `+` puts together, with a mark where a piece is not written."""
    match node:
        case ast.Constant(value=str(text)):
            return text
        case ast.JoinedStr():
            return "".join(joined(part) for part in node.values)
        case ast.BinOp(op=ast.Add()):
            return joined(node.left) + joined(node.right)
    return UNKNOWN_PIECE


def _strings(scope: Scope, node: ast.AST, kept: Kept, seen: set[str]) -> Iterator[str]:
    """The string literals of an expression, also those behind the names in it."""
    for child in ast.walk(node):
        if isinstance(child, ast.Constant) and isinstance(child.value, str):
            yield child.value
        elif isinstance(child, ast.JoinedStr) or (
            isinstance(child, ast.BinOp) and isinstance(child.op, ast.Add)
        ):
            yield joined(child)
        elif isinstance(child, ast.Name) and child.id not in seen:
            seen.add(child.id)
            if child.id in kept:
                behind = kept[child.id]
            else:
                behind = None if child.id in scope.env else scope.module.constants.get(child.id)
            if behind is not None:
                yield from _strings(scope, behind, kept, seen)
            elif child.id not in kept and isinstance(value := scope.const(child), str):
                yield value


def template_uses(scope: Scope, argument: ast.expr, kept: Kept) -> set[Use]:
    """What the {{ ... }} of the strings in an argument name."""
    return {
        _use(scope, feature, value, argument)
        for text in _strings(scope, argument, kept, set())
        for feature, value in template_names(text)
    }


def template_names(text: str) -> set[tuple[Feature, str]]:
    """What the {{ ... }} of a text name. A match on the text, not Jinja."""
    found: set[tuple[Feature, str]] = set()
    if "{{" in text:
        for block in BLOCK.findall(text):
            if SHELL_DEFAULT.match(block):
                continue
            for name in NAME.findall(NOT_NAMES.sub("", block)):
                if name not in rules.JINJA_WORDS:
                    found.add((Feature.TEMPLATES, name))
            for kind, *names in STORED.findall(block):
                found.add(_stored(kind, next(filter(None, names), "")))
            if "xcom_pull" in block:
                found.add((Feature.XCOM, _pull_in_block(block)))
            if "xcom_push" in block:
                found.add((Feature.XCOM, "xcom_push"))
    return found


def _stored(kind: str, name: str) -> tuple[Feature, str]:
    """A Variable or connection that a template reads; no name: only running it tells."""
    is_connection = kind == "conn"
    allowed = CONNECTION_ID if is_connection else VARIABLE_NAME
    value = _shown(name, allowed) if name else "computed"
    feature = Feature.CONNECTIONS if is_connection else Feature.VARIABLES_IN_TASKS
    return feature, value


def task_code_uses(project: Project, start: Target) -> set[Use]:
    """What `start`, and every function of the tree that it calls, reads inside a task."""
    found = _asked_for(project, start)
    pending = [start]
    seen: set[ast.AST] = set()
    while pending:
        target = pending.pop()
        if target.node in seen:
            continue
        seen.add(target.node)
        scope = Scope(project, target.module, {}).inside(
            target.module, target.node, target.receiver, target.home
        )
        for decorator in getattr(target.node, "decorator_list", []):
            pending += _code_in(target.home or scope.top, decorator_target(decorator))
        contexts = _context_names(scope, target)
        body = target.node.body
        for statement in body if isinstance(body, list) else [body]:
            for node in ast.walk(statement):
                if isinstance(node, ast.Call):
                    keywords = scope.keyword_arguments(node).by_name
                    found |= call_uses(scope, node, keywords, in_task=True)
                elif isinstance(node, ast.Name | ast.Attribute) and isinstance(node.ctx, ast.Load):
                    pending += _code_in(scope, node)
                found |= _context_use(scope, contexts, node) | _skip_use(scope, node)
    return found


def _asked_for(project: Project, start: Target) -> set[Use]:
    """The values of the context that a task function names as its parameters."""
    scope = Scope(project, start.module, {})
    arguments = start.node.args
    return {
        _use(scope, Feature.CONTEXT, argument.arg, argument)
        for argument in arguments.posonlyargs + arguments.args + arguments.kwonlyargs
        if argument.arg in (*rules.RUN_TIME_NAMES, *rules.CONTEXT_NAMES)
    }


def _is_current_context(scope: Scope, node: ast.expr) -> bool:
    return isinstance(node, ast.Call) and (scope.qualify(node.func) or "").endswith(
        ".get_current_context"
    )


def _context_names(scope: Scope, target: Target) -> set[str]:
    """The names under which a task function can hold its context."""
    names = {"context", "kwargs"}
    if (rest := target.node.args.kwarg) is not None:
        names.add(rest.arg)
    for node in ast.walk(target.node):
        if isinstance(node, ast.stmt) and (assigned := simple_assignment(node)):
            name, value = assigned
            if isinstance(name, ast.Name) and _is_current_context(scope, value):
                names.add(name.id)
    return names


def _context_use(scope: Scope, contexts: set[str], node: ast.AST) -> set[Use]:
    """`context["ds"]`, `kwargs.get("run_id")`, `get_current_context()["logical_date"]`."""
    match node:
        case ast.Subscript(value=owner, slice=ast.Constant(value=str(key))):
            pass
        case ast.Call(
            func=ast.Attribute(value=owner, attr="get"), args=[ast.Constant(value=str(key)), *_]
        ):
            pass
        case _:
            return set()
    if key not in (*rules.RUN_TIME_NAMES, *rules.CONTEXT_NAMES):
        return set()
    is_context = (isinstance(owner, ast.Name) and owner.id in contexts) or _is_current_context(
        scope, owner
    )
    return {_use(scope, Feature.CONTEXT, key, node)} if is_context else set()


def _skip_use(scope: Scope, node: ast.AST) -> set[Use]:
    """`raise AirflowSkipException`: the task decides whether the ones after it run."""
    if not isinstance(node, ast.Raise) or node.exc is None:
        return set()
    raised = node.exc.func if isinstance(node.exc, ast.Call) else node.exc
    if not (scope.qualify(raised) or "").endswith("AirflowSkipException"):
        return set()
    return {_use(scope, Feature.CONTROL_FLOW, "short circuit", node)}


def _code_in(  # noqa: C901 -- one case for each thing a name can stand for
    scope: Scope, node: ast.expr, depth: int = 0
) -> list[Target]:
    """The functions of the tree that a name in the code of a task can stand for.

    Naming one is enough, without a call: it may be handed on or kept in a dict and called there.
    """
    found: list[Target] = []
    if isinstance(node, ast.Attribute):  # also a property, which runs when it is read
        found = [Target(m.module, m.node, on) for m, on in scope.called_methods(node)]
    behind, _ = scope.values(node)
    for value, where, method in behind:
        if method is not None:
            found.append(Target(method[0].module, method[0].node, method[1]))
        elif isinstance(value, ast.Call) and depth < DEEP:  # `cache(load)`, kept in a name
            for argument in [*value.args, *(keyword.value for keyword in value.keywords)]:
                found += _code_in(where, argument, depth + 1)
        elif isinstance(value, ast.Lambda):
            found.append(Target(where.module, value, home=where if where.function else None))
        elif isinstance(value, ast.Dict | ast.List | ast.Tuple | ast.Set) and depth < DEEP:
            for _, (item, there) in where.contents(value).entries:
                found += _code_in(there, item, depth + 1)
        elif isinstance(value, ast.Name | ast.Attribute):
            definition = where.definition(where.qualify(value))
            if definition is None:
                continue
            if isinstance(definition.node, ast.ClassDef):
                # Python calls these itself, in `with Lock():` or when the class is a decorator.
                receiver = Receiver(definition, instance=True)
                found += [
                    Target(cls.module, method, receiver)
                    for cls in where.classes(definition)
                    for method in cls.node.body
                    if isinstance(method, FunctionNode) and method.name.startswith("__")
                ]
            else:
                home = where.home_of(definition.node)
                found.append(Target(definition.module, definition.node, home=home))
    return found
