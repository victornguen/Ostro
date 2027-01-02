"""What the `__init__` of a class of the tree hands to the Airflow class it is made from.

What `**kwargs` holds is known where the class is called, so it is followed from there through
every class of the tree, by reading the source. Where that stops being possible, it is said.
"""

import ast
from collections import Counter
from collections.abc import Callable, Mapping
from typing import NamedTuple

from .project import (
    Definition,
    Module,
    Project,
    decorator_target,
    dotted,
    names_stored,
    parameter_names,
)
from .resolve import (
    MAX_INHERITANCE_DEPTH,
    UNRESOLVED,
    Const,
    Entry,
    Keywords,
    Receiver,
    Scope,
    may_differ,
)
from .rules import OPERATOR_SUFFIXES

# Decorators of an `__init__` that pass every argument on as it is.
HARMLESS_DECORATORS = frozenset({"apply_defaults", "override"})
# Methods of a dict that neither add an argument nor let anything else get hold of the dict.
READING = frozenset({"get", "pop", "keys", "values", "items", "copy"})


class Handed(NamedTuple):
    positional: list[Entry]  # what reaches the Airflow class without a name
    arguments: dict[str, Entry]  # what reaches the Airflow class and the call did not say so
    unread: tuple[Module, int] | None  # where it can no longer be followed
    inits: list[ast.FunctionDef]  # the `__init__`s whose `**kwargs` are answered for here
    # Calls of a base class whose connection ids are not to be counted where they stand.
    answered: set[ast.Call]
    # For each call of a base class that the tree has: its `__init__`, and the call without `self`.
    above: dict[ast.Call, tuple[Module, ast.FunctionDef, ast.Call]]


class Given(NamedTuple):
    keywords: Keywords  # written at the call
    arrived: Mapping[str, Entry]  # through the `**kwargs` of the function that makes the call


class Arguments(NamedTuple):
    positional: list[Entry]
    keywords: dict[str, Entry]


class _UnreadError(Exception):
    def __init__(self, node: ast.stmt | ast.expr) -> None:
        super().__init__()
        self.line = node.lineno


def _init_of(
    project: Project, cls: Definition, depth: int = 0
) -> tuple[Definition, ast.FunctionDef] | None:
    """The `__init__` that making a `cls` runs, and the class of the tree that has it."""
    if not isinstance(cls.node, ast.ClassDef) or depth > MAX_INHERITANCE_DEPTH:
        return None
    for statement in reversed(cls.node.body):
        if isinstance(statement, ast.FunctionDef) and statement.name == "__init__":
            return cls, statement
    return _next_init(project, cls, depth)


def _next_init(
    project: Project, cls: Definition, depth: int = 0
) -> tuple[Definition, ast.FunctionDef] | None:
    """The `__init__` of the tree that `super().__init__` of `cls` runs, if it is one."""
    inside = Scope(project, cls.module, {})
    for base in cls.node.bases if isinstance(cls.node, ast.ClassDef) else []:
        name = inside.qualify(base)
        parent = inside.definition(name)
        if parent is None:
            if (name or "").endswith((*OPERATOR_SUFFIXES, "Hook")):  # Airflow's own comes first
                return None
        elif parent.node is not cls.node and (found := _init_of(project, parent, depth + 1)):
            return found
    return None


def _base_calls(owner: Definition, init: ast.FunctionDef) -> list[tuple[ast.Call, list[ast.expr]]]:
    """`super().__init__(...)` and `Base.__init__(self, ...)`, with their arguments but `self`."""
    bases = {dotted(base) for base in getattr(owner.node, "bases", [])}
    found: list[tuple[ast.Call, list[ast.expr]]] = []
    for node in ast.walk(init):
        match node:
            case ast.Call(
                func=ast.Attribute(value=ast.Call(func=ast.Name(id="super")), attr="__init__")
            ):
                found.append((node, node.args))
            case ast.Call(
                func=ast.Attribute(value=base, attr="__init__"), args=[ast.Name(), *rest]
            ) if dotted(base) in bases:
                found.append((node, rest))
    return found


def _only_read(node: ast.AST, name: str) -> bool:
    """Whether a statement leaves the dict as it is and hands it to nothing that could change it."""
    allowed: set[ast.AST] = set()
    for child in ast.walk(node):
        match child:
            case ast.Subscript(value=owner, ctx=ast.Load()):
                allowed.add(owner)
            case ast.Compare(ops=[ast.In() | ast.NotIn()], comparators=[owner]):
                allowed.add(owner)
            case ast.Call(func=ast.Attribute(value=owner, attr=method)) if method in READING:
                allowed.add(owner)
        if isinstance(child, ast.Call):  # `**name` gives the called function a copy
            allowed.update(keyword.value for keyword in child.keywords if keyword.arg is None)
    return not may_differ(node, name) and all(
        child in allowed
        for child in ast.walk(node)
        if isinstance(child, ast.Name) and child.id == name
    )


def _is_missing(test: ast.expr, name: str, key: str) -> bool:
    """`"key" not in name`, `not name.get("key")` or `name.get("key") is None`."""
    match test:
        case ast.Compare(
            left=ast.Constant(value=found), ops=[ast.NotIn()], comparators=[ast.Name(id=owner)]
        ):
            pass
        case ast.UnaryOp(
            op=ast.Not(),
            operand=ast.Call(
                func=ast.Attribute(value=ast.Name(id=owner), attr="get"),
                args=[ast.Constant(value=found), *_],
            ),
        ):
            pass
        case ast.Compare(
            left=ast.Call(
                func=ast.Attribute(value=ast.Name(id=owner), attr="get"),
                args=[ast.Constant(value=found)],
            ),
            ops=[ast.Is()],
            comparators=[ast.Constant(value=None)],
        ):
            pass
        case _:
            return False
    return owner == name and found == key


def take(
    statement: ast.stmt,
    kwargs: str,
    rest: dict[str, Entry],
    here: Callable[[ast.expr], Entry],
    bind: Callable[[str, Entry], None],
) -> bool:
    """Do to `rest`, what `**kwargs` holds, what a statement does to it; False: cannot be told."""
    match statement:
        case ast.Assign(
            targets=[ast.Subscript(value=ast.Name(id=owner), slice=ast.Constant(value=str(key)))],
            value=written,
        ) if owner == kwargs:
            rest[key] = here(written)
        case ast.Expr(
            value=ast.Call(
                func=ast.Attribute(value=ast.Name(id=owner), attr="setdefault"),
                args=[ast.Constant(value=str(key)), written],
            )
        ) if owner == kwargs:
            rest.setdefault(key, here(written))
        case ast.Expr(
            value=ast.Call(
                func=ast.Attribute(value=ast.Name(id=owner), attr="pop"),
                args=[ast.Constant(value=str(key)), *_],
            )
        ) if owner == kwargs:
            # ponytail: a keyword of the call that is dropped here is still counted there.
            rest.pop(key, None)
        case ast.Delete(
            targets=[ast.Subscript(value=ast.Name(id=owner), slice=ast.Constant(value=str(key)))]
        ) if owner == kwargs:
            rest.pop(key, None)
        case ast.If(
            test=test,
            body=[
                ast.Assign(
                    targets=[
                        ast.Subscript(value=ast.Name(id=owner), slice=ast.Constant(value=str(key)))
                    ],
                    value=written,
                )
            ],
            orelse=[],
        ) if owner == kwargs and _is_missing(test, kwargs, key):
            rest.setdefault(key, here(written))
        case ast.Assign(
            targets=[ast.Name(id=target)],
            value=ast.Call(
                func=ast.Attribute(value=ast.Name(id=owner), attr="pop" | "get" as method),
                args=[ast.Constant(value=str(key)), *default],
            ),
        ) if owner == kwargs:
            found = rest.pop(key, None) if method == "pop" else rest.get(key)
            if found is None and default:
                found = here(default[0])
            if found is not None:
                bind(target, found)
        case _:
            return _only_read(statement, kwargs)
    return True


class _Init:
    """One `__init__` of the chain, as it runs with the arguments it is given."""

    def __init__(
        self,
        project: Project,
        owner: Definition,
        init: ast.FunctionDef,
        given: Arguments,
        defaults: Mapping[str, Entry],
    ) -> None:
        self.init = init
        stored = names_stored(init)
        # Names that are assigned in the body: only running it tells what they hold.
        self.rewritten = Counter(stored)
        parameters = init.args.posonlyargs + init.args.args
        receivers = {parameters[0].arg: Receiver(owner, instance=True)} if parameters else {}
        unknown: dict[str, Const] = dict.fromkeys([*parameter_names(init), *stored], UNRESOLVED)
        self.inside = Scope(project, owner.module, unknown, receivers)
        positional = [parameter.arg for parameter in parameters[1:]]
        named = [*positional, *(argument.arg for argument in init.args.kwonlyargs)]
        # What each parameter holds: its own default, then `default_args`, then the call's value.
        own = Scope(project, owner.module, {})
        values = [*init.args.defaults, *init.args.kw_defaults]
        with_default = [
            *parameters[len(parameters) - len(init.args.defaults) :],
            *init.args.kwonlyargs,
        ]
        self.held = {
            argument.arg: Entry(value, own)
            for argument, value in zip(with_default, values, strict=True)
            if value is not None
        }
        self.held |= {name: defaults[name] for name in named if name in defaults}
        self.held |= dict(zip(positional, given.positional, strict=False))
        self.held |= {name: entry for name, entry in given.keywords.items() if name in named}
        self.extra = given.positional[len(positional) :]  # what `*args` holds
        # What `**kwargs` holds.
        self.rest = {name: entry for name, entry in given.keywords.items() if name not in named}

    def value(self, node: ast.expr) -> Entry:
        """An expression of the body, as the value it was given when it is a parameter."""
        if isinstance(node, ast.Name) and node.id in self.held and not self.rewritten[node.id]:
            return self.held[node.id]
        return Entry(node, self.inside)

    def before(self, call: ast.Call) -> None:
        """Do to `**kwargs` what the statements before the call of the base class do."""
        kwargs = self.init.args.kwarg
        if kwargs is None:
            return
        for statement in self.init.body:
            if not take(statement, kwargs.arg, self.rest, self.value, self._bind):
                raise _UnreadError(statement)
            if any(node is call for node in ast.walk(statement)):
                return

    def _bind(self, name: str, entry: Entry) -> None:
        self.held[name] = entry
        self.rewritten[name] -= 1

    def passes(self, call: ast.Call, arguments: list[ast.expr]) -> Arguments:
        """What the call of the base class gives it."""
        vararg, kwarg = self.init.args.vararg, self.init.args.kwarg
        positional: list[Entry] = []
        for argument in arguments:
            match argument:
                case ast.Starred(value=ast.Name(id=name)) if vararg and name == vararg.arg:
                    positional += self.extra
                case ast.Starred():
                    raise _UnreadError(argument)
                case _:
                    positional.append(self.value(argument))
        keywords: dict[str, Entry] = {}
        for keyword in call.keywords:
            if keyword.arg:
                keywords[keyword.arg] = self.value(keyword.value)
            elif kwarg and dotted(keyword.value) == kwarg.arg:
                keywords.update(self.rest)
            else:
                entries, whole = self.inside.dict_layers(keyword.value, {})
                if not whole:
                    raise _UnreadError(keyword.value)
                keywords.update(entries)
        return Arguments(positional, keywords)


def is_none(node: ast.expr) -> bool:
    return isinstance(node, ast.Constant) and node.value is None


def hand_on(
    scope: Scope,
    cls: Definition,
    call: ast.Call,
    given: Given,
    defaults: Mapping[str, Entry],
) -> Handed:
    """Follow `cls(...)` through the `__init__`s of the tree; `given` are its keyword arguments."""
    keywords = {k: Entry(v, scope) for k, v in given.keywords.items() if isinstance(k, str)}
    passed = Arguments(
        [Entry(argument, scope) for argument in call.args], keywords | dict(given.arrived)
    )
    handed = Handed([], dict(given.arrived), None, [], set(), {})
    first: tuple[ast.Call, dict[str, Entry]] | None = None  # the first call of a base class
    found = _init_of(scope.project, cls)
    if found and any(isinstance(argument, ast.Starred) for argument in call.args):
        # Which parameters `*args` fills is not known, so none of them can be.
        handed.inits.append(found[1])
        return handed._replace(unread=(scope.module, call.lineno))
    while found is not None and found[1] not in handed.inits:
        owner, init = found
        calls = _base_calls(owner, init)
        if not calls:  # nothing to follow: the walker says what it sees
            return handed
        found = _next_init(scope.project, owner)
        handed.inits.append(init)
        decorators = {
            (dotted(decorator_target(node)) or "").rpartition(".")[2]
            for node in init.decorator_list
        }
        try:
            if len(calls) != 1 or not decorators <= HARMLESS_DECORATORS:
                if init.args.kwarg:
                    raise _UnreadError(init)
                return handed
            base_call, arguments = calls[0]
            if found is not None:
                run = ast.Call(base_call.func, arguments, base_call.keywords)
                ast.copy_location(run, base_call)
                handed.above[base_call] = (found[0].module, found[1], run)
            level = _Init(scope.project, owner, init, passed, defaults)
            level.before(base_call)
            passed = level.passes(base_call, arguments)
        except _UnreadError as stopped:
            return handed._replace(unread=(owner.module, stopped.line))
        if len(handed.inits) == 1:
            first = base_call, passed.keywords
        else:
            handed.answered.add(base_call)
    # The first call is counted where it stands only if a class above keeps an id it is given.
    if first and all(
        entry in passed.keywords.values()
        for name, entry in first[1].items()
        if name.endswith("conn_id")
    ):
        handed.answered.add(first[0])
    new = {
        name: entry
        for name, entry in passed.keywords.items()
        if entry.value is not given.keywords.get(name)
        and entry is not defaults.get(name)
        and not is_none(entry.value)
    }
    return handed._replace(positional=passed.positional, arguments=new)
