"""Name and constant resolution: what a name refers to and what an expression evaluates to."""

import ast
import builtins
import enum
import re
from collections import Counter
from collections.abc import Hashable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from functools import cache
from itertools import takewhile
from types import EllipsisType
from typing import NamedTuple, Self, TypeGuard, cast

from . import rules
from .project import (
    Definition,
    DefinitionNode,
    FunctionNode,
    Located,
    Method,
    Module,
    Project,
    dotted,
    has_decorator,
    names_stored,
    nodes_of,
    parameter_names,
    simple_assignment,
    stored_in,
)

# A DAG file may hold anything, and the text computed from it must stay small. An id in Airflow has
# at most 250 characters, so nothing longer is worth knowing.
LONGEST = 1000  # characters of a string put together with `+` or in an f-string
WIDE_FIELD = re.compile(r"\d{4,}")  # a width or precision in a format spec of 1000 or more
LOCAL_PREFIX = "<local>."  # marks a qualified name that is defined in the file being read
MAX_INHERITANCE_DEPTH = 10  # a class chain longer than this is not followed; it also stops cycles
DICT_MAKERS = ("dict", "copy.copy", "copy.deepcopy")
MOST_STEPS = 20  # names, attributes and calls looked through to find what stands behind a value
MOST_VALUES = 500
ANY = "*"  # as the index of a subscript: what a loop over the value gives
# Methods that change what they are called on, so that it holds more than is written.
CHANGING = frozenset({"update", "setdefault", "append", "extend", "insert", "add"})
# Calls that give the items of what they are given, in some order.
SAME_ITEMS = frozenset({"list", "tuple", "set", "frozenset", "sorted", "reversed", "iter"})
WRAPPERS = ("functools.partial", "staticmethod", "classmethod")
PARTS_OF_DICT = frozenset({"items", "values", "keys", "copy"})
PROPERTIES = ("property", "cached_property", "functools.cached_property")


class Unresolved(enum.Enum):
    """The value of an expression that cannot be computed without running the code."""

    UNRESOLVED = enum.auto()


UNRESOLVED = Unresolved.UNRESOLVED

type Const = str | bytes | int | float | complex | EllipsisType | list[Const] | Unresolved | None

# Keyword arguments by name. A dict literal passed with `**` may use any constant as a key.
type Keywords = dict[Hashable, ast.expr]


class Entry(NamedTuple):
    """The value of a dict's entry, and where to read it."""

    value: ast.expr
    scope: "Scope"


def _within(node: ast.expr) -> str | None:
    """The name that `name`, `name[...]` or `name[...][...]` is part of."""
    while isinstance(node, ast.Subscript):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


@cache
def assigned_twice(tree: ast.AST) -> frozenset[str]:
    scopes = [n for n in ast.walk(tree) if isinstance(n, ast.Module | FunctionNode)]
    counts = (Counter(stored_in(scope)) for scope in scopes)
    return frozenset(name for count in counts for name, times in count.items() if times > 1)


@cache
def given_entries(tree: ast.AST) -> frozenset[str]:
    """Names of dicts and lists that are given entries later, also through a second name."""
    given: set[str | None] = set()
    same: list[set[str]] = []
    for node in ast.walk(tree):
        match node:
            case ast.Assign(value=ast.Name(id=other), targets=[ast.Name(id=name)]):
                same.append({name, other})
            case ast.Subscript(value=owner, ctx=ast.Store()):
                given.add(_within(owner))
            case ast.Call(func=ast.Attribute(value=owner, attr=method)) if method in CHANGING:
                given.add(_within(owner))
    for _ in same:  # a name can be handed on as often as this
        given.update(*(names for names in same if names & given))
    return frozenset(name for name in given if name)


def may_differ(tree: ast.AST, name: str) -> bool:
    """Whether a dict can be other than what is written: assigned twice, or given entries later."""
    return name in assigned_twice(tree) or name in given_entries(tree)


def _part(value: ast.expr, index: ast.expr) -> ast.Subscript:
    return ast.copy_location(ast.Subscript(value, index, ast.Load()), value)


def _items_of(value: ast.expr) -> ast.expr:
    return _part(value, ast.Name(ANY, ast.Load()))


def _bound(target: ast.expr, value: ast.expr) -> Iterator[tuple[str, ast.expr | None]]:
    """What an assignment gives each name; None when that cannot be written as an expression."""
    if isinstance(target, ast.Name):
        yield target.id, value
    elif isinstance(target, ast.Tuple | ast.List):
        starred = False
        for i, item in enumerate(target.elts):
            starred = starred or isinstance(item, ast.Starred)
            if starred:
                yield from ((name, None) for name in names_stored(item))
            else:
                yield from _bound(item, _part(value, ast.Constant(i)))


@cache
def assigned(scope: ast.AST) -> dict[str, list[ast.expr | None]]:
    """What a module, function or class assigns each of its names, wherever it does."""
    found: dict[str, list[ast.expr | None]] = {}
    for node in nodes_of(scope):
        pairs: Iterable[tuple[str, ast.expr | None]] = []
        match node:
            case ast.Assign():
                pairs = [pair for target in node.targets for pair in _bound(target, node.value)]
            case ast.AnnAssign(value=ast.expr() as value) | ast.NamedExpr(value=value):
                pairs = _bound(node.target, value)
            case ast.For() | ast.AsyncFor() | ast.comprehension():
                pairs = _bound(node.target, _items_of(node.iter))
            case ast.withitem(optional_vars=ast.expr() as target):
                pairs = _bound(target, node.context_expr)
            case ast.AugAssign(target=ast.Name(id=name)) | ast.ExceptHandler(name=str(name)):
                pairs = [(name, None)]
            case ast.MatchAs(name=str(name)) | ast.MatchStar(name=str(name)):
                pairs = [(name, None)]
        for name, given in pairs:
            found.setdefault(name, []).append(given)
    return found


@cache
def assigned_to_self(cls: ast.ClassDef) -> dict[str, list[tuple[FunctionNode, ast.expr]]]:
    """What `self.name = value` in the methods of a class gives each name."""
    found: dict[str, list[tuple[FunctionNode, ast.expr]]] = {}
    for method in cls.body:
        if not isinstance(method, FunctionNode) or not (names := positional_names(method)):
            continue
        for node in nodes_of(method):
            pair = simple_assignment(node) if isinstance(node, ast.stmt) else None
            if pair and isinstance(pair[0], ast.Attribute) and dotted(pair[0].value) == names[0]:
                found.setdefault(pair[0].attr, []).append((method, pair[1]))
    return found


@cache
def defined_in(function: ast.AST) -> dict[str, DefinitionNode]:
    """The functions and classes written inside a function."""
    return {
        node.name: node
        for node in nodes_of(function)
        if isinstance(node, DefinitionNode) and node is not function
    }


class KeywordArguments(NamedTuple):
    by_name: Keywords
    unread: list[ast.expr]  # the `**` arguments that could not be read statically
    spread: dict[str, "Entry"]  # from the `**` arguments that are read in another place

    @property
    def unreadable(self) -> bool:
        return bool(self.unread)


def _any_unresolved(values: Iterable[Const]) -> bool:
    return any(value is UNRESOLVED for value in values)


def _is_class(found: Definition | None) -> TypeGuard[Definition]:
    return found is not None and isinstance(found.node, ast.ClassDef)


def positional_names(function: FunctionNode) -> list[str]:
    return [arg.arg for arg in function.args.posonlyargs + function.args.args]


def bind_arguments(
    caller: "Scope", own: "Scope", function: FunctionNode, call: ast.Call, *, skip_first: bool
) -> dict[str, Const]:
    """The parameters of `function` as they are when `call` runs it.

    Arguments are read in the caller's scope, defaults in `own`, the scope of the module that
    defines the function. Every name assigned inside the function is unknown: the walk does not
    track assignments, and a stale module constant of the same name must not be taken for its
    value. The first parameter of a bound method (`self`, `cls`) comes from the receiver, not from
    the arguments: `skip_first` leaves it out.
    """
    bound: dict[str, Const] = dict.fromkeys(parameter_names(function), UNRESOLVED)
    bound.update(_defaults(own, function))
    bound.update(_given(caller, function, call, skip_first))
    for name, (value, where) in caller.arrived(call).items():
        if name in bound:
            bound[name] = where.const(value)
    bound.update(dict.fromkeys(names_stored(function), UNRESOLVED))
    return bound


def _defaults(own: "Scope", function: FunctionNode) -> dict[str, Const]:
    return {name: own.const(default) for name, default in _default_nodes(function).items()}


def _default_nodes(function: FunctionNode) -> dict[str, ast.expr]:
    arguments = function.args
    positional = positional_names(function)
    defaults = arguments.defaults
    nodes: dict[str, ast.expr] = dict(
        zip(positional[len(positional) - len(defaults) :], defaults, strict=True)
    )
    for arg, default in zip(arguments.kwonlyargs, arguments.kw_defaults, strict=True):
        if default:
            nodes[arg.arg] = default
    return nodes


def _given(
    caller: "Scope", function: FunctionNode, call: ast.Call, skip_first: bool
) -> dict[str, Const]:
    """The parameters the call gives a value. A `*` or an unreadable `**` may give any other."""
    parameters = parameter_names(function)
    positional = positional_names(function)[1:] if skip_first else positional_names(function)
    star = next((i for i, arg in enumerate(call.args) if isinstance(arg, ast.Starred)), None)
    plain = call.args if star is None else call.args[:star]
    values = {name: caller.const(value) for name, value in zip(positional, plain, strict=False)}
    keywords = caller.keyword_arguments(call)
    for name, value in keywords.by_name.items():
        if name in parameters:
            values[str(name)] = caller.const(value)
    unknown = positional[len(plain) :] if star is not None else []
    for name in [*unknown, *(parameters if keywords.unreadable else [])]:
        values.setdefault(name, UNRESOLVED)
    return values


def first_parameter(function: FunctionNode, receiver: "Receiver | None") -> "Receiver | None":
    """What the first parameter of a method holds when called on `receiver`; None when unbound."""
    if receiver is None or has_decorator(function, "staticmethod"):
        return None
    if has_decorator(function, "classmethod"):
        return Receiver(receiver.cls, instance=False)
    return receiver if receiver.instance else None


class Receiver(NamedTuple):
    """A class of the tree that a method is called on: the class itself or one of its instances."""

    cls: Definition
    instance: bool


class Behind(NamedTuple):
    """An expression that a value can be, and where to read it."""

    value: ast.expr
    scope: "Scope"
    method: tuple[Method, Receiver] | None = None  # when it is a method of a class of the tree


class Contents(NamedTuple):
    """What a dict or list holds, as (key, value): no key where only the order would tell it."""

    entries: list[tuple[ast.expr | None, Entry]]
    is_dict: bool
    whole: bool  # these are all of them


type Values = tuple[list[Behind], bool]  # the second: these are all that it can be
type Seen = frozenset[tuple[int, str]]  # names and calls that were looked through on the way


def _together(parts: Iterable[Values]) -> Values:
    found: dict[tuple[int, int], Behind] = {}
    whole = True
    for behind, known in parts:
        whole = whole and known
        for one in behind:
            found[id(one.value), id(one.scope) if one.scope.function else 0] = one
        if len(found) > MOST_VALUES:
            return list(found.values()), False
    return list(found.values()), whole


def _can_grow(value: ast.expr) -> bool:
    return isinstance(
        value, ast.Dict | ast.List | ast.Set | ast.Call | ast.DictComp | ast.ListComp | ast.BinOp
    )


def _looped(part: str, found: Contents) -> Contents:
    """What a loop over `.items()`, `.values()` or `.keys()` of a dict gives."""
    return Contents([(None, _dict_part(part, *pair)) for pair in found.entries], False, found.whole)


def _joined(parts: Iterable[Contents], *, is_dict: bool) -> Contents:
    parts = list(parts)
    entries = [pair for part in parts for pair in part.entries]
    return Contents(entries, is_dict, all(part.whole for part in parts))


def _dict_part(part: str, key: ast.expr | None, entry: Entry) -> Entry:
    """What a loop over `.items()`, `.values()` or `.keys()` of a dict gives for an entry."""
    if part == "values":
        return entry
    key = key or ast.copy_location(ast.Name(ANY, ast.Load()), entry.value)
    if part == "keys":
        return Entry(key, entry.scope)
    pair = ast.Tuple([key, entry.value], ast.Load())
    return Entry(ast.copy_location(pair, entry.value), entry.scope)


@dataclass
class Spread:
    """The `**kwargs` of a function that is being followed."""

    name: str
    rest: dict[str, Entry] | None  # what it holds, as far as the walk has come; None: not known
    silent: bool = False  # not known here, and already answered for


@dataclass(frozen=True)
class Scope:
    """Where names are looked up: the module being read, and the variables of the calls followed.

    A scope is never changed; `in_module` and `bind` return the scope to use instead.
    """

    project: Project
    module: Module
    # Variables shadow the module's names; UNRESOLVED when the value is not known.
    env: dict[str, Const]
    # The first parameter of a followed method (`self`, `cls`) shadows the module's names too.
    receivers: dict[str, Receiver] = field(default_factory=dict)
    spread: Spread | None = None
    # Parameters of the followed function whose value is known by where it is written.
    held: dict[str, Entry] = field(default_factory=dict)
    # The function whose body is read, and the scope of the function that it is written in.
    function: FunctionNode | ast.Lambda | None = None
    outer: "Scope | None" = None
    # Functions and classes as they are at this point of the walk: a file can define a name twice.
    defs: dict[str, DefinitionNode] = field(default_factory=dict)

    @property
    def top(self) -> "Scope":
        """Where the module's own names are read, without the variables of a function."""
        defs = self.defs if self.function is None else {}
        return Scope(self.project, self.module, {}, defs=defs)

    def value(self, node: ast.expr) -> Entry:
        """`node`, or for such a parameter the value it was given, with the scope to read it in."""
        if isinstance(node, ast.Name) and node.id in self.held:
            return self.held[node.id]
        return Entry(node, self)

    def arrived(self, call: ast.Call) -> dict[str, Entry]:
        """What `call` is given from further out: through that `**kwargs`, or a parameter."""
        spread = self.spread
        found: dict[str, Entry] = {}
        for keyword in call.keywords:
            if keyword.arg is None:
                if spread and spread.rest is not None and dotted(keyword.value) == spread.name:
                    found.update(spread.rest)
            elif isinstance(keyword.value, ast.Name) and keyword.value.id in self.held:
                found[keyword.arg] = self.held[keyword.value.id]
        return self.keyword_arguments(call).spread | found

    def in_module(self, module: Module) -> Self:
        """Read `module`'s names while the variables of the followed call still shadow them."""
        if module is self.module:
            return self
        return replace(self, module=module, function=None, outer=None, defs={})

    def bind(self, names: Iterable[str]) -> Self:
        """The variables `names` bound to values that are not known."""
        names = list(names)
        receivers = {name: found for name, found in self.receivers.items() if name not in names}
        spread = self.spread if self.spread and self.spread.name not in names else None
        env = {**self.env, **dict.fromkeys(names, UNRESOLVED)}
        held = {name: found for name, found in self.held.items() if name not in names}
        return replace(self, env=env, receivers=receivers, spread=spread, held=held)

    def qualify(self, node: ast.expr) -> str | None:
        """The full name a reference stands for, such as `airflow.sdk.Variable.get` or `print`."""
        name = dotted(node)
        if name is None:
            return None
        head, _, rest = name.partition(".")
        if head in self.env:
            return None
        if head in self.defs or head in self.module.defs:
            return f"{LOCAL_PREFIX}{name}"
        if head in self.module.imports:
            return ".".join(filter(None, (self.module.imports[head], rest)))
        return name if hasattr(builtins, head) else None

    def receivers_of(self, node: ast.expr) -> tuple[list[Receiver], bool]:
        """The classes of the tree that `node` can be or hold an instance of: `F`, `F()`, `self`.

        And whether that is all it can be, other than something from outside the tree.
        """
        behind, whole = self.values(node)
        found: list[Receiver] = []
        for value, scope, method in behind:
            receiver, outside = scope._receiver(value) if method is None else (None, False)
            if receiver is not None:
                found.append(receiver)
            whole = whole and (receiver is not None or outside)
        return found, whole and bool(behind)

    def _receiver(self, value: ast.expr) -> tuple[Receiver | None, bool]:
        """The class of the tree that a value is or is made from, or whether it is from outside."""
        if isinstance(value, ast.Name) and value.id in self.receivers:
            return self.receivers[value.id], False
        if isinstance(
            value, ast.Constant | ast.Dict | ast.List | ast.Set | ast.Tuple | ast.JoinedStr
        ):
            return None, True
        name = self.qualify(value.func if isinstance(value, ast.Call) else value)
        cls = self.definition(name)
        if _is_class(cls):
            return Receiver(cls, instance=isinstance(value, ast.Call)), False
        return None, cls is None and name is not None and not name.startswith(LOCAL_PREFIX)

    def called_methods(self, target: ast.Attribute) -> list[tuple[Method, Receiver]]:
        """The methods of classes of the tree that `receiver.name` can be, and what each is on."""
        return [
            (method, receiver)
            for receiver in self.receivers_of(target.value)[0]
            if (method := self.method(receiver.cls, target.attr)) is not None
        ]

    def lambda_of(self, node: ast.expr) -> ast.Lambda | None:
        """The lambda that `node` is, or that the name `node` was assigned."""
        if isinstance(node, ast.Name) and node.id not in self.env:
            node = self.module.constants.get(node.id, node)
        return node if isinstance(node, ast.Lambda) else None

    def locate(self, name: str, importer: Module | None = None) -> Located | None:
        try:
            return self.project.locate(name, importer or self.module)
        except (SyntaxError, ValueError):
            return None

    def definition(self, qualified: str | None) -> Definition | None:
        """The function or class behind a qualified name, when its source is in the scanned tree."""
        if qualified is None:
            return None
        if qualified.startswith(LOCAL_PREFIX):
            module, name = self.module, qualified.removeprefix(LOCAL_PREFIX)
        else:
            located = self.locate(qualified)
            if located is None:
                return None
            module, name = located
        node = self.defs.get(name) if module is self.module else None
        node = node or module.defs.get(name)
        if node is not None:
            return Definition(module, node)
        if name in module.imports and module is not self.module:
            return self._reexported(module, name)
        return None

    def method(self, cls: Definition, name: str, depth: int = 0) -> Method | None:
        """`name` as a method of a class of the tree: in its body, else in its bases."""
        if not isinstance(cls.node, ast.ClassDef) or depth > MAX_INHERITANCE_DEPTH:
            return None
        for node in reversed(cls.node.body):  # the last definition of a name is the one that counts
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == name:
                return Method(cls.module, node)
        in_class_module = self.in_module(cls.module)
        for base in cls.node.bases:
            parent = in_class_module.definition(in_class_module.qualify(base))
            if parent is not None and parent.node is not cls.node:
                found = in_class_module.method(parent, name, depth + 1)
                if found is not None:
                    return found
        return None

    def _reexported(self, module: Module, name: str, depth: int = 0) -> Definition | None:
        """`name` is imported into `module` from another file of the tree; follow it there."""
        located = self.locate(module.imports[name], module)
        if located is None:
            return None
        if located.attribute in located.module.defs:
            return Definition(located.module, located.module.defs[located.attribute])
        if located.attribute in located.module.imports and depth < MAX_INHERITANCE_DEPTH:
            return self._reexported(located.module, located.attribute, depth + 1)
        return None

    # --- the scope of a function

    def home_of(self, function: ast.AST) -> "Scope | None":
        """The scope whose variables a function can use, when it is written inside another one."""
        scope: Scope | None = self
        while scope is not None:
            if scope.function is not None and function in defined_in(scope.function).values():
                return scope
            scope = scope.outer
        return None

    def inside(
        self,
        module: Module,
        function: FunctionNode | ast.Lambda,
        receiver: Receiver | None = None,
        home: "Scope | None" = None,
    ) -> "Scope":
        """The scope of a function of which it is not known what it is given."""
        names = [*parameter_names(function), *names_stored(function)]
        return self._scope_of(
            module, function, dict.fromkeys(names, UNRESOLVED), {}, receiver, home
        )

    def entered(
        self,
        found: Definition,
        call: ast.Call,
        receiver: Receiver | None = None,
        home: "Scope | None" = None,
    ) -> "Scope":
        """The scope of a function that `call` runs, with what the call gives it.

        `receiver` is the class or instance a method is called on; the first parameter of the
        method holds it, except for a static method and for an instance method called on a class.
        """
        module, function = found
        if isinstance(function, ast.ClassDef):
            return Scope(self.project, module, {})
        own = home or Scope(self.project, module, {})
        first = first_parameter(function, receiver)
        env = bind_arguments(self, own, function, call, skip_first=first is not None)
        held, rest = self._given_to(own, function, call, 1 if first else 0)
        made = self._scope_of(module, function, env, held, first, home)
        if kwargs := function.args.kwarg:
            return replace(made, spread=Spread(kwargs.arg, rest))
        return made

    def _scope_of(  # noqa: PLR0913, PLR0917 -- the fields of the scope that differ
        self,
        module: Module,
        function: FunctionNode | ast.Lambda,
        env: dict[str, Const],
        held: dict[str, Entry],
        receiver: Receiver | None,
        home: "Scope | None",
    ) -> "Scope":
        own = defined_in(function)
        # A method written as `def run(*args)` has no first parameter to hold the receiver.
        names = [arg.arg for arg in function.args.posonlyargs + function.args.args][:1]
        receivers = dict.fromkeys(names, receiver) if receiver else {}
        known = {name: found for name, found in receivers.items() if found is not None}
        if home is None:
            return Scope(self.project, module, env, known, None, held, function, None, dict(own))
        # A nested function reads the variables of the one around it, unless it has its own.
        theirs = home.bind([*env, *own])
        return Scope(
            self.project,
            module,
            {name: value for name, value in theirs.env.items() if name not in own} | env,
            theirs.receivers | known,
            theirs.spread,
            theirs.held | held,
            function,
            home,
            {**home.defs, **own},
        )

    def _given_to(
        self, own: "Scope", function: FunctionNode, call: ast.Call, skipped: int
    ) -> tuple[dict[str, Entry], dict[str, Entry] | None]:
        """What `call` gives `function`, by where each value is written.

        The parameters whose value is known that way, and what `**kwargs` holds: None when the
        call does not say.
        """
        arguments = self.keyword_arguments(call)
        written = {
            name: self.value(value)
            for name, value in arguments.by_name.items()
            if isinstance(name, str)
        }
        written |= self.arrived(call)
        plain = list(takewhile(lambda argument: not isinstance(argument, ast.Starred), call.args))
        held: dict[str, Entry] = {}
        # What `*args` or an unreadable `**` fill is not known, so no default can be taken then.
        if len(plain) == len(call.args) and not arguments.unreadable:
            held = {name: Entry(node, own) for name, node in _default_nodes(function).items()}
        names = positional_names(function)[skipped:]
        held.update(zip(names, map(self.value, plain), strict=False))
        held.update(written)
        named = {*positional_names(function), *(arg.arg for arg in function.args.kwonlyargs)}
        # Nor is a parameter that the function assigns or changes what the call gave it.
        unchanged = named - set(names_stored(function))
        known = {name for name in unchanged if not may_differ(function, name)}
        rest = {name: entry for name, entry in written.items() if name not in named}
        return (
            {name: entry for name, entry in held.items() if name in known},
            None if arguments.unreadable else rest,
        )

    # --- what can stand behind a value

    def single(self, node: ast.expr) -> Entry | None:
        """The one expression behind a name or a part of something, when there is just one."""
        key = (id(self.module), ast.dump(node))
        if key in self.project.resolving:  # it is defined through itself
            return None
        self.project.resolving.add(key)
        behind, whole = self.values(node)
        self.project.resolving.discard(key)
        if not whole or len(behind) != 1 or behind[0].method is not None:
            return None
        return Entry(behind[0].value, behind[0].scope)

    def values(  # noqa: PLR0911 -- one case for each kind of expression
        self, node: ast.expr, seen: Seen = frozenset()
    ) -> Values:
        """Every expression that can stand behind `node`, and whether these are all of them.

        Followed are names, parameters, loops over what is written, entries of dicts and lists,
        attributes and what functions of the tree return. A `functools.partial` stands for itself.
        """
        if len(seen) > MOST_STEPS:
            return [], False
        match node:
            case ast.Name():
                return self._behind_name(node, seen)
            case ast.Attribute():
                return self._behind_attribute(node, seen)
            case ast.Subscript():
                return self._behind_part(node, seen)
            case ast.Call():
                return self._behind_call(node, seen)
            case ast.IfExp():
                return self._all_of([node.body, node.orelse], seen)
            case ast.BoolOp():
                return self._all_of(node.values, seen)
            case ast.NamedExpr():
                return self.values(node.value, seen)
        return [Behind(node, self)], True

    def _all_of(self, nodes: Iterable[ast.expr | None], seen: Seen) -> Values:
        return _together(
            self.values(node, seen) if node is not None else ([], False) for node in nodes
        )

    def _behind_name(  # noqa: PLR0911 -- the places a name can be from, in Python's order
        self, node: ast.Name, seen: Seen
    ) -> Values:
        name, function = node.id, self.function
        if name in self.held:
            value, where = self.held[name]
            return where.values(value, seen | {(id(value), name)})
        if name in self.receivers:
            return [Behind(node, self)], True
        if function is not None:
            if name in parameter_names(function):
                return self._default_of(name, function, seen)
            if name in assigned(function) or name in defined_in(function):
                return self._assigned(node, function, seen)
            if self.outer is not None:
                return self.outer.values(node, seen)
        top = self.top
        if name in self.module.defs or name in assigned(self.module.tree):
            return top._assigned(node, self.module.tree, seen)
        if name in self.module.imports:
            return self._behind_import(Behind(node, top), self.module.imports[name], seen)
        return [Behind(node, top)], hasattr(builtins, name)

    def _default_of(self, name: str, function: FunctionNode | ast.Lambda, seen: Seen) -> Values:
        """A parameter that nothing is known to be given for, such as `def run(job=job)`."""
        default = None if isinstance(function, ast.Lambda) else _default_nodes(function).get(name)
        key = (id(function), name)
        if default is None or key in seen:
            return [], False
        return (self.outer or self.top).values(default, seen | {key})[0], False

    def _assigned(self, node: ast.Name, tree: ast.AST, seen: Seen) -> Values:
        name, key = node.id, (id(tree), node.id)
        known = name in self.defs or name in self.module.defs
        defined = [Behind(node, self)] if known else []
        if key in seen:  # `f = partial(f)` names itself
            return defined, True
        found, whole = self._all_of(assigned(tree).get(name, []), seen | {key})
        changed = name in given_entries(tree) or name in self.module.changed
        more = changed and any(_can_grow(behind.value) for behind in found)
        return defined + found, whole and not more

    def _behind_import(self, node: Behind, qualified: str, seen: Seen) -> Values:
        """A name of another file of the tree; one from elsewhere stands for itself."""
        if self.definition(qualified) is not None:
            return [node], True
        located = self.locate(qualified)
        if located is None or not located.attribute:
            return [node], True
        key = (id(located.module), located.attribute)
        if key in seen:
            return [], False
        there = Scope(self.project, located.module, {})
        return there.values(ast.parse(located.attribute, mode="eval").body, seen | {key})

    def _behind_attribute(self, node: ast.Attribute, seen: Seen) -> Values:
        name = self.qualify(node)
        if name is not None and not name.startswith(LOCAL_PREFIX):
            if _is_class(self.definition(name.rpartition(".")[0])):
                return self._member_of(node, seen)
            return self._behind_import(Behind(node, self), name, seen)
        return self._member_of(node, seen)

    def _member_of(self, node: ast.Attribute, seen: Seen) -> Values:
        # Counted as a step, or a chain of thousands of calls would be read again at each link.
        owners, whole = self.values(node.value, seen | {(id(node), node.attr)})
        found: list[Values] = []
        for value, scope, method in owners:
            receiver, outside = scope._receiver(value) if method is None else (None, False)
            if receiver is not None:
                found.append(self._member(receiver, node, seen))
            else:  # a method of something from outside: that is all there is to say
                found.append(([Behind(value, scope)] if outside else [], outside))
        behind, known = _together(found)
        return behind, whole and known

    def _member(self, receiver: Receiver, node: ast.Attribute, seen: Seen) -> Values:
        """What `node` is on a class of the tree: a method, or what the class assigns to it."""
        method = self.method(receiver.cls, node.attr)
        if method is not None:
            if any(has_decorator(method.node, kind) for kind in PROPERTIES):
                inside = self.inside(method.module, method.node, receiver)
                return inside._returned(method.node, seen)
            return [Behind(node, self, (method, receiver))], True
        for cls in self.classes(receiver.cls):
            key = (id(cls.node), node.attr)
            if not isinstance(cls.node, ast.ClassDef) or key in seen:
                continue
            there = Scope(self.project, cls.module, {})
            found = [
                there.values(value, seen | {key}) if value is not None else ([], False)
                for value in assigned(cls.node).get(node.attr, [])
            ]
            for function, value in assigned_to_self(cls.node).get(node.attr, []):
                inside = self.inside(cls.module, function, receiver)
                found.append(inside.values(value, seen | {key}))
            if found:
                return _together(found)
        return [], False

    def classes(self, cls: Definition, depth: int = 0) -> Iterator[Definition]:
        """A class of the tree and the classes of the tree that it is made from."""
        if not isinstance(cls.node, ast.ClassDef) or depth > MAX_INHERITANCE_DEPTH:
            return
        yield cls
        inside = Scope(self.project, cls.module, {})
        for base in cls.node.bases:
            parent = inside.definition(inside.qualify(base))
            if parent is not None and parent.node is not cls.node:
                yield from self.classes(parent, depth + 1)

    def _behind_call(self, node: ast.Call, seen: Seen) -> Values:
        name = self.qualify(node.func)
        if isinstance(node.func, ast.Attribute):
            if node.func.attr in PARTS_OF_DICT and not node.args:
                return [Behind(node, self)], True
            if node.func.attr == "get" and node.args and name is None:
                entry = self._behind_part(_part(node.func.value, node.args[0]), seen)
                if entry[0]:
                    return _together([entry, self._all_of(node.args[1:], seen)])
        if name is not None and self.definition(name) is None and LOCAL_PREFIX not in name:
            return [Behind(node, self)], True
        called, whole = self.values(node.func, seen)
        behind, known = _together(self._result(node, one, seen) for one in called)
        return behind, whole and known

    def _result(self, node: ast.Call, called: Behind, seen: Seen) -> Values:
        """What `node` gives when `called` is what it calls."""
        value, scope, method = called
        if isinstance(value, ast.Lambda):
            key = (id(value), f"{id(node)}")
            if key in seen:
                return [], False
            return scope.inside(scope.module, value, home=scope).values(value.body, seen | {key})
        name = scope.qualify(value) if method is None else None
        found = Definition(*method[0]) if method else scope.definition(name)
        if found is None:
            return [Behind(node, self)], name is not None
        # A class makes an instance; a decorated function makes a task, or is for the walk to read.
        if isinstance(found.node, ast.ClassDef) or (found.node.decorator_list and not method):
            return [
                Behind(ast.copy_location(ast.Call(value, node.args, node.keywords), node), scope)
                if scope is not self
                else Behind(node, self)
            ], True
        key = (id(found.node), f"{id(node)}")
        if key in seen:
            return [], False
        receiver = method[1] if method else None
        inside = self.entered(found, node, receiver, scope.home_of(found.node))
        return inside._returned(found.node, seen | {key})

    def _returned(self, function: FunctionNode, seen: Seen) -> Values:
        """What a function can return, read inside it."""
        nodes = list(nodes_of(function))
        if any(isinstance(node, ast.Yield | ast.YieldFrom) for node in nodes):
            return [], False
        return self._all_of(
            [node.value for node in nodes if isinstance(node, ast.Return) and node.value], seen
        )

    def _behind_part(self, node: ast.Subscript, seen: Seen) -> Values:
        """`name[key]`: that entry when it can be told which, else every entry."""
        if isinstance(node.slice, ast.Slice):
            return self.values(node.value, seen)
        looped = isinstance(node.slice, ast.Name) and node.slice.id == ANY
        key = UNRESOLVED if looped else self.const(node.slice)
        owners, whole = self.values(node.value, seen)
        found: list[Values] = []
        for owner in owners:
            held = owner.scope.contents(owner.value, seen)
            whole = whole and held.whole
            picked = looped
            for name, (value, scope) in held.entries:
                if looped and held.is_dict and name is not None:
                    found.append(scope.values(name, seen))
                    continue
                if key is not UNRESOLVED and name is not None:
                    written = scope.const(name)
                    if written is not UNRESOLVED and written != key:
                        continue
                picked = True
                found.append(scope.values(value, seen))
            whole = whole and picked
        behind, known = _together(found)
        return behind, whole and known

    def wrapped(self, value: ast.expr) -> ast.expr | None:
        """The function inside `functools.partial(function, ...)` or `staticmethod(function)`."""
        if isinstance(value, ast.Call) and self.qualify(value.func) in WRAPPERS:
            named = [keyword.value for keyword in value.keywords if keyword.arg == "func"]
            return next(iter([*value.args, *named]), None)
        return None

    def contents(  # noqa: PLR0911 -- one case for each way to write one
        self, node: ast.expr, seen: Seen = frozenset()
    ) -> Contents:
        """The entries of a dict or list as it is written."""
        match node:
            case ast.Constant(value=None):  # `default_args=None`
                return Contents([], is_dict=True, whole=True)
            case ast.Dict():
                pairs = zip(node.keys, node.values, strict=True)
                return _joined(
                    [
                        self._merged(value, seen) if key is None else self._entry(key, value)
                        for key, value in pairs
                    ],
                    is_dict=True,
                )
            case ast.List() | ast.Tuple() | ast.Set():
                starred = any(isinstance(item, ast.Starred) for item in node.elts)
                return _joined(
                    [
                        self._merged(item.value, seen)
                        if isinstance(item, ast.Starred)
                        else self._entry(None if starred else ast.Constant(i), item)
                        for i, item in enumerate(node.elts)
                    ],
                    is_dict=False,
                )
            case ast.ListComp() | ast.SetComp() | ast.GeneratorExp():
                return self._entry(None, node.elt)
            case ast.DictComp():
                return self._entry(node.key, node.value)._replace(is_dict=True)
            case ast.BinOp(op=ast.Add() | ast.BitOr()):
                left = self._merged(node.left, seen)
                return _joined([left, self._merged(node.right, seen)], is_dict=left.is_dict)
            case ast.Call():
                return self._contents_of_call(node, seen)
        return Contents([], is_dict=False, whole=False)

    def _entry(self, key: ast.expr | None, value: ast.expr) -> Contents:
        return Contents([(key, Entry(value, self))], is_dict=False, whole=True)

    def _merged(self, node: ast.expr, seen: Seen) -> Contents:
        """The entries of another dict or list, such as `**other`, wherever the tree holds it."""
        owners, whole = self.values(node, seen)
        parts = [scope.contents(value, seen) for value, scope, _ in owners]
        found = _joined(parts, is_dict=any(part.is_dict for part in parts))
        return found._replace(whole=whole and found.whole and len(owners) == 1)

    def _contents_of_call(  # noqa: PLR0911 -- one case for each call that is known
        self, node: ast.Call, seen: Seen
    ) -> Contents:
        match node:
            case ast.Call(func=ast.Attribute(value=owner, attr="copy"), args=[]):
                return self._merged(owner, seen)
            case ast.Call(func=ast.Attribute(value=owner, attr=part), args=[]) if (
                part in PARTS_OF_DICT
            ):
                return _looped(part, self._merged(owner, seen))
            case ast.Call(func=ast.Name(id="enumerate"), args=[items, *_]):
                pair = ast.Tuple([ast.Name(ANY, ast.Load()), _items_of(items)], ast.Load())
                return self._entry(None, ast.copy_location(pair, node))
            case ast.Call(func=ast.Name(id="zip"), args=args):
                row = ast.Tuple([_items_of(items) for items in args], ast.Load())
                return self._entry(None, ast.copy_location(row, node))
            case ast.Call(func=ast.Name(id=name), args=[items]) if name in SAME_ITEMS:
                found = self._merged(items, seen)
                return _looped("keys" if found.is_dict else "values", found)
        if self.qualify(node.func) not in DICT_MAKERS:
            return Contents([], is_dict=False, whole=False)
        parts = [self._merged(argument, seen) for argument in node.args]
        parts += [
            self._merged(keyword.value, seen)
            if keyword.arg is None
            else self._entry(ast.Constant(keyword.arg), keyword.value)
            for keyword in node.keywords
        ]
        return _joined(parts, is_dict=True)

    def const(self, node: ast.expr) -> Const:  # noqa: C901 -- one case for each kind of literal
        """The value of a literal, a constant name, a list, an f-string or a `+` of strings."""
        result: Const
        match node:
            case ast.Constant():
                result = node.value
            case ast.Name() if node.id in self.env:
                result = self.env[node.id]
                if result is UNRESOLVED:
                    result = self._behind_constant(node)
            case ast.Name() if node.id in self.module.constants:
                result = self._module_constant(node.id)
            case ast.Attribute() if (rule := self._trigger_rule(node)) is not UNRESOLVED:
                result = rule
            case ast.Name() | ast.Attribute() | ast.Subscript():
                result = self._behind_constant(node)
            case ast.List() | ast.Tuple():
                items = [self.const(item) for item in node.elts]
                result = UNRESOLVED if _any_unresolved(items) else items
            case ast.JoinedStr():
                parts = [self._formatted(part) for part in node.values]
                result = UNRESOLVED if _any_unresolved(parts) else "".join(map(str, parts))
                # A longer text is not kept, or it could double from one constant to the next.
                if isinstance(result, str) and len(result) > LONGEST:
                    result = UNRESOLVED
            case ast.BinOp(op=ast.Add()):
                result = self._concatenate(self.const(node.left), self.const(node.right))
            case _:
                result = UNRESOLVED
        return result

    def _module_constant(self, name: str) -> Const:
        """The value of a name the module assigns once, read where the module defines it."""
        values = self.module.constant_values
        if name not in values:
            values[name] = UNRESOLVED  # for a constant that is defined through itself
            at_module_level = replace(self, env={}, receivers={})
            values[name] = at_module_level.const(self.module.constants[name])
        return cast("Const", values[name])

    def _formatted(self, part: ast.expr) -> Const:
        """The text of one piece of an f-string, with its conversion and format spec applied."""
        if not isinstance(part, ast.FormattedValue):
            return self.const(part)
        value = self.const(part.value)
        spec = self.const(part.format_spec) if part.format_spec else ""
        # A tuple reads as a list here, so it would be formatted wrongly.
        if value is UNRESOLVED or isinstance(value, list) or not isinstance(spec, str):
            return UNRESOLVED
        if WIDE_FIELD.search(spec):
            return UNRESOLVED
        converters = {ord("s"): str, ord("r"): repr, ord("a"): ascii}
        try:
            return format(converters.get(part.conversion, lambda text: text)(value), spec)
        except (TypeError, ValueError, OverflowError):
            return UNRESOLVED

    @staticmethod
    def _concatenate(left: Const, right: Const) -> Const:
        if isinstance(left, str) and isinstance(right, str) and len(left) + len(right) <= LONGEST:
            return left + right
        return UNRESOLVED

    def _behind_constant(self, node: ast.expr) -> Const:
        """A constant of another file or class, or of a local name, an attribute or an entry."""
        found = self.single(node)
        if found is None or isinstance(
            found.value, ast.Name | ast.Subscript | ast.List | ast.Tuple
        ):
            return UNRESOLVED
        if isinstance(found.value, ast.Attribute):
            return found.scope._trigger_rule(found.value)
        return found.scope.const(found.value)

    def _trigger_rule(self, node: ast.Attribute) -> Const:
        """`TriggerRule.ALL_DONE`, with or without `.value`, is "all_done"."""
        owner, _, member = (self.qualify(node) or "").removesuffix(".value").rpartition(".")
        rule = rules.OLD_TRIGGER_RULES.get(member.lower(), member.lower())
        if owner in rules.TRIGGER_RULE_CLASSES and rule in rules.TRIGGER_RULES:
            return rule
        return UNRESOLVED

    def dict_entries(self, node: ast.expr | None) -> Keywords | None:
        """The entries of a dict literal or `dict(...)` call, also through a name assigned once."""
        if isinstance(node, ast.Name):
            if node.id in self.env or self.differs(node.id):
                return None
            node = self.module.constants.get(node.id)
        if isinstance(node, ast.Call) and self.qualify(node.func) == "dict" and not node.args:
            if all(keyword.arg for keyword in node.keywords):
                return {keyword.arg: keyword.value for keyword in node.keywords}
            return None
        if isinstance(node, ast.Dict):
            return self._literal_entries(node)
        return None

    def differs(self, name: str) -> bool:
        """Whether a dict of this module or of the function that is read is changed later."""
        trees = (self.module.tree, self.function) if self.function else (self.module.tree,)
        return name in self.module.changed or any(may_differ(tree, name) for tree in trees)

    @staticmethod
    def _literal_entries(node: ast.Dict) -> Keywords | None:
        entries: Keywords = {}
        for key, value in zip(node.keys, node.values, strict=True):
            if not isinstance(key, ast.Constant):
                return None
            entries[key.value] = value
        return entries

    def dict_layers(
        self, node: ast.expr, kept: Mapping[str, ast.expr | None]
    ) -> tuple[dict[str, "Entry"], bool]:
        """The entries of a dict wherever the tree holds it, and whether these are all of them.

        Each entry comes with the scope to read its value in, which can be another module's.
        `kept` holds what the names of this module were last assigned.
        """
        behind, whole = self.values(node)
        whole = whole and len(behind) == 1
        last = kept.get(node.id) if isinstance(node, ast.Name) else None
        if last is not None and len(behind) != 1:
            behind = [Behind(last, self)]
        if len(behind) != 1:
            return {}, False
        value, scope, _ = behind[0]
        found = scope.contents(value)
        entries: dict[str, Entry] = {}
        for key, entry in found.entries:
            name = entry.scope.const(key) if key is not None else None
            if isinstance(name, str):
                entries[name] = entry
            else:
                whole = False
        return entries, whole and found.whole

    def keyword_arguments(self, call: ast.Call) -> KeywordArguments:
        """The keyword arguments of a call, with `**name` expanded when `name` is a dict literal."""
        by_name: Keywords = {}
        unread: list[ast.expr] = []
        spread: dict[str, Entry] = {}
        for keyword in call.keywords:
            if keyword.arg:
                by_name[keyword.arg] = keyword.value
                continue
            followed = self.spread if self.spread and self.spread.rest is not None else None
            if followed and dotted(keyword.value) == followed.name:
                continue  # `arrived` gives these
            entries = self.dict_entries(keyword.value)
            if entries is not None:
                by_name.update(entries)
                continue
            layers, whole = self.dict_layers(keyword.value, {})
            if whole:
                spread.update(layers)
            else:
                unread.append(keyword.value)
        return KeywordArguments(by_name, unread, spread)
