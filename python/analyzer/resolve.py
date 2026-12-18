"""Name and constant resolution: what a name refers to and what an expression evaluates to."""

import ast
import builtins
import enum
import re
from collections.abc import Hashable, Iterable
from dataclasses import dataclass, field, replace
from types import EllipsisType
from typing import NamedTuple, Self, TypeGuard, cast

from . import rules
from .project import Definition, Located, Method, Module, Project, dotted

# A DAG file may hold anything, and the text computed from it must stay small. An id in Airflow has
# at most 250 characters, so nothing longer is worth knowing.
LONGEST = 1000  # characters of a string put together with `+` or in an f-string
WIDE_FIELD = re.compile(r"\d{4,}")  # a width or precision in a format spec of 1000 or more
LOCAL_PREFIX = "<local>."  # marks a qualified name that is defined in the file being read
MAX_INHERITANCE_DEPTH = 10  # a class chain longer than this is not followed; it also stops cycles


class Unresolved(enum.Enum):
    """The value of an expression that cannot be computed without running the code."""

    UNRESOLVED = enum.auto()


UNRESOLVED = Unresolved.UNRESOLVED

type Const = str | bytes | int | float | complex | EllipsisType | list[Const] | Unresolved | None

# Keyword arguments by name. A dict literal passed with `**` may use any constant as a key.
type Keywords = dict[Hashable, ast.expr]


class KeywordArguments(NamedTuple):
    by_name: Keywords
    unreadable: bool  # some `**` argument could not be read statically


def _any_unresolved(values: Iterable[Const]) -> bool:
    return any(value is UNRESOLVED for value in values)


def _is_class(found: Definition | None) -> TypeGuard[Definition]:
    return found is not None and isinstance(found.node, ast.ClassDef)


class Receiver(NamedTuple):
    """A class of the tree that a method is called on: the class itself or one of its instances."""

    cls: Definition
    instance: bool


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

    def in_module(self, module: Module) -> Self:
        """Read `module`'s names while the variables of the followed call still shadow them."""
        return replace(self, module=module)

    def bind(self, names: Iterable[str]) -> Self:
        """The variables `names` bound to values that are not known."""
        names = list(names)
        receivers = {name: found for name, found in self.receivers.items() if name not in names}
        return replace(
            self, env={**self.env, **dict.fromkeys(names, UNRESOLVED)}, receivers=receivers
        )

    def qualify(self, node: ast.expr) -> str | None:
        """The full name a reference stands for, such as `airflow.sdk.Variable.get` or `print`."""
        name = dotted(node)
        if name is None:
            return None
        head, _, rest = name.partition(".")
        if head in self.env:
            return None
        if head in self.module.defs:
            return f"{LOCAL_PREFIX}{name}"
        if head in self.module.imports:
            return ".".join(filter(None, (self.module.imports[head], rest)))
        return name if hasattr(builtins, head) else None

    def receiver(self, node: ast.expr) -> Receiver | None:
        """The class of the tree that `node` is or holds an instance of: `F`, `F()`, `f`, `self`."""
        if isinstance(node, ast.Name):
            if node.id in self.receivers:
                return self.receivers[node.id]
            if node.id in self.env:
                return None
            value = self.module.constants.get(node.id)
            if isinstance(value, ast.Call):
                return self._receiver_of(value)
        if isinstance(node, ast.Call):
            return self._receiver_of(node)
        cls = self.definition(self.qualify(node))
        return Receiver(cls, instance=False) if _is_class(cls) else None

    def _receiver_of(self, call: ast.Call) -> Receiver | None:
        """The instance that `F(...)` makes, when `F` is a class of the tree."""
        cls = self.definition(self.qualify(call.func))
        return Receiver(cls, instance=True) if _is_class(cls) else None

    def called_method(self, target: ast.Attribute) -> tuple[Method, Receiver] | None:
        """The method of a class of the tree that `receiver.name(...)` runs, and what it runs on."""
        receiver = self.receiver(target.value)
        method = self.method(receiver.cls, target.attr) if receiver is not None else None
        return (method, receiver) if method is not None and receiver is not None else None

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
        node = module.defs.get(name)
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

    def _reexported(self, module: Module, name: str) -> Definition | None:
        """`name` is imported into `module` from another file of the tree; follow it there."""
        located = self.locate(module.imports[name], module)
        if located is not None and located.attribute in located.module.defs:
            return Definition(located.module, located.module.defs[located.attribute])
        return None

    def const(self, node: ast.expr) -> Const:
        """The value of a literal, a constant name, a list, an f-string or a `+` of strings."""
        result: Const
        match node:
            case ast.Constant():
                result = node.value
            case ast.Name() if node.id in self.env:
                result = self.env[node.id]
            case ast.Name() if node.id in self.module.constants:
                result = self._module_constant(node.id)
            case ast.Name():
                result = self._imported_constant(node.id)
            case ast.Attribute():
                result = self._trigger_rule(node)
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

    def _imported_constant(self, name: str) -> Const:
        """A constant of another file of the tree, when it is a plain literal there."""
        if name not in self.module.imports:
            return UNRESOLVED
        located = self.locate(self.module.imports[name])
        if located is None or located.attribute not in located.module.constants:
            return UNRESOLVED
        value = located.module.constants[located.attribute]
        return value.value if isinstance(value, ast.Constant) else UNRESOLVED

    def _trigger_rule(self, node: ast.Attribute) -> Const:
        """`TriggerRule.ALL_DONE`, with or without `.value`, is "all_done"."""
        owner, _, member = (self.qualify(node) or "").removesuffix(".value").rpartition(".")
        rule = member.lower()
        if owner in rules.TRIGGER_RULE_CLASSES and rule in rules.TRIGGER_RULES:
            return rule
        return UNRESOLVED

    def dict_entries(self, node: ast.expr | None) -> Keywords | None:
        """The entries of a dict literal or `dict(...)` call, also through a name assigned once."""
        if isinstance(node, ast.Name):
            node = None if node.id in self.env else self.module.constants.get(node.id)
        if isinstance(node, ast.Call) and self.qualify(node.func) == "dict" and not node.args:
            if all(keyword.arg for keyword in node.keywords):
                return {keyword.arg: keyword.value for keyword in node.keywords}
            return None
        if isinstance(node, ast.Dict):
            return self._literal_entries(node)
        return None

    @staticmethod
    def _literal_entries(node: ast.Dict) -> Keywords | None:
        entries: Keywords = {}
        for key, value in zip(node.keys, node.values, strict=True):
            if not isinstance(key, ast.Constant):
                return None
            entries[key.value] = value
        return entries

    def keyword_arguments(self, call: ast.Call) -> KeywordArguments:
        """The keyword arguments of a call, with `**name` expanded when `name` is a dict literal."""
        by_name: Keywords = {}
        unreadable = False
        for keyword in call.keywords:
            if keyword.arg:
                by_name[keyword.arg] = keyword.value
                continue
            entries = self.dict_entries(keyword.value)
            if entries is None:
                unreadable = True
            else:
                by_name.update(entries)
        return KeywordArguments(by_name, unreadable)
