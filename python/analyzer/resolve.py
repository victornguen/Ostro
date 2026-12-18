"""Name and constant resolution: what a name refers to and what an expression evaluates to."""

import ast
import builtins
import enum
from collections.abc import Hashable, Iterable
from dataclasses import dataclass, replace
from types import EllipsisType
from typing import NamedTuple, Self

from . import rules
from .project import Definition, Located, Module, Project, dotted

LOCAL_PREFIX = "<local>."  # marks a qualified name that is defined in the file being read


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


@dataclass(frozen=True)
class Scope:
    """Where names are looked up: the module being read, and the variables of the calls followed.

    A scope is never changed; `in_module` and `bind` return the scope to use instead.
    """

    project: Project
    module: Module
    # Variables shadow the module's names; UNRESOLVED when the value is not known.
    env: dict[str, Const]

    def in_module(self, module: Module) -> Self:
        """Read `module`'s names while the variables of the followed call still shadow them."""
        return replace(self, module=module)

    def bind(self, names: Iterable[str]) -> Self:
        """The variables `names` bound to values that are not known."""
        return replace(self, env={**self.env, **dict.fromkeys(names, UNRESOLVED)})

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
                result = self.const(self.module.constants[node.id])
            case ast.Name():
                result = self._imported_constant(node.id)
            case ast.Attribute():
                result = self._trigger_rule(node)
            case ast.List() | ast.Tuple():
                items = [self.const(item) for item in node.elts]
                result = UNRESOLVED if _any_unresolved(items) else items
            case ast.JoinedStr():
                parts = [
                    self.const(part.value if isinstance(part, ast.FormattedValue) else part)
                    for part in node.values
                ]
                result = UNRESOLVED if _any_unresolved(parts) else "".join(map(str, parts))
            case ast.BinOp(op=ast.Add()):
                result = self._concatenate(self.const(node.left), self.const(node.right))
            case _:
                result = UNRESOLVED
        return result

    @staticmethod
    def _concatenate(left: Const, right: Const) -> Const:
        if isinstance(left, str) and isinstance(right, str):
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
        """`TriggerRule.ALL_DONE` is "all_done"."""
        name = self.qualify(node) or ""
        rule = name.rpartition("TriggerRule.")[2].lower()
        if "TriggerRule." in name and rule in rules.TRIGGER_RULES:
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
