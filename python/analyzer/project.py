"""Python files read into modules, and the small AST helpers everything else uses."""

import ast
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple

FunctionNode = ast.FunctionDef | ast.AsyncFunctionDef
DefinitionNode = FunctionNode | ast.ClassDef


def dotted(node: ast.AST | None) -> str | None:
    """`a.b.c` for a name or a chain of attributes on a name, else None."""
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        return ".".join([node.id, *reversed(parts)])
    return None


def names_in(node: ast.AST) -> list[str]:
    return [child.id for child in ast.walk(node) if isinstance(child, ast.Name)]


def names_stored(node: ast.AST) -> list[str]:
    return [
        child.id
        for child in ast.walk(node)
        if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Store)
    ]


def decorator_target(decorator: ast.expr) -> ast.expr:
    """The name a decorator refers to: `task` for both `@task` and `@task(pool="a")`."""
    return decorator.func if isinstance(decorator, ast.Call) else decorator


def parameter_names(function: FunctionNode | ast.Lambda) -> list[str]:
    """Every parameter, including `*args`, `**kwargs` and those of lambdas in the defaults."""
    return [arg.arg for arg in ast.walk(function.args) if isinstance(arg, ast.arg)]


def has_decorator(function: FunctionNode, name: str) -> bool:
    return any(dotted(decorator_target(decorator)) == name for decorator in function.decorator_list)


def import_time_value(test: ast.expr) -> bool | None:
    """What an `if` test is when Airflow imports the file, or None when that is not known.

    `TYPE_CHECKING` is false. The file is not the main script: `__name__ == "__main__"` is false
    and `__name__ != "__main__"` is true.
    """
    if (dotted(test) or "").split(".")[-1] == "TYPE_CHECKING":
        return False
    if (
        isinstance(test, ast.Compare)
        and len(test.ops) == 1
        and isinstance(test.ops[0], ast.Eq | ast.NotEq)
        and _is_main_check(test.left, test.comparators[0])
    ):
        return isinstance(test.ops[0], ast.NotEq)
    return None


def _is_main_check(left: ast.expr, right: ast.expr) -> bool:
    """Whether the two sides of a comparison are `__name__` and the string "__main__"."""
    return any(
        dotted(name) == "__name__" and isinstance(main, ast.Constant) and main.value == "__main__"
        for name, main in ((left, right), (right, left))
    )


def simple_assignment(node: ast.stmt) -> tuple[ast.expr, ast.expr] | None:
    """(target, value) of `target = value` or `target: type = value`, else None."""
    if isinstance(node, ast.Assign) and len(node.targets) == 1:
        return node.targets[0], node.value
    if isinstance(node, ast.AnnAssign) and node.value:
        return node.target, node.value
    return None


class ImportRef(NamedTuple):
    name: str
    line: int


class Module:
    """One parsed file: what it imports, every function and class it defines, and its constants."""

    def __init__(self, path: Path, root: Path, tree: ast.Module) -> None:
        self.path = path
        self.root = root
        self.tree = tree
        self.file = path.relative_to(root).as_posix()
        self.imports: dict[str, str] = {}  # name used in this file -> what it refers to
        self.import_refs: list[ImportRef] = []  # every imported name, qualified
        self.star_imports: list[ImportRef] = []
        self.defs: dict[
            str, DefinitionNode
        ] = {}  # at any depth; the last definition of a name wins
        self.constants: dict[str, ast.expr] = {}
        # What `resolve.Scope.const` found each constant to be, so that it is read once.
        self.constant_values: dict[str, object] = {}
        for statement in tree.body:
            for node in self._runtime_nodes(statement):
                self._collect(node)
        self._collect_constants()

    def _runtime_nodes(self, node: ast.AST) -> Iterator[ast.AST]:
        """The node and everything below it that runs when the file is imported."""
        if isinstance(node, ast.If) and (taken := import_time_value(node.test)) is not None:
            for statement in node.body if taken else node.orelse:
                yield from self._runtime_nodes(statement)
            return
        yield node
        for child in ast.iter_child_nodes(node):
            yield from self._runtime_nodes(child)

    def _collect(self, node: ast.AST) -> None:
        match node:
            case ast.Import():
                self._add_import(node)
            case ast.ImportFrom():
                self._add_import_from(node)
            case ast.FunctionDef() | ast.AsyncFunctionDef() | ast.ClassDef():
                self.defs[node.name] = node

    def _add_import(self, node: ast.Import) -> None:
        for alias in node.names:
            self.import_refs.append(ImportRef(alias.name, node.lineno))
            name = alias.asname or alias.name.split(".")[0]
            self.imports[name] = alias.name if alias.asname else name

    def _add_import_from(self, node: ast.ImportFrom) -> None:
        base = self._absolute(node)
        for alias in node.names:
            if alias.name == "*":
                self.star_imports.append(ImportRef(base, node.lineno))
                continue
            qualified = f"{base}.{alias.name}"
            self.import_refs.append(ImportRef(qualified, node.lineno))
            self.imports[alias.asname or alias.name] = qualified

    def _absolute(self, node: ast.ImportFrom) -> str:
        if not node.level:
            return node.module or ""
        package = list(self.path.relative_to(self.root).parent.parts)
        package = package[: len(package) - node.level + 1]
        return ".".join([*package, *([node.module] if node.module else [])])

    def _collect_constants(self) -> None:
        """Module-level `NAME = value`, for names that are assigned nowhere else in the file."""
        stores = Counter(names_stored(self.tree))
        for statement in self.tree.body:
            assignment = simple_assignment(statement)
            if assignment is None:
                continue
            target, value = assignment
            if isinstance(target, ast.Name) and stores[target.id] == 1:
                self.constants[target.id] = value


class Definition(NamedTuple):
    """A function or class together with the module it is defined in."""

    module: Module
    node: DefinitionNode


class Method(NamedTuple):
    """A function in the body of a class, with the module of that class."""

    module: Module
    node: FunctionNode


class Located(NamedTuple):
    """`a.b.C` found as the module a/b.py plus the name `C` inside it."""

    module: Module
    attribute: str


class Project:
    """Parses each local file once and resolves imports that point back into the scanned tree."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.modules: dict[Path, Module] = {}

    def load(self, path: Path) -> Module:
        if path not in self.modules:
            tree = ast.parse(path.read_bytes(), filename=str(path))
            self.modules[path] = Module(path, self.root, tree)
        return self.modules[path]

    def locate(self, name: str, importer: Module) -> Located | None:
        """The module in the scanned tree that `name` points into, or None when it is not there."""
        parts = name.split(".")
        for base in dict.fromkeys((self.root, importer.path.parent)):
            for cut in range(len(parts), 0, -1):
                stem = base.joinpath(*parts[:cut])
                for candidate in (stem.with_suffix(".py"), stem / "__init__.py"):
                    if candidate.is_file() and candidate != importer.path:
                        return Located(self.load(candidate), ".".join(parts[cut:]))
        return None
