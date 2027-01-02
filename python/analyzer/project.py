"""Python files read into modules, and the small AST helpers everything else uses."""

import ast
import warnings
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


def nodes_of(scope: ast.AST) -> Iterator[ast.AST]:
    """The nodes that run with a module, function or class, without the functions inside it."""
    pending: list[ast.AST] = [scope]
    while pending:
        node = pending.pop()
        yield node
        if node is scope or not isinstance(node, DefinitionNode | ast.Lambda):
            pending.extend(reversed(list(ast.iter_child_nodes(node))))


def stored_in(scope: ast.AST) -> list[str]:
    """The names a module or function assigns itself."""
    return [
        node.id
        for node in nodes_of(scope)
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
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
        self.hints = self._only_in_annotations()  # imported names that only say a type
        # What `resolve.Scope.const` found each constant to be, so that it is read once.
        self.constant_values: dict[str, object] = {}
        self.changed: set[str] = set()  # dicts that a function was given and that it changes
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

    def _only_in_annotations(self) -> frozenset[str]:
        """Names used in annotations and nowhere else: importing them gives the code nothing."""
        hinted: set[str] = set()
        hints: set[ast.AST] = set()
        for node in ast.walk(self.tree):
            for hint in (getattr(node, "annotation", None), getattr(node, "returns", None)):
                if isinstance(hint, ast.expr):
                    hinted.update(names_in(hint))
                    hints.update(ast.walk(hint))
        used = {n.id for n in ast.walk(self.tree) if isinstance(n, ast.Name) and n not in hints}
        return frozenset(hinted - used)

    def _collect_constants(self) -> None:
        """Module-level `NAME = value`, for names that the module assigns once."""
        stores = Counter(stored_in(self.tree))
        for node in ast.walk(self.tree):
            if isinstance(node, ast.Global):  # a function assigns these too
                stores.update(node.names * 2)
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
        # What was looked for on the disk: names by the file that imports them, and heads of names.
        self.located: dict[tuple[str, Path], tuple[Path, str] | None] = {}
        self.holds: dict[tuple[Path, str], bool] = {}
        self.resolving: set[tuple[int, str]] = set()  # constants that are being looked up

    def load(self, path: Path) -> Module:
        if path not in self.modules:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")  # a warning prints the line that it is about
                tree = ast.parse(path.read_bytes(), filename=str(path))
            self.modules[path] = Module(path, self.root, tree)
        return self.modules[path]

    def locate(self, name: str, importer: Module) -> Located | None:
        """The module in the scanned tree that `name` points into, or None when it is not there."""
        key = (name, importer.path)
        if key not in self.located:
            self.located[key] = self._find(name.split("."), importer)
        found = self.located[key]
        return Located(self.load(found[0]), found[1]) if found else None

    def _find(self, parts: list[str], importer: Module) -> tuple[Path, str] | None:
        # Airflow puts `dags` and `plugins` on the path; the tree may be a folder above them.
        above = [p for p in importer.path.parents if p.is_relative_to(self.root)]
        for base in dict.fromkeys([self.root, *above, *(base / "plugins" for base in above)]):
            if not self._holds(base, parts[0]):
                continue
            for cut in range(len(parts), 0, -1):
                stem = base.joinpath(*parts[:cut])
                for candidate in (stem.with_suffix(".py"), stem / "__init__.py"):
                    if candidate.is_file() and candidate != importer.path:
                        return candidate, ".".join(parts[cut:])
        return None

    def _holds(self, base: Path, name: str) -> bool:
        """Whether a folder has a package or a module of that name."""
        key = (base, name)
        if key not in self.holds:
            self.holds[key] = (base / name).is_dir() or (base / f"{name}.py").is_file()
        return self.holds[key]
