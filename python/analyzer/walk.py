"""The parse-time walk: reads a file the way Airflow's parser runs it, following calls into helpers.

Nothing is imported or executed. A DAG is found where the source builds one, and every finding is
recorded on the DAG being defined at that point, or on the file when there is none.
"""

import ast
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple

from . import rules
from .classify import (
    classify_call,
    classify_schedule,
    import_verdict,
    is_airflow,
    is_configured,
    is_from_unanalyzed_package,
    task_kind,
)
from .model import (
    UNKNOWN_DAG_ID,
    Dag,
    Feature,
    Features,
    FileResult,
    Orphan,
    Reason,
    Severity,
    TaskKind,
    empty_features,
    merge_features,
)
from .project import (
    Definition,
    FunctionNode,
    Module,
    Project,
    decorator_target,
    dotted,
    has_decorator,
    import_time_value,
    names_in,
    names_stored,
    parameter_names,
)
from .resolve import UNRESOLVED, Const, Keywords, Receiver, Scope, Unresolved

MAX_CALL_DEPTH = 25  # nested helper calls followed before the walk gives up
MAX_CALLS = 2000  # per file: nested helpers can otherwise expand exponentially
COMPREHENSIONS = (ast.ListComp, ast.SetComp, ast.GeneratorExp, ast.DictComp)

type Comprehension = ast.ListComp | ast.SetComp | ast.GeneratorExp | ast.DictComp


class Callee(NamedTuple):
    """What a call really calls, looking through `.partial(...)`, `.expand(...)` and the like."""

    target: ast.expr
    keywords: Keywords  # of the call and of the wrapped calls; the outer call wins
    mapped: bool  # `.expand(...)` or `.expand_kwargs(...)` was applied


def scan_file(project: Project, path: Path) -> FileResult:
    """Walk one file. Raises SyntaxError or ValueError if the file cannot be parsed."""
    return Walker(project, path).run()


def positional_names(function: FunctionNode) -> list[str]:
    return [arg.arg for arg in function.args.posonlyargs + function.args.args]


def bind_arguments(
    caller: Scope, own: Scope, function: FunctionNode, call: ast.Call, *, skip_first: bool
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
    bound.update(dict.fromkeys(names_stored(function), UNRESOLVED))
    return bound


def _defaults(own: Scope, function: FunctionNode) -> dict[str, Const]:
    arguments = function.args
    positional = positional_names(function)
    defaults = arguments.defaults
    values = {
        name: own.const(default)
        for name, default in zip(
            positional[len(positional) - len(defaults) :], defaults, strict=True
        )
    }
    for arg, default in zip(arguments.kwonlyargs, arguments.kw_defaults, strict=True):
        if default:
            values[arg.arg] = own.const(default)
    return values


def _given(
    caller: Scope, function: FunctionNode, call: ast.Call, skip_first: bool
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


def _first_parameter(function: FunctionNode, receiver: Receiver | None) -> Receiver | None:
    """What the first parameter of a method holds when called on `receiver`; None when unbound."""
    if receiver is None or has_decorator(function, "staticmethod"):
        return None
    if has_decorator(function, "classmethod"):
        return Receiver(receiver.cls, instance=False)
    return receiver if receiver.instance else None


class Walker:
    """Walks one entry file, and every module of the tree it imports, once.

    Findings go to the DAG at the top of `dag_stack`, or to the file when no DAG is being defined.
    """

    def __init__(self, project: Project, path: Path) -> None:
        self.entry = project.load(path)
        self.scope = Scope(project, self.entry, {})
        self.dags: list[Dag] = []
        self.dag_stack: list[Dag] = []  # DAGs being defined or entered; the last is the current one
        # Name -> DAG built under that name. The key is None for a target that is not a name.
        self.named_dags: dict[str | None, Dag] = {}
        self.file_reasons: set[Reason] = set()
        self.orphans: list[Orphan] = []
        self.call_stack: list[FunctionNode | ast.Lambda] = []  # helpers and lambdas being followed
        self.calls_followed = 0
        self.seen_modules: set[Path] = set()

    def run(self) -> FileResult:
        self._module_body(self.entry)
        self._settle()
        return FileResult(self.dags, self.file_reasons)

    # --- reporting and scope

    def reason(self, severity: Severity, message: str, line: int) -> None:
        reason = Reason(severity, message, self.scope.module.file, line)
        reasons = self.dag_stack[-1].reasons if self.dag_stack else self.file_reasons
        reasons.add(reason)

    @contextmanager
    def in_scope(self, scope: Scope) -> Iterator[None]:
        """Walk the body of the `with` in `scope`; the previous scope comes back afterwards."""
        saved, self.scope = self.scope, scope
        try:
            yield
        finally:
            self.scope = saved

    def read_keywords(self, call: ast.Call) -> Keywords:
        """The keyword arguments of `call`; reports every `**` that cannot be read."""
        arguments = self.scope.keyword_arguments(call)
        if arguments.unreadable:
            self.reason(
                Severity.UNKNOWN,
                "arguments passed through ** cannot be read statically",
                call.lineno,
            )
        return arguments.by_name

    def _settle(self) -> None:
        """Give file-level findings to every DAG, and tasks outside any DAG to all of them."""
        for dag in self.dags:
            dag.reasons |= self.file_reasons
        for orphan in self.orphans:
            for dag in self.dags:
                merge_features(dag.features, orphan.features)
                if len(self.dags) > 1:
                    message = "task is not tied to one DAG statically"
                    dag.reasons.add(Reason(Severity.UNKNOWN, message, orphan.file, orphan.line))

    # --- local modules and imports

    def _module_body(self, module: Module) -> None:
        if module.path in self.seen_modules:
            return
        self.seen_modules.add(module.path)
        with self.in_scope(self.scope.in_module(module)):
            for ref in module.import_refs:
                self._check_import(ref.name, ref.line)
            for ref in module.star_imports:
                message = f"star import from {ref.name or '.'} hides names"
                self.reason(Severity.UNKNOWN, message, ref.line)
            self.body(module.tree.body)

    def _check_import(self, name: str, line: int) -> None:
        verdict = import_verdict(name)
        if verdict is not None:
            self.reason(verdict.severity, verdict.message, line)
        elif not is_airflow(name):
            self._follow_import(name, line)

    def _follow_import(self, name: str, line: int) -> None:
        """Walk a module of the scanned tree, because importing it runs its top level."""
        try:
            located = self.scope.project.locate(name, self.scope.module)
        except (SyntaxError, ValueError) as error:
            self.reason(Severity.UNKNOWN, f"imports {name}, which does not parse: {error}", line)
            return
        if located is not None:
            self._module_body(located.module)

    # --- statements

    def body(self, statements: list[ast.stmt]) -> None:
        for node in statements:
            self.statement(node)

    def statement(self, node: ast.stmt) -> None:
        match node:
            case ast.FunctionDef() | ast.AsyncFunctionDef():
                pass  # a function runs where it is called, not where it is defined
            case ast.If() if (taken := import_time_value(node.test)) is not None:
                self.body(node.body if taken else node.orelse)
            case ast.With() | ast.AsyncWith():
                self._with(node)
            case ast.For() | ast.AsyncFor():
                self._for(node)
            case _:
                if not self._record_assigned_dag(node):
                    self._walk_children(node)

    def _walk_children(self, node: ast.stmt) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.stmt):
                self.statement(child)
            elif isinstance(child, ast.ExceptHandler | ast.match_case):
                self.body(child.body)
            elif isinstance(child, ast.expr) and not isinstance(node, ast.ClassDef):
                self.expression(child)

    def _record_assigned_dag(self, node: ast.stmt) -> bool:
        """`name = DAG(...)`: build the DAG and remember its name. False for other statements."""
        match node:
            case ast.Assign(value=ast.Call() as value):
                targets = node.targets
            case ast.AnnAssign(value=ast.Call() as value):
                targets = [node.target]
            case _:
                return False
        dag = self._dag_call(value)
        if dag is None:
            return False
        for target in targets:
            self.named_dags[dotted(target)] = dag
        return True

    def _for(self, node: ast.For | ast.AsyncFor) -> None:
        self.expression(node.iter)
        with self.in_scope(self.scope.bind(names_in(node.target))):
            self.body(node.body + node.orelse)

    def _with(self, node: ast.With | ast.AsyncWith) -> None:
        entered = 0
        for item in node.items:
            dag = self._context_dag(item.context_expr)
            if dag is None:
                self.expression(item.context_expr)
                continue
            if item.optional_vars is not None:
                self.named_dags[dotted(item.optional_vars)] = dag
            self.dag_stack.append(dag)
            entered += 1
        self.body(node.body)
        del self.dag_stack[len(self.dag_stack) - entered :]

    def _context_dag(self, context: ast.expr) -> Dag | None:
        """The DAG a `with` item opens: `DAG(...)` or a name that holds one."""
        if isinstance(context, ast.Call):
            return self._dag_call(context)
        return self.named_dags.get(dotted(context))

    # --- expressions

    def expression(self, node: ast.expr) -> None:
        if isinstance(node, ast.Constant):
            return
        if isinstance(node, ast.Lambda):
            # The defaults are evaluated here. The body runs when the lambda is called: see
            # `_run_lambda`.
            for default in [*node.args.defaults, *filter(None, node.args.kw_defaults)]:
                self.expression(default)
        elif isinstance(node, ast.Call):
            self.call(node)
        elif isinstance(node, COMPREHENSIONS):
            self._generators(node, node.generators)
        else:
            if isinstance(node, ast.Attribute) and self.scope.qualify(node) == "os.environ":
                self.reason(
                    Severity.NEEDS_INPUTS,
                    "reads an environment variable while the file is parsed",
                    node.lineno,
                )
            for child in ast.iter_child_nodes(node):
                if isinstance(child, ast.expr):
                    self.expression(child)

    def _run_lambda(self, node: ast.Lambda) -> None:
        """Walk the body of a lambda that is called while the file is parsed."""
        if not self._may_follow(node, "a lambda", node.lineno):
            return
        self.call_stack.append(node)
        with self.in_scope(self.scope.bind(parameter_names(node))):
            self.expression(node.body)
        self.call_stack.pop()

    def _may_follow(self, callee: FunctionNode | ast.Lambda, name: str, line: int) -> bool:
        """Counts one more followed call, or says why it is not followed."""
        if any(active is callee for active in self.call_stack):
            self.reason(Severity.UNKNOWN, f"{name} calls itself", line)
            return False
        if len(self.call_stack) >= MAX_CALL_DEPTH or self.calls_followed >= MAX_CALLS:
            self.reason(Severity.UNKNOWN, "too many nested calls to follow", line)
            return False
        self.calls_followed += 1
        return True

    def _generators(self, node: Comprehension, generators: list[ast.comprehension]) -> None:
        """Walk a comprehension; each generator's targets are unknown from its conditions on."""
        if not generators:
            parts = (node.key, node.value) if isinstance(node, ast.DictComp) else (node.elt,)
            for part in parts:
                self.expression(part)
            return
        first, *rest = generators
        self.expression(first.iter)
        with self.in_scope(self.scope.bind(names_in(first.target))):
            for test in first.ifs:
                self.expression(test)
            self._generators(node, rest)

    # --- calls

    def call(self, node: ast.Call) -> None:
        callee = self._peel(node)
        name = self.scope.qualify(callee.target)
        if self._dag_call(node) is not None:
            return
        kind = task_kind(self.scope, name)
        if kind is not None:
            self._task(node, name, kind, callee)
        else:
            if callee.mapped:
                message = "uses a mapped task group, which the prototype does not have"
                self.reason(Severity.UNKNOWN, message, node.lineno)
            self._plain_call(node, callee, name)
        runs_lambdas = kind is None and self._may_run_lambdas(callee, name)
        for argument in [*node.args, *callee.keywords.values()]:
            value = argument.value if isinstance(argument, ast.Starred) else argument
            self.expression(value)
            lambda_argument = self.scope.lambda_of(value)
            if runs_lambdas and lambda_argument is not None:
                self._run_lambda(lambda_argument)

    def _may_run_lambdas(self, callee: Callee, name: str | None) -> bool:
        """Whether the call may run the lambdas it is given while the file is parsed.

        Airflow only keeps them for the task, and a helper of the tree is walked where it uses them.
        """
        target = callee.target
        if (name or "").startswith("airflow.") or self.scope.definition(name) is not None:
            return False
        return not (isinstance(target, ast.Attribute) and self.scope.called_method(target))

    def _peel(self, node: ast.Call) -> Callee:
        """Look through `Operator.partial(...).expand(...)` and `task.override(...)(...)`."""
        keywords = self.read_keywords(node)
        target = node.func
        mapped = False
        while True:
            if isinstance(target, ast.Attribute) and target.attr in rules.CHAIN_METHODS:
                mapped |= target.attr in rules.MAPPING_METHODS
                target = target.value
            elif (
                isinstance(target, ast.Call)
                and isinstance(target.func, ast.Attribute)
                and target.func.attr in rules.CHAIN_METHODS
            ):
                keywords = {**self.read_keywords(target), **keywords}
                target = target.func
            else:
                return Callee(target, keywords, mapped)

    def _plain_call(self, node: ast.Call, callee: Callee, name: str | None) -> None:
        """A call that does not create a task."""
        target = callee.target
        if (
            isinstance(target, ast.Attribute)
            and target.attr == "loop"
            and callee.keywords.keys() & rules.TASK_LOOP_ARGUMENTS
        ):
            message = "uses task loops, which no design decision covers yet"
            self.reason(Severity.UNKNOWN, message, node.lineno)
        elif isinstance(target, ast.Call):
            self.expression(target)
            if not (self.scope.qualify(target.func) or "").startswith("airflow."):
                self.reason(Severity.UNKNOWN, "calls the result of another call", node.lineno)
        elif isinstance(target, ast.Lambda | ast.Name) and (
            lambda_ := self.scope.lambda_of(target)
        ):
            if lambda_ is target:
                self.expression(target)
            self._run_lambda(lambda_)
        elif isinstance(target, ast.Attribute) and (called := self.scope.called_method(target)):
            self.expression(target.value)
            method, receiver = called
            self._enter(method.module, method.node, node, receiver)
        elif name is None:
            # Only the method name or the called name is known. The receiver is walked here, not
            # in a helper: that way a long chain of calls does not hit the recursion limit sooner.
            if isinstance(target, ast.Attribute):
                self.expression(target.value)
                self._input_method(node, target.attr)
            elif isinstance(target, ast.Name):
                message = f"calls {target.id}, which cannot be resolved statically"
                self.reason(Severity.UNKNOWN, message, node.lineno)
        else:
            self._named_call(node, name)

    def _input_method(self, node: ast.Call, method: str) -> None:
        source = rules.INPUT_METHODS.get(method)
        if source:
            message = f"reads a {source} (.{method}) while the file is parsed"
            self.reason(Severity.NEEDS_INPUTS, message, node.lineno)

    def _named_call(self, node: ast.Call, name: str) -> None:
        verdict = classify_call(name, len(node.args) + len(node.keywords))
        if verdict is not None:
            self.reason(verdict.severity, verdict.message, node.lineno)
            return
        found = self.scope.definition(name)
        if found is not None:
            self._follow(found, node)
        elif is_from_unanalyzed_package(name):
            message = f"calls {name} from a package that was not analyzed"
            self.reason(Severity.UNKNOWN, message, node.lineno)

    def _follow(self, found: Definition, node: ast.Call) -> None:
        """Walk into a function or class of the scanned tree that the call runs."""
        module, definition = found
        if isinstance(definition, ast.ClassDef):
            self._construct(found, node)
            return
        own = self._module_scope(module)
        decorator = next(
            (
                decorator
                for decorator in definition.decorator_list
                if own.qualify(decorator_target(decorator)) in rules.DAG_DECORATORS
            ),
            None,
        )
        if decorator is None:
            self._enter(module, definition, node)
            return
        # Calling a `@dag` function builds the DAG; its arguments are read where it is defined.
        with self.in_scope(own):
            call = decorator if isinstance(decorator, ast.Call) else None
            dag = self._new_dag(definition.lineno, call, default_id=definition.name)
        self.dag_stack.append(dag)
        self._enter(module, definition, node)
        self.dag_stack.pop()

    def _module_scope(self, module: Module) -> Scope:
        """A scope that reads only `module`'s own names, without the variables of the caller."""
        return Scope(self.scope.project, module, {})

    def _construct(self, cls: Definition, call: ast.Call) -> None:
        """`Class(...)` runs the `__init__` the class has or inherits."""
        init = self.scope.method(cls, "__init__")
        if init is not None:
            self._enter(init.module, init.node, call, Receiver(cls, instance=True))

    def _enter(
        self,
        module: Module,
        function: FunctionNode,
        call: ast.Call,
        receiver: Receiver | None = None,
    ) -> None:
        """Follow a call into a function of the scanned tree, binding constant arguments.

        `receiver` is the class or instance a method is called on; the first parameter of the
        method holds it, except for a static method and for an instance method called on a class.
        """
        if not self._may_follow(function, function.name, call.lineno):
            return
        first = _first_parameter(function, receiver)
        receivers = {positional_names(function)[0]: first} if first else {}
        own = self._module_scope(module)
        env = bind_arguments(self.scope, own, function, call, skip_first=first is not None)
        inside = Scope(own.project, module, env, receivers)
        self.call_stack.append(function)
        with self.in_scope(inside):
            self.body(function.body)
        self.call_stack.pop()

    # --- tasks

    def _task(self, node: ast.Call, name: str | None, kind: TaskKind, callee: Callee) -> None:
        found = self.scope.definition(name)
        keywords = callee.keywords
        if kind.is_decorated and found is not None and not isinstance(found.node, ast.ClassDef):
            # The arguments of the decorators apply to every call of the function.
            for decorator in found.node.decorator_list:
                if isinstance(decorator, ast.Call):
                    keywords = {**self.read_keywords(decorator), **keywords}
        features = empty_features()
        features[Feature.OPERATORS][kind.label] += 1
        if kind.is_sensor:
            features[Feature.SENSORS][kind.label] += 1
        if callee.mapped:
            features[Feature.MAPPED_TASKS][kind.label] += 1
        self._task_features(keywords, features, node.lineno)
        owner = self._owner_dag(keywords)
        if owner is not None:
            merge_features(owner.features, features)
        else:
            self.orphans.append(Orphan(features, self.scope.module.file, node.lineno))
        if not kind.trusted:
            message = f"{kind.label} comes from code that was not analyzed"
            self.reason(Severity.UNKNOWN, message, node.lineno)
        elif found is not None and isinstance(found.node, ast.ClassDef):
            self._construct(found, node)

    def _owner_dag(self, keywords: Keywords) -> Dag | None:
        """The DAG a task belongs to: the one given as `dag=`, else the one being defined."""
        if "dag" in keywords:
            named = self.named_dags.get(dotted(keywords["dag"]))
            if named is not None:
                return named
        return self.dag_stack[-1] if self.dag_stack else None

    def _task_features(self, keywords: Keywords, features: Features, line: int) -> None:
        for key, feature in (("trigger_rule", Feature.TRIGGER_RULES), ("pool", Feature.POOLS)):
            if key not in keywords:
                continue
            setting = _accepted_setting(key, self.scope.const(keywords[key]))
            features[feature][setting if setting is not None else "unknown"] += 1
            if setting is None:
                self.reason(Severity.UNKNOWN, f"{key} cannot be determined statically", line)
        self._callbacks(keywords, features)
        self._unbuilt(rules.UNBUILT_TASK_ARGUMENTS, keywords, line)

    def _callbacks(self, keywords: Keywords, features: Features) -> None:
        for key in rules.CALLBACKS:
            if is_configured(self.scope, keywords.get(key)):
                features[Feature.CALLBACKS][key] += 1

    def _unbuilt(self, arguments: tuple[str, ...], keywords: Keywords, line: int) -> None:
        for key in arguments:
            limit = key in rules.LIMIT_ARGUMENTS
            if is_configured(self.scope, keywords.get(key), zero_is_a_limit=limit):
                message = f"uses {key}, which the prototype does not have"
                self.reason(Severity.UNKNOWN, message, line)

    # --- DAGs

    def _dag_call(self, node: ast.Call) -> Dag | None:
        if self.scope.qualify(node.func) not in rules.DAG_CLASSES:
            return None
        return self._new_dag(node.lineno, node)

    def _new_dag(
        self, line: int, call: ast.Call | None, default_id: str | Unresolved = UNRESOLVED
    ) -> Dag:
        """Record a DAG built by `DAG(...)`, or by `@dag` (then `call` holds its arguments)."""
        keywords = self.read_keywords(call) if call is not None else {}
        id_node = self._dag_id_node(call, keywords)
        dag_id = self.scope.const(id_node) if id_node is not None else default_id
        dag = Dag(
            dag_id if isinstance(dag_id, str) else UNKNOWN_DAG_ID,
            self.scope.module.file,
            line,
            self.entry.file,
        )
        self.dags.append(dag)
        self.dag_stack.append(dag)
        if not isinstance(dag_id, str):
            message = "dag_id is computed, so the number of DAGs is not known"
            self.reason(Severity.UNKNOWN, message, line)
        self._dag_arguments(dag, keywords, line)
        for value in [*(call.args if call is not None else []), *keywords.values()]:
            self.expression(value)
        self.dag_stack.pop()
        return dag

    @staticmethod
    def _dag_id_node(call: ast.Call | None, keywords: Keywords) -> ast.expr | None:
        if "dag_id" in keywords:
            return keywords["dag_id"]
        return call.args[0] if call is not None and call.args else None

    def _dag_arguments(self, dag: Dag, keywords: Keywords, line: int) -> None:
        for name in rules.REMOVED_DAG_ARGUMENTS:
            if name in keywords:
                self.reason(Severity.MANUAL, f"`{name}` was removed in Airflow 3", line)
        schedule = classify_schedule(self.scope, keywords.get("schedule"))
        dag.features[Feature.TIMETABLES][schedule.label] += 1
        if schedule.problem:
            self.reason(Severity.UNKNOWN, schedule.problem, line)
        default_args = keywords.get("default_args")
        entries = self.scope.dict_entries(default_args)
        self._task_features(entries or {}, dag.features, line)
        if default_args is not None and entries is None:
            self.reason(Severity.UNKNOWN, "default_args cannot be read statically", line)
        self._callbacks(keywords, dag.features)
        self._unbuilt(rules.UNBUILT_DAG_ARGUMENTS, keywords, line)


def _accepted_setting(key: str, value: Const) -> str | None:
    """`value` when it is a usable setting: a string for a pool, a known rule for a trigger rule."""
    if isinstance(value, str) and (key == "pool" or value in rules.TRIGGER_RULES):
        return value
    return None
