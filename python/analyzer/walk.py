"""The parse-time walk: reads a file the way Airflow's parser runs it, following calls into helpers.

Nothing is imported or executed. A DAG is found where the source builds one, and every finding is
recorded on the DAG being defined at that point, or on the file when there is none.
"""

import ast
import builtins
from collections import Counter
from collections.abc import Hashable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import NamedTuple

from . import rules
from .classify import (
    Schedule,
    airflow_classes,
    classify_call,
    classify_schedule,
    import_verdict,
    inherits,
    is_airflow,
    is_configured,
    is_from_unanalyzed_package,
    makes_tasks,
    matches,
    provider_of,
    takes_a_connection,
    task_kind,
)
from .inherit import Given, Handed, hand_on, is_none, take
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
    Use,
    empty_features,
    is_branch,
    merge_features,
    support,
)
from .project import (
    Definition,
    FunctionNode,
    Module,
    Project,
    decorator_target,
    dotted,
    import_time_value,
    names_in,
    names_stored,
    parameter_names,
)
from .reads import (
    PULL_OF,
    Target,
    call_uses,
    class_uses,
    connection_arguments,
    connection_uses,
    task_code_uses,
    template_uses,
)
from .resolve import (
    LOCAL_PREFIX,
    UNRESOLVED,
    WRAPPERS,
    Behind,
    Const,
    Entry,
    Keywords,
    Receiver,
    Scope,
    Unresolved,
    defined_in,
    first_parameter,
    given_entries,
    positional_names,
)

MAX_CALL_DEPTH = 25  # nested helper calls followed before the walk gives up
UNREAD_SPREAD = "arguments passed through ** cannot be read statically"
MAX_CALLS = 2000  # below one call of a file: nested helpers can otherwise expand exponentially
COMPREHENSIONS = (ast.ListComp, ast.SetComp, ast.GeneratorExp, ast.DictComp)

# Methods that so many things have that the name says nothing about what it is called on.
COMMON_METHODS = frozenset(name for kind in (dict, list, set, str) for name in dir(kind))

TASK_SETTINGS = frozenset(
    {"pool", "trigger_rule", "deferrable", *rules.CALLBACKS, *rules.UNBUILT_TASK_ARGUMENTS}
)
TASK_GROUP = "airflow.sdk.TaskGroup"

type Comprehension = ast.ListComp | ast.SetComp | ast.GeneratorExp | ast.DictComp


class Callee(NamedTuple):
    """What a call really calls, looking through `.partial(...)`, `.expand(...)` and the like."""

    target: ast.expr
    keywords: Keywords  # of the call and of the wrapped calls; the outer call wins
    mapped: bool  # `.expand(...)` or `.expand_kwargs(...)` was applied
    arrived: dict[str, Entry]  # through the `**kwargs` of the function that makes the call


def scan_file(project: Project, path: Path) -> FileResult:
    """Walk one file. Raises SyntaxError or ValueError if the file cannot be parsed."""
    return Walker(project, path).run()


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
        self.file_uses: set[Use] = set()  # counted outside any DAG, for every DAG of the file
        # Name -> True when it holds what a task returns, False when it holds an operator.
        self.handles: dict[str, bool] = {}
        # Name -> the value assigned to it, for the text that templates are read from.
        self.texts: dict[str, ast.expr | None] = {}
        self.task_code: dict[ast.AST, set[Use]] = {}  # what each function run in a task reads
        self.orphans: list[Orphan] = []
        self.default_args: dict[int, dict[str, Entry]] = {}  # by the `id` of the DAG
        # Of the classes of the tree that were made, as `inherit.Handed` says.
        self.read_inits: set[ast.AST] = set()
        self.answered_calls: set[ast.Call] = set()
        self.above: dict[ast.Call, tuple[Module, ast.FunctionDef, ast.Call]] = {}
        self.carried: set[ast.AST] = set()  # arguments of calls that hold what a task returns
        self.call_stack: list[FunctionNode | ast.Lambda] = []  # helpers and lambdas being followed
        self.made: dict[ast.Call, Dag | None] = {}  # the DAG that a call gave when it was walked
        self.returned: Dag | None = None  # the DAG that the function being followed gives back
        self.calls_followed = 0
        self.seen_modules: set[Path] = set()

    def run(self) -> FileResult:
        self._module_body(self.entry)
        self._settle()
        return FileResult(self.dags, self.file_reasons, bool(self.orphans), self.seen_modules)

    # --- reporting and scope

    def reason(self, severity: Severity, message: str, line: int) -> None:
        reason = Reason(severity, message, self.scope.module.file, line)
        reasons = self.dag_stack[-1].reasons if self.dag_stack else self.file_reasons
        reasons.add(reason)

    def _outside(self, what: str, name: str, line: int) -> None:
        """Say that a DAG runs code which is not in the tree, by the package that has it."""
        message = f"{what} {name} from a package that was not analyzed"
        reason = Reason(Severity.UNKNOWN, message, self.scope.module.file, line, name)
        (self.dag_stack[-1].reasons if self.dag_stack else self.file_reasons).add(reason)

    def _record(self, uses: set[Use]) -> None:
        """Count `uses` for the DAG being defined, or for the file."""
        (self.dag_stack[-1].uses if self.dag_stack else self.file_uses).update(uses)

    def _use(self, feature: Feature, value: str, at: ast.expr) -> None:
        self._record({Use(feature, value, self.scope.module.file, at.lineno, at.col_offset)})

    @contextmanager
    def in_dag(self, dag: Dag | None) -> Iterator[None]:
        """Report what the body of the `with` finds to `dag`, when a task names its own."""
        if dag is not None:
            self.dag_stack.append(dag)
        yield
        if dag is not None:
            self.dag_stack.pop()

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
        spread = self.scope.spread
        answered = spread.name if spread and spread.silent else None
        if any(not (answered and dotted(node) == answered) for node in arguments.unread):
            self.reason(Severity.UNKNOWN, UNREAD_SPREAD, call.lineno)
        return arguments.by_name

    def _settle(self) -> None:
        """Give file-level findings to every DAG, and tasks outside any DAG to all of them."""
        for dag in self.dags:
            dag.reasons |= self.file_reasons
            dag.uses |= self.file_uses
        for orphan in self.orphans:
            for dag in self.dags:
                merge_features(dag.features, orphan.features)
                if len(self.dags) > 1:
                    message = "task is not tied to one DAG statically"
                    dag.reasons.add(Reason(Severity.UNKNOWN, message, orphan.file, orphan.line))
        for dag in self.dags:
            dag.uses = {_as_seen_by(use, dag.dag_id) for use in dag.uses}
            for use in dag.uses:
                dag.features[use.feature][use.value] += 1

    # --- local modules and imports

    def _module_body(self, module: Module) -> None:
        if module.path in self.seen_modules:
            return
        self.seen_modules.add(module.path)
        with self.in_scope(self.scope.in_module(module)):
            hinted = {module.imports[name] for name in module.hints if name in module.imports}
            for ref in module.import_refs:
                if ref.name not in hinted or not is_airflow(ref.name):
                    self._check_import(ref.name, ref.line)
            for ref in module.star_imports:
                message = f"star import from {ref.name or '.'} hides names"
                self.reason(Severity.UNKNOWN, message, ref.line)
            self.body(module.tree.body)

    def _check_import(self, name: str, line: int) -> None:
        # A provider counts when it is imported, also when no class of it is seen in use.
        if name.startswith("airflow.providers.") and (package := provider_of(name)):
            file = self.scope.module.file
            self._record({Use(Feature.PROVIDERS, package, file, line, 0)})
        if uncovered := matches(name, rules.UNCOVERED):
            file = self.scope.module.file
            self._record({Use(Feature.OTHER_FEATURES, uncovered, file, line, 0)})
        verdict = import_verdict(name)
        if verdict is not None:
            self.reason(verdict.severity, verdict.message, line)
        elif not is_airflow(name):
            self._follow_import(name, line)

    def _follow_import(self, name: str, line: int) -> None:
        """Walk a module of the scanned tree, because importing it runs its top level."""
        try:
            located = self.scope.project.locate(name, self.scope.module)
        except (SyntaxError, ValueError, RecursionError) as error:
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
                # A function runs where it is called, not where it is defined.
                self.scope.defs[node.name] = node
                if makes_tasks(node):
                    self._wrapped(node, self.scope)
            case ast.If() if (taken := import_time_value(node.test)) is not None:
                self.body(node.body if taken else node.orelse)
            case ast.With() | ast.AsyncWith():
                self._with(node)
            case ast.For() | ast.AsyncFor():
                self._for(node)
            case _:
                if isinstance(node, ast.ClassDef):
                    self.scope.defs[node.name] = node
                self._walk_children(node)
                self._track(node)

    def _walk_children(self, node: ast.stmt) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.stmt):
                self.statement(child)
            elif isinstance(child, ast.ExceptHandler | ast.match_case):
                self.body(child.body)
            elif isinstance(child, ast.expr) and not isinstance(node, ast.ClassDef):
                self.expression(child)

    def _dag_in(self, value: ast.expr | None) -> Dag | None:
        """The DAG that an expression, already walked, gives: a call that makes one or a name."""
        if isinstance(value, ast.Yield):
            value = value.value
        if isinstance(value, ast.Call):
            return self.made.get(value)
        return self.named_dags.get(dotted(value)) if value is not None else None

    def _track(self, node: ast.stmt) -> None:
        """Remember which names hold what a task returns, and which hold an operator."""
        if isinstance(node, ast.Return) or (
            isinstance(node, ast.Expr) and isinstance(node.value, ast.Yield)
        ):
            self.returned = self._dag_in(node.value) or self.returned
        if not isinstance(node, ast.Assign | ast.AnnAssign) or node.value is None:
            return
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        value = node.value
        for name in names_stored(node):
            # `try: from airflow... import Wait`, `except ImportError: Wait = ...`: two meanings.
            if name in self.scope.module.imports and not isinstance(value, ast.Constant):
                message = f"{name} is imported and also assigned"
                self.reason(Severity.UNKNOWN, message, node.lineno)
        if (dag := self._dag_in(value)) is not None:
            self.named_dags.update((dotted(target), dag) for target in targets)
        holds = self._holds_data(value)
        known = holds or self._made_by(value) == "operator"
        for target in targets:
            for name in names_stored(target):
                self.texts[name] = None if known else value
                if known:
                    self.handles[name] = holds
                else:
                    self.handles.pop(name, None)
            self._set_on_dag(target, value, node.lineno)
            # False in `handles` means the name holds an operator.
            # Under any other name it can be a task too: `for task in tasks: task.pool = ...`.
            if (
                isinstance(target, ast.Attribute)
                and isinstance(target.value, ast.Name)
                and target.value.id not in (*self.scope.receivers, *self.named_dags)
                and (self.handles.get(target.value.id) is False or target.attr in TASK_SETTINGS)
            ):
                self._set_later(target.attr, value, node.lineno)

    def _set_on_dag(self, target: ast.expr, value: ast.expr, line: int) -> None:
        """`dag.fail_fast = True` or `dag.default_args["pool"] = ...`, after the DAG is made."""
        key = target.slice if isinstance(target, ast.Subscript) else None
        owner = target.value if isinstance(target, ast.Subscript) else target
        if not isinstance(owner, ast.Attribute):
            return
        dag = self.named_dags.get(dotted(owner.value))
        if dag is None or (key is not None and owner.attr != "default_args"):
            return
        with self.in_dag(dag):
            if key is None and owner.attr not in rules.SCHEDULE_ARGUMENTS:
                self._dag_settings(dag, {owner.attr: Entry(value, self.scope)}, line)
            elif key is not None and isinstance(name := self.scope.const(key), str):
                self._for_every_task({name: Entry(value, self.scope)}, dag.features)
            else:
                self.reason(Severity.UNKNOWN, f"changes {owner.attr} after the DAG is made", line)

    def _set_later(self, setting: str, value: ast.expr, line: int) -> None:
        """`task.trigger_rule = ...`: a setting given to a task after it is made."""
        features = empty_features()
        self._task_features({setting: value}, features, line)
        self._record(template_uses(self.scope, value, self.texts))
        if self.dag_stack:
            merge_features(self.dag_stack[-1].features, features)
        elif any(features.values()):
            self.orphans.append(Orphan(features, self.scope.module.file, line))

    def _made_by(self, node: ast.expr) -> str | None:
        """What an expression creates by calling a task: its "data", or an "operator"."""
        if not isinstance(node, ast.Call):
            return None
        target = node.func
        while True:  # through .partial(), .override(), .expand(), .as_teardown()
            if isinstance(target, ast.Attribute) and target.attr in rules.CHAIN_METHODS:
                target = target.value
            elif (
                isinstance(target, ast.Call)
                and isinstance(target.func, ast.Attribute)
                and target.func.attr in rules.CHAIN_METHODS
            ):
                target = target.func
            else:
                break
        if isinstance(target, ast.Call):
            return self._made_by(target)
        name = self.scope.qualify(target)
        if name and name.rpartition(".")[2] == "XComArg":
            return "data"
        given = any(keyword.arg == "task_id" for keyword in node.keywords)
        kind = task_kind(self.scope, name, has_task_id=given)
        for value, scope, _ in [] if kind else self.scope.values(node)[0]:
            if isinstance(value, ast.Call):  # what a function of the tree returns
                given = any(keyword.arg == "task_id" for keyword in value.keywords)
                name = scope.qualify(value.func)
                kind = kind or task_kind(scope, name, has_task_id=given)
        if kind is None:
            return None
        return "data" if kind.is_decorated else "operator"

    def _holds_data(self, node: ast.AST) -> bool:
        """Whether a value holds what a task returns."""
        match node:
            case ast.Name():
                return self.handles.get(node.id) is True
            case ast.Attribute(value=ast.Name(id=name), attr="output"):
                return name in self.handles
            case ast.Attribute(value=owner, attr="output"):
                return self._made_by(owner) is not None
            case ast.Call(func=ast.Attribute(value=owner, attr="map" | "zip" | "concat")):
                return self._holds_data(owner)
            case ast.Call():
                return self._made_by(node) == "data"
        return any(self._holds_data(child) for child in ast.iter_child_nodes(node))

    def _for(self, node: ast.For | ast.AsyncFor) -> None:
        self.expression(node.iter)
        with self.in_scope(self.scope.bind(names_in(node.target))):
            self.body(node.body + node.orelse)

    def _with(self, node: ast.With | ast.AsyncWith) -> None:
        entered = 0
        for item in node.items:
            context = item.context_expr
            self.expression(context)
            dag = self._dag_in(context) or self._dag_of_manager(context)
            if dag is None:
                continue
            if item.optional_vars is not None:
                self.named_dags[dotted(item.optional_vars)] = dag
            self.dag_stack.append(dag)
            entered += 1
        self.body(node.body)
        del self.dag_stack[len(self.dag_stack) - entered :]

    def _dag_of_manager(self, context: ast.expr) -> Dag | None:
        """What the `__enter__` of a class of the tree gives, when it makes a DAG."""
        for receiver in self.scope.receivers_of(context)[0]:
            enter = self.scope.method(receiver.cls, "__enter__")
            if enter is not None:
                call = ast.copy_location(ast.Call(context, [], []), context)
                return self._enter(enter.module, enter.node, call, receiver)
        return None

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
        with self.in_scope(self.scope.inside(self.scope.module, node, home=self.scope)):
            self.expression(node.body)
        self.call_stack.pop()

    def _may_follow(self, callee: FunctionNode | ast.Lambda, name: str, line: int) -> bool:
        """Counts one more followed call, or says why it is not followed."""
        if any(active is callee for active in self.call_stack):
            self.reason(Severity.UNKNOWN, f"{name} calls itself", line)
            return False
        if not self.call_stack:
            self.calls_followed = 0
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
        if isinstance(node.func, ast.Attribute) and node.func.attr in rules.SETUP_METHODS:
            self._use(Feature.CONTROL_FLOW, rules.SETUP_METHODS[node.func.attr], node)
            for part in [node.func.value, *node.args, *[k.value for k in node.keywords]]:
                self.expression(part)
            return
        callee = self._peel(node)
        name = self.scope.qualify(callee.target)
        self.made[node] = self._dag_call(node)
        if self.made[node] is not None:
            return
        named_task = "task_id" in callee.keywords or "task_id" in callee.arrived
        kind = task_kind(self.scope, name, has_task_id=named_task)
        classes = self._classes_behind(callee, named_task) if kind is None else []
        if kind is not None:
            self._task(node, name, kind, callee)
        elif classes:
            for scope, one, found in classes:
                with self.in_scope(scope):
                    self._task(node, one, found, callee)
        else:
            self._other_call(node, callee, name, named_task)
        self._group_defaults(name, callee.keywords, callee.arrived)
        runs_lambdas = kind is None and self._may_run_lambdas(callee, name)
        for argument in [*node.args, *callee.keywords.values()]:
            value = argument.value if isinstance(argument, ast.Starred) else argument
            self.expression(value)
            lambda_argument = self.scope.lambda_of(value)
            if runs_lambdas and lambda_argument is not None:
                self._run_lambda(lambda_argument)
            elif runs_lambdas and name not in WRAPPERS:
                self._check_given(value)

    def _check_given(self, value: ast.expr) -> None:
        """A function that makes tasks, given to code outside the tree: `map(make, names)`."""
        value = self.scope.wrapped(value) or value
        behind = self.scope.values(value)[0] if isinstance(value, ast.Name | ast.Attribute) else []
        for one, scope, method in behind:
            found = method[0] if method else scope.definition(scope.qualify(one))
            if found is not None and makes_tasks(found.node):
                message = f"gives {found.node.name}, which makes tasks, to code that is not read"
                self.reason(Severity.UNKNOWN, message, value.lineno)

    def _classes_behind(
        self, callee: Callee, named_task: bool
    ) -> list[tuple[Scope, str | None, TaskKind]]:
        """The operators that a call can make whose class is kept in a dict or under a name."""
        if isinstance(callee.target, ast.Call) or self.scope.qualify(callee.target) is not None:
            return []
        behind, whole = self.scope.values(callee.target)
        found = []
        for value, scope, method in behind:
            name = scope.qualify(value) if method is None else None
            kind = task_kind(scope, name, has_task_id=named_task)
            # The arguments are read here, so a class has to have its name here too.
            if kind is None or (
                scope.module is not self.scope.module and (name or "").startswith(LOCAL_PREFIX)
            ):
                return []
            here = replace(self.scope, defs=scope.defs | self.scope.defs)
            found.append((here, name, kind))
        return found if whole else []

    def _other_call(
        self, node: ast.Call, callee: Callee, name: str | None, named_task: bool
    ) -> None:
        """A call that makes neither a DAG nor a task, as far as its name says."""
        if callee.mapped:
            self._mapped_group(node, name)
        if node not in self.answered_calls:  # what it passes on is counted where it arrives
            uses = call_uses(
                self.scope, node, callee.keywords, in_task=False, arrived=callee.arrived
            )
            self._record(uses)
        if node in self.above:  # `super().__init__` runs the base class of the tree
            module, init, run = self.above[node]
            self._enter(module, init, run, next(iter(self.scope.receivers.values()), None))
            return
        method = callee.target.attr if isinstance(callee.target, ast.Attribute) else None
        if named_task and method not in rules.METHODS_WITH_TASK_ID and not self._is_read(name):
            self.reason(Severity.UNKNOWN, "makes a task that is not known to be one", node.lineno)
        self._plain_call(node, callee, name)

    def _is_read(self, name: str | None) -> bool:
        """A call that is followed, or that is known not to make a task."""
        return name is not None and (
            self.scope.definition(name) is not None
            or is_airflow(name)
            or not is_from_unanalyzed_package(name)
        )

    def _loop(self, group: ast.expr, node: ast.Call) -> None:
        """A looped task group runs its tasks, and a task that decides whether to go on."""
        while isinstance(group, ast.Call) and isinstance(group.func, ast.Attribute):
            group = group.func.value  # through .override() and .partial()
        found = self.scope.definition(self.scope.qualify(group))
        if found is not None and not isinstance(found.node, ast.ClassDef):
            self._follow(found, node)
        for keyword in node.keywords:
            self._given_code(keyword.arg, keyword.value)

    def _mapped_group(self, node: ast.Call, name: str | None) -> None:
        """`.expand(...)` on something that is not a task: on a task group, if it can be read."""
        found = self.scope.definition(name)
        if found is not None and not isinstance(found.node, ast.ClassDef):
            own = self._module_scope(found.module)
            if any(
                own.qualify(decorator_target(decorator)) in rules.GROUP_DECORATORS
                for decorator in found.node.decorator_list
            ):
                self._use(Feature.MAPPED_TASKS, "@task_group", node)
                self._mapped(node)
                return
        message = "maps over something that is neither a task nor a task group that can be read"
        self.reason(Severity.UNKNOWN, message, node.lineno)

    def _mapped(self, node: ast.Call) -> None:
        """Count what an `.expand(...)` or `.expand_kwargs(...)` call maps over."""
        given = [*node.args, *[keyword.value for keyword in node.keywords]]
        if any(self._holds_data(value) for value in given):
            over = "a task's output"
        elif any(self._is_template(value) for value in given):
            over = "a value of the run"
        elif all(self._is_written(value) for value in given):
            over = "values in the file"
        else:
            over = "a computed value"
            message = "cannot tell whether the values it maps over are known before a run"
            self.reason(Severity.UNKNOWN, message, node.lineno)
        self._use(Feature.CONTROL_FLOW, f"mapped over {over}", node)

    def _is_template(self, value: ast.expr) -> bool:
        """Whether a run fills in the whole value, as in `.expand(x="{{ params.ids }}")`."""
        text = self.scope.const(value)
        return isinstance(text, str) and "{{" in text

    def _is_written(self, value: ast.expr) -> bool:
        """Whether a value is written out in the file, as a literal or a constant name."""
        if isinstance(value, ast.Name) and value.id not in self.scope.env:
            value = self.scope.module.constants.get(value.id, value)
        try:
            ast.literal_eval(value)
        except (ValueError, TypeError):
            return self.scope.const(value) is not UNRESOLVED
        return True

    def _may_run_lambdas(self, callee: Callee, name: str | None) -> bool:
        """Whether the call may run the lambdas it is given while the file is parsed.

        Airflow only keeps them for the task, and a helper of the tree is walked where it uses them.
        """
        target = callee.target
        if (name or "").startswith("airflow.") or self.scope.definition(name) is not None:
            return False
        return not (isinstance(target, ast.Attribute) and self.scope.called_methods(target))

    def _peel(self, node: ast.Call) -> Callee:
        """Look through `Operator.partial(...).expand(...)` and `task.override(...)(...)`."""
        keywords = self.read_keywords(node)
        arrived = self.scope.arrived(node)
        target = node.func
        mapped = False
        while True:
            if isinstance(target, ast.Attribute) and target.attr in rules.CHAIN_METHODS:
                mapped |= target.attr in rules.MAPPING_METHODS
                if target.attr in rules.SETUP_METHODS:
                    self._use(Feature.CONTROL_FLOW, rules.SETUP_METHODS[target.attr], target)
                target = target.value
            elif (
                isinstance(target, ast.Call)
                and isinstance(target.func, ast.Attribute)
                and target.func.attr in rules.CHAIN_METHODS
            ):
                keywords = {**self.read_keywords(target), **keywords}
                arrived = self.scope.arrived(target) | arrived
                if (method := target.func.attr) in rules.SETUP_METHODS:
                    self._use(Feature.CONTROL_FLOW, rules.SETUP_METHODS[method], target)
                target = target.func
            else:
                return Callee(target, keywords, mapped, arrived)

    def _plain_call(self, node: ast.Call, callee: Callee, name: str | None) -> None:
        """A call that does not create a task."""
        target = callee.target
        if (
            isinstance(target, ast.Attribute)
            and target.attr == "loop"
            and callee.keywords.keys() & rules.TASK_LOOP_ARGUMENTS
        ):
            message = "uses task loops, which the prototype does not have"
            self.reason(Severity.BLOCKED, message, node.lineno)
            self._use(Feature.OTHER_FEATURES, "task loops", node)
            self._loop(target.value, node)
        elif isinstance(target, ast.Call):
            self.expression(target)
            made = self.scope.qualify(target.func) or ""
            if not made.startswith("airflow.") or target.args:  # `task(function)()` makes a task
                self.reason(Severity.UNKNOWN, "calls the result of another call", node.lineno)
        elif isinstance(target, ast.Lambda):
            self.expression(target)
            self._run_lambda(target)
        elif name is not None and self.scope.definition(name) is not None:
            self._named_call(node, name)
        elif isinstance(target, ast.Attribute) and (called := self.scope.called_methods(target)):
            self.expression(target.value)
            for method, receiver in called:
                self.made[node] = self._enter(method.module, method.node, node, receiver)
        elif name is None or name.startswith(LOCAL_PREFIX):
            # Only the method name or the called name is known. The receiver is walked here, not
            # in a helper: that way a long chain of calls does not hit the recursion limit sooner.
            if isinstance(target, ast.Attribute):
                self.expression(target.value)
                self._input_method(node, target.attr)
                self._unknown_method(target, node.lineno)
            else:
                self._behind_name(node, target)
        else:
            self._named_call(node, name)

    def _unknown_method(self, target: ast.Attribute, line: int) -> None:
        """A method of something unknown, when a class of the tree has one of that name."""
        if self.scope.receivers_of(target.value)[1]:
            return
        modules = (self.scope.project.modules[path] for path in self.seen_modules)
        methods = (
            defined_in(cls).get(target.attr)
            for module in modules
            for cls in module.defs.values()
            if isinstance(cls, ast.ClassDef)
        )
        common = target.attr in COMMON_METHODS
        if any(method and (not common or makes_tasks(method)) for method in methods):
            self.reason(Severity.UNKNOWN, f"calls .{target.attr}() of what cannot be told", line)

    def _behind_name(self, node: ast.Call, target: ast.expr) -> None:
        """`name(...)` or `name[key](...)`: run every function it can be."""
        behind, whole = self.scope.values(target)
        whole = whole and bool(behind)
        for value, scope, method in behind:
            if method is not None:
                self._enter(method[0].module, method[0].node, node, method[1])
            elif isinstance(value, ast.Lambda):
                self._run_lambda(value)
            elif (wrapped := scope.wrapped(value)) and scope.function is self.scope.function:
                given = value.args[1:] + node.args if isinstance(value, ast.Call) else []
                also = value.keywords if isinstance(value, ast.Call) else []
                self.expression(
                    ast.copy_location(ast.Call(wrapped, given, [*also, *node.keywords]), node)
                )
            elif isinstance(value, ast.Name | ast.Attribute) and (
                found := scope.definition(scope.qualify(value))
            ):
                self.made[node] = self._follow(found, node, scope)
            else:
                whole = False
        if not whole:
            called = target.id if isinstance(target, ast.Name) else "something"
            message = f"calls {called}, which cannot be resolved statically"
            self.reason(Severity.UNKNOWN, message, node.lineno)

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
            self.made[node] = self._follow(found, node)
        elif is_from_unanalyzed_package(name):
            self._outside("calls", name, node.lineno)

    def _follow(self, found: Definition, node: ast.Call, where: Scope | None = None) -> Dag | None:
        """Walk into a function or class of the scanned tree that the call runs.

        Returns the DAG that the call gives.
        """
        module, definition = found
        if isinstance(definition, ast.ClassDef):
            handed = self._construct(found, node).arguments
            self._group_defaults(self.scope.qualify(node.func), {}, handed)
            return None
        home = (where or self.scope).home_of(definition)
        own = home or self._module_scope(module)
        for decorator in definition.decorator_list:
            name = own.qualify(decorator_target(decorator))
            call = decorator if isinstance(decorator, ast.Call) else None
            if name in rules.DAG_DECORATORS:
                # Calling a `@dag` function builds the DAG; its arguments are read where it is.
                with self.in_scope(own):
                    dag = self._new_dag(definition.lineno, call, default_id=definition.name)
                self.dag_stack.append(dag)
                self._enter(module, definition, node, home=home)
                self.dag_stack.pop()
                return dag
            if name in rules.GROUP_DECORATORS and call is not None:
                with self.in_scope(own):
                    self._group_defaults(TASK_GROUP, self.read_keywords(call), {})
        self._wrapped(definition, own)
        return self._enter(module, definition, node, home=home)

    def _wrapped(self, function: FunctionNode, own: Scope, *, in_task: bool = False) -> None:
        """A decorator that is not known may do anything with the function, or call it later.

        One of the tree can be read for what it does in a task, not for what it does here.
        """
        with self.in_scope(own):
            for decorator in function.decorator_list:
                name = own.qualify(decorator_target(decorator))
                read = name is not None and own.definition(name) is not None
                if name is None or (read and not in_task):
                    message = f"{function.name} has a decorator that cannot be followed"
                    self.reason(Severity.UNKNOWN, message, decorator.lineno)
                elif not read and is_from_unanalyzed_package(name):
                    self._outside("has the decorator", name, decorator.lineno)

    def _module_scope(self, module: Module) -> Scope:
        """A scope that reads only `module`'s own names, without the variables of the caller."""
        return Scope(self.scope.project, module, {})

    def _construct(
        self,
        cls: Definition,
        call: ast.Call,
        given: Given | None = None,
        defaults: Mapping[str, Entry] | None = None,
    ) -> Handed:
        """`Class(...)` runs the `__init__` the class has or inherits.

        Returns what the class gives Airflow's class and the call did not say.
        """
        self._check_bases(cls, call.lineno)
        if given is None:
            given = Given(self.scope.keyword_arguments(call).by_name, self.scope.arrived(call))
        handed = hand_on(self.scope, cls, call, given, defaults or {})
        self.read_inits.update(handed.inits)
        self.answered_calls.update(handed.answered)
        self.above.update(handed.above)
        if handed.unread:
            module, line = handed.unread
            with self.in_scope(self._module_scope(module)):
                self.reason(Severity.UNKNOWN, UNREAD_SPREAD, line)
        for name, entry in handed.arguments.items():
            with self._at(entry.scope):
                ids = connection_arguments({name: entry.value})
                self._record(connection_uses(self.scope, ids))
        init = self.scope.method(cls, "__init__")
        if init is not None:
            self._enter(init.module, init.node, call, Receiver(cls, instance=True))
        return handed

    def _check_bases(self, cls: Definition, line: int) -> None:
        """A class that is made from one of another package does what nobody here can read."""
        for module, node in self.scope.classes(cls):
            own = self._module_scope(module)
            for base in node.bases if isinstance(node, ast.ClassDef) else []:
                value = base.value if isinstance(base, ast.Subscript) else base  # `Base[int]`
                name = own.qualify(value)
                if name is not None and own.definition(name) is not None:
                    continue
                if name is None:
                    message = f"{node.name} has a base class that cannot be followed"
                    self.reason(Severity.UNKNOWN, message, line)
                elif is_from_unanalyzed_package(name):
                    self._outside(f"makes {node.name}, a class made from", name, line)

    @contextmanager
    def _at(self, scope: Scope) -> Iterator[None]:
        """Read a value where it is written, which can be another file or function."""
        texts = self.texts
        if scope is not self.scope:
            self.texts = {}
        with self.in_scope(scope):
            yield
        self.texts = texts

    def _enter(
        self,
        module: Module,
        function: FunctionNode,
        call: ast.Call,
        receiver: Receiver | None = None,
        home: Scope | None = None,
    ) -> Dag | None:
        """Follow a call into a function of the scanned tree, with what the call gives it.

        `home` is the scope of the function that it is written in. Returns the DAG it gives back.
        """
        if not self._may_follow(function, function.name, call.lineno):
            return None
        inside = self.scope.entered(Definition(module, function), call, receiver, home)
        if function in self.read_inits and inside.spread:
            inside.spread.rest, inside.spread.silent = None, True
        named = positional_names(function)[1 if first_parameter(function, receiver) else 0 :]
        given = [
            *zip(named, call.args, strict=False),
            *((keyword.arg, keyword.value) for keyword in call.keywords if keyword.arg),
            *((name, entry.value) for name, entry in self.scope.arrived(call).items()),
        ]
        for name, value in given:
            if isinstance(value, ast.Name) and name in given_entries(function):
                self.scope.module.changed.add(value.id)
        holding = {
            name: value for name, value in given if value in self.carried or self._holds_data(value)
        }
        self.carried.update(holding.values())
        dags = self.named_dags
        self.named_dags = {k: dag for k, dag in dags.items() if k not in parameter_names(function)}
        self.named_dags |= {k: dag for k, value in given if (dag := self._dag_given(value, dags))}
        handles, self.handles = self.handles, dict.fromkeys(holding, True)
        texts = self.texts
        self.texts = {name: value for name, value in texts.items() if name not in inside.env}
        returned, self.returned = self.returned, None
        self.call_stack.append(function)
        with self.in_scope(inside):
            self._followed_body(function)
        self.call_stack.pop()
        # What a method keeps in `self` stays; a local name does not hide the caller's.
        self.named_dags = dags | {k: d for k, d in self.named_dags.items() if k and "." in k}
        self.handles, self.texts = handles, texts
        made, self.returned = self.returned, returned
        return made

    def _dag_given(self, value: ast.expr, dags: Mapping[str | None, Dag]) -> Dag | None:
        if isinstance(value, ast.Call):
            return self.made.get(value)
        return dags.get(name) if (name := dotted(value)) else None

    def _followed_body(self, function: FunctionNode) -> None:
        """Walk a function that is followed, keeping up with what its `**kwargs` holds."""
        spread = self.scope.spread
        stored = Counter(names_stored(function))

        def bind(name: str, entry: Entry) -> None:
            if stored[name] == 1:  # assigned nowhere else, so it holds this
                env = {**self.scope.env, name: entry.scope.const(entry.value)}
                self.scope = replace(self.scope, env=env, held={**self.scope.held, name: entry})

        for statement in function.body:
            if (
                spread
                and spread.rest is not None
                and not take(statement, spread.name, spread.rest, self.scope.value, bind)
            ):
                spread.rest = None  # whoever is given it next cannot be told what it holds
            self.statement(statement)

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
            # A class made from the sensor that waits for another DAG does what that one does.
            bases = [base.rpartition(".")[2] for base in airflow_classes(self.scope, name)]
            waits = "ExternalTaskSensor" in bases
            features[Feature.SENSORS]["ExternalTaskSensor" if waits else kind.label] += 1
        if callee.mapped:
            features[Feature.MAPPED_TASKS][kind.label] += 1
        # What comes from further out is read where it is written, not here.
        keywords = {name: value for name, value in keywords.items() if name not in callee.arrived}
        handed = {name: e for name, e in callee.arrived.items() if not is_none(e.value)}
        owner = self._owner_dag(keywords | {key: entry.value for key, entry in handed.items()})
        with self.in_dag(owner):
            self._task_features(keywords, features, node.lineno)
            if not kind.trusted:
                message = f"{kind.label} comes from code that was not analyzed"
                self.reason(Severity.UNKNOWN, message, node.lineno)
            elif found is not None and isinstance(found.node, ast.ClassDef):
                defaults = self.default_args.get(id(owner))
                given = Given(keywords, callee.arrived)
                handed = self._construct(found, node, given, defaults).arguments
            named = keywords | {key: entry.value for key, entry in handed.items()}
            self._steering(node, name, kind, found, named)
            if callee.mapped:
                self._mapped(node)
            self._passed(node, keywords)
            self._handed(handed, features)
            self._task_code(node, kind, found, keywords)
        if owner is not None:
            merge_features(owner.features, features)
        else:
            self.orphans.append(Orphan(features, self.scope.module.file, node.lineno))

    def _handed(self, handed: Mapping[str, Entry], features: Features) -> None:
        """Count what reaches a task and its call does not say, as if the call had said it."""
        for name, (value, scope) in handed.items():
            with self._at(scope):
                self._task_features({name: value}, features, value.lineno)
                self._record(template_uses(self.scope, value, self.texts))
                self._given_code(name, value)
                nested = self.scope.dict_entries(value) if name == "op_kwargs" else None
                ids = connection_arguments({name: value, **(nested or {})})
                self._record(connection_uses(self.scope, ids))
                if value in self.carried:
                    self._use(Feature.XCOM, "return value", value)

    def _steering(
        self,
        node: ast.Call,
        name: str | None,
        kind: TaskKind,
        found: Definition | None,
        keywords: Keywords,
    ) -> None:
        """Count the Airflow classes a task is made of, and what it does to the graph."""
        classes = [] if kind.is_decorated else airflow_classes(self.scope, name)
        for base in classes:
            self._record(class_uses(self.scope, base, node))
            if takes_a_connection(base) and not connection_arguments(keywords):
                self._use(Feature.CONNECTIONS, "not named", node)
        labels = [base.rpartition(".")[2] for base in classes] or [kind.label]
        if kind.is_decorated and found is not None and not isinstance(found.node, ast.ClassDef):
            own = self._module_scope(found.module)
            for decorator in found.node.decorator_list:
                target = own.qualify(decorator_target(decorator)) or ""
                if target in rules.OTHER_DECORATORS:
                    self._use(Feature.CONTROL_FLOW, target.rpartition(".")[2], node)
                _, separator, variant = target.rpartition("task.")
                if separator:
                    labels.append(f"@task.{variant}")
        for label in labels:
            if value := rules.CONTROL_CLASSES.get(label):
                self._use(Feature.CONTROL_FLOW, value, node)
            if is_branch(label):
                self._use(Feature.CONTROL_FLOW, "branch", node)

    def _passed(self, node: ast.Call, keywords: Keywords) -> None:
        """Count what a task is given: results of other tasks, templates and connections."""
        for argument in [*node.args, *[v for k, v in keywords.items() if k != "dag"]]:
            if self._holds_data(argument):
                self._use(Feature.XCOM, "return value", argument)
            self._record(template_uses(self.scope, argument, self.texts))
        self._record(call_uses(self.scope, node, keywords, in_task=False))
        if "op_kwargs" in keywords:  # the arguments of the function a task runs
            entries = self.scope.dict_entries(keywords["op_kwargs"]) or {}
            self._record(connection_uses(self.scope, connection_arguments(entries)))

    def _task_code(
        self, node: ast.Call, kind: TaskKind, found: Definition | None, keywords: Keywords
    ) -> None:
        """Scan what runs inside the task: the walk itself never enters it."""
        if found is not None and isinstance(found.node, ast.ClassDef):
            self._scan_class(Receiver(found, instance=True))
        elif found is not None and kind.is_decorated and not isinstance(found.node, ast.ClassDef):
            home = self.scope.home_of(found.node)
            self._scan(Target(found.module, found.node, home=home))
            self._wrapped(found.node, home or self._module_scope(found.module), in_task=True)
            if kind.label == "@task.bash":  # the text it returns is a template
                with self.in_scope(self._module_scope(found.module)):
                    for statement in found.node.body:
                        if isinstance(statement, ast.Return) and statement.value:
                            self._record(template_uses(self.scope, statement.value, {}))
        for argument in node.args:
            self._given_code(None, argument)
        for key, value in keywords.items():
            if key != "dag":
                self._given_code(key, value)

    def _scan_class(self, receiver: Receiver) -> None:
        """Every method of a class of the tree and of its bases there, without `__init__`."""
        for cls in self.scope.classes(receiver.cls):
            for statement in cls.node.body:
                if isinstance(statement, FunctionNode) and statement.name != "__init__":
                    self._scan(Target(cls.module, statement, receiver))

    def _given_code(self, key: Hashable, value: ast.expr) -> None:
        """Scan the functions in an argument, such as a python_callable: they run later.

        An argument that is a function by its name has to lead to one that can be read.
        """
        takes_code = isinstance(key, str) and key.endswith(rules.CODE_ARGUMENTS)
        behind, whole = self.scope.values(value)
        known = [self._scan_behind(one, value.lineno, takes_code) for one in behind]
        if takes_code and not (whole and behind and all(known)):
            message = f"{key} cannot be followed to the code it runs"
            self.reason(Severity.UNKNOWN, message, value.lineno)

    def _scan_behind(  # noqa: C901, PLR0911, PLR0912 -- one case for each thing it can be
        self, behind: Behind, line: int, takes_code: bool
    ) -> bool:
        """Scan what a value is; False when that is no code that is read or known."""
        value, scope, method = behind
        if method is not None:
            self._scan(Target(method[0].module, method[0].node, method[1]))
            return True
        if isinstance(value, ast.Lambda):
            self._scan(Target(scope.module, value, home=scope if scope.function else None))
            return True
        if isinstance(value, ast.List | ast.Tuple | ast.Set | ast.Dict):
            held = scope.contents(value)
            whole = held.whole
            for _, (item, where) in held.entries:
                inner, all_of_it = where.values(item)
                known = [self._scan_behind(one, line, takes_code) for one in inner]
                whole = whole and all_of_it and all(known)
            return whole
        if (wrapped := scope.wrapped(value)) is not None:
            inner, whole = scope.values(wrapped)
            known = [self._scan_behind(one, line, takes_code) for one in inner]
            return whole and bool(inner) and all(known)
        if isinstance(value, ast.Constant):
            return value.value is None
        if not isinstance(value, ast.Name | ast.Attribute | ast.Call):
            return False
        name = scope.qualify(value.func if isinstance(value, ast.Call) else value)
        found = scope.definition(name)
        if found is not None and isinstance(found.node, ast.ClassDef):
            self._check_bases(found, line)
            self._scan_class(Receiver(found, instance=True))
            return True
        if (
            found is not None
            and not isinstance(found.node, ast.ClassDef)
            and not isinstance(value, ast.Call)
        ):
            home = scope.home_of(found.node)
            self._scan(Target(found.module, found.node, home=home))
            self._wrapped(found.node, home or self._module_scope(found.module), in_task=True)
            return True
        if found is not None or name is None or name.startswith(LOCAL_PREFIX):
            return False
        if isinstance(value, ast.Call):  # a function that it is given may run, as in `cache(load)`
            with self.in_scope(scope):
                for argument in [*value.args, *(keyword.value for keyword in value.keywords)]:
                    self._given_code(None, argument)
        if isinstance(value, ast.Call) and hasattr(builtins, name):  # `getattr(jobs, name)`
            return False
        if takes_code and is_from_unanalyzed_package(name):
            self._outside("runs", name, line)
        return True

    def _scan(self, target: Target) -> None:
        if target.home is not None:  # what it reads depends on the call that made it
            self._record(task_code_uses(self.scope.project, target))
            return
        if target.node not in self.task_code:
            self.task_code[target.node] = task_code_uses(self.scope.project, target)
        self._record(self.task_code[target.node])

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
        self._flag("deferrable", keywords)
        self._unbuilt(Feature.TASK_ARGUMENTS, rules.UNBUILT_TASK_ARGUMENTS, keywords, line)

    def _flag(self, key: str, keywords: Keywords) -> None:
        """Count a setting that is on, and one that only running the file would tell."""
        if key not in keywords:
            return
        value = self.scope.const(keywords[key])
        if value is UNRESOLVED or value:
            shown = f"{key} computed" if value is UNRESOLVED else f"{key}=True"
            self._use(Feature.SCHEDULING, shown, keywords[key])

    def _callbacks(self, keywords: Keywords, features: Features) -> None:
        for key in rules.CALLBACKS:
            if is_configured(self.scope, keywords.get(key)):
                features[Feature.CALLBACKS][key] += 1
                self._given_code(key, keywords[key])

    def _unbuilt(
        self, feature: Feature, arguments: tuple[str, ...], keywords: Keywords, line: int
    ) -> None:
        for key in arguments:
            limit = key in rules.LIMIT_ARGUMENTS
            if is_configured(self.scope, keywords.get(key), zero_is_a_limit=limit):
                self._use(feature, key, keywords[key])
                needed = support(feature, key)
                if needed and needed[1].status == rules.MISSING:
                    message = f"uses {key}, which the prototype does not have"
                    self.reason(Severity.BLOCKED, message, line)

    # --- DAGs

    def _dag_call(self, node: ast.Call) -> Dag | None:
        name = self.scope.qualify(node.func)
        if name in rules.DAG_CLASSES:
            return self._new_dag(node.lineno, node)
        found = self.scope.definition(name)
        if found is None or not inherits(self.scope, found, "DAG"):
            return None
        return self._new_dag(node.lineno, node, cls=found)

    def _new_dag(
        self,
        line: int,
        call: ast.Call | None,
        default_id: str | Unresolved = UNRESOLVED,
        cls: Definition | None = None,
    ) -> Dag:
        """Record a DAG built by `DAG(...)`, or by `@dag` (then `call` holds its arguments).

        `cls` is the class of the tree that makes it, when it is not Airflow's own.
        """
        dag = Dag(UNKNOWN_DAG_ID, self.scope.module.file, line, self.entry.file)
        self.dags.append(dag)
        self.dag_stack.append(dag)
        keywords = self.read_keywords(call) if call is not None else {}
        arrived = self.scope.arrived(call) if call is not None else {}
        id_node = self._dag_id_node(call, keywords)
        written = Entry(id_node, self.scope) if id_node is not None else arrived.get("dag_id")
        if cls is not None and call is not None:
            handed = self._construct(cls, call)
            arrived |= handed.arguments
            first = handed.positional[0] if handed.positional else None
            written = first or handed.arguments.get("dag_id") or written
        dag_id = written.scope.const(written.value) if written else default_id
        if isinstance(dag_id, str):
            dag.dag_id = dag_id
        else:
            message = "dag_id is computed, so the number of DAGs is not known"
            self.reason(Severity.UNKNOWN, message, line)
        self._dag_arguments(dag, keywords, line, arrived)
        for value in [*(call.args if call is not None else []), *keywords.values()]:
            self.expression(value)
        self.dag_stack.pop()
        return dag

    @staticmethod
    def _dag_id_node(call: ast.Call | None, keywords: Keywords) -> ast.expr | None:
        if "dag_id" in keywords:
            return keywords["dag_id"]
        return call.args[0] if call is not None and call.args else None

    def _dag_arguments(
        self, dag: Dag, keywords: Keywords, line: int, arrived: Mapping[str, Entry]
    ) -> None:
        here = self.scope
        written_here = {k: Entry(v, here) for k, v in keywords.items() if isinstance(k, str)}
        given = {**written_here, **arrived}
        for name in rules.REMOVED_DAG_ARGUMENTS:
            if name in given:
                self.reason(Severity.MANUAL, f"`{name}` was removed in Airflow 3", line)
        # The old names still say what the schedule is: the DAG has to keep it after the rewrite.
        said = next((name for name in rules.SCHEDULE_ARGUMENTS if name in given), None)
        written, where = given[said] if said else (None, here)
        with self._at(where):
            schedule = classify_schedule(self.scope, written)
        if said == "timetable" and schedule.label == "unknown":
            schedule = Schedule("custom timetable")
        dag.features[Feature.TIMETABLES][schedule.label] += 1
        if schedule.problem:
            self.reason(schedule.problem.severity, schedule.problem.message, line)
        self._dag_settings(dag, given, line)

    def _dag_settings(self, dag: Dag, given: Mapping[str, Entry], line: int) -> None:
        here = self.scope
        for name, (value, scope) in given.items():
            at = line if scope is here else value.lineno
            with self._at(scope):
                one: Keywords = {name: value}
                self._flag("catchup", one)
                if name in rules.TEMPLATE_FUNCTIONS:
                    self._given_code(name, value)
                if name == "default_args":
                    self._default_args(dag, value, at)
                self._callbacks(one, dag.features)
                self._unbuilt(Feature.DAG_ARGUMENTS, rules.UNBUILT_DAG_ARGUMENTS, one, at)

    def _default_args(self, dag: Dag, node: ast.expr, line: int) -> None:
        """Every task is given these, so what they name and do is the DAG's."""
        entries, whole = self.scope.dict_layers(node, self.texts)
        if not whole:
            self.reason(Severity.UNKNOWN, "default_args cannot be read statically", line)
        self.default_args[id(dag)] = entries
        self._for_every_task(entries, dag.features)

    def _group_defaults(
        self, name: str | None, keywords: Keywords, arrived: Mapping[str, Entry]
    ) -> None:
        """The `default_args` of a task group, for the DAG that the group is in."""
        key = "default_args"
        given = self.scope.value(keywords[key]) if key in keywords else arrived.get(key)
        if given is None or not any(
            base.endswith(".TaskGroup") for base in airflow_classes(self.scope, name)
        ):
            return
        node, where = given
        entries, whole = where.dict_layers(node, self.texts if where is self.scope else {})
        if not whole:
            message = "default_args of a task group cannot be read statically"
            self.reason(Severity.UNKNOWN, message, node.lineno)
        features = empty_features()
        self._for_every_task(entries, features)
        if self.dag_stack:
            merge_features(self.dag_stack[-1].features, features)
        else:
            self.orphans.append(Orphan(features, self.scope.module.file, node.lineno))

    def _for_every_task(self, entries: Mapping[str, Entry], features: Features) -> None:
        for key, (value, scope) in entries.items():
            with self._at(scope):
                self._task_features({key: value}, features, value.lineno)
                self._record(connection_uses(self.scope, connection_arguments({key: value})))
                self._record(template_uses(self.scope, value, self.texts))


def _as_seen_by(use: Use, dag_id: str) -> Use:
    """A pull that names a DAG is from another one unless it names the DAG that pulls."""
    if not use.value.startswith(PULL_OF):
        return use
    own = use.value.removeprefix(PULL_OF) == dag_id
    return use._replace(value="xcom_pull" if own else "xcom_pull from another DAG")


def _accepted_setting(key: str, value: Const) -> str | None:
    """`value` when it is a usable setting: a string for a pool, a known rule for a trigger rule."""
    if key == "trigger_rule" and isinstance(value, str):
        value = rules.OLD_TRIGGER_RULES.get(value, value)
    if isinstance(value, str) and (key == "pool" or value in rules.TRIGGER_RULES):
        return value
    return None
