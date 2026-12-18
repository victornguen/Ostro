"""Static scan of DAG files. Parses with `ast`; never imports or executes what it reads."""

import ast
import builtins
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from . import rules

UNRESOLVED = object()
CHAIN = {"partial", "expand", "expand_kwargs", "override", "as_setup", "as_teardown"}
SEVERITY = ("unchanged", "needs_inputs", "unknown", "manual")  # weakest first
MAX_CALL_DEPTH = 25
MAX_CALLS = 2000  # per file: nested helpers can otherwise expand exponentially


@dataclass(frozen=True)
class Reason:
    severity: str
    message: str
    file: str
    line: int


@dataclass
class Dag:
    dag_id: str
    file: str
    line: int
    reasons: set = field(default_factory=set)
    features: dict = field(default_factory=lambda: {k: Counter() for k in FEATURES})

    @property
    def classification(self):
        return max((r.severity for r in self.reasons), key=SEVERITY.index, default="unchanged")


FEATURES = (
    "operators",
    "trigger_rules",
    "pools",
    "sensors",
    "callbacks",
    "mapped_tasks",
    "timetables",
)


def dotted(node):
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    return ".".join([node.id, *reversed(parts)]) if isinstance(node, ast.Name) else None


def matches(name, table):
    """Exact match, or a prefix match for keys ending in a dot."""
    for key, value in table.items():
        if (
            name == key
            or (key.endswith(".") and name.startswith(key))
            or name.startswith(key + ".")
        ):
            return value
    return None


def is_guard(test, name):
    """`if TYPE_CHECKING:` and `if __name__ == "__main__":` never run when Airflow parses the file."""
    if name == "TYPE_CHECKING":
        return (dotted(test) or "").split(".")[-1] == name
    return isinstance(test, ast.Compare) and dotted(test.left) == "__name__"


class Module:
    def __init__(self, path, root, tree):
        self.path, self.root, self.tree = path, root, tree
        self.file = path.relative_to(root).as_posix()
        self.imports, self.defs, self.constants = {}, {}, {}
        self.star_imports, self.import_nodes = [], []
        self._collect(tree.body)
        stores = Counter(
            n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)
        )
        for node in tree.body:
            target = (
                node.targets[0]
                if isinstance(node, ast.Assign) and len(node.targets) == 1
                else (node.target if isinstance(node, ast.AnnAssign) and node.value else None)
            )
            if isinstance(target, ast.Name) and stores[target.id] == 1:
                self.constants[target.id] = node.value

    def _collect(self, body):
        for node in body:
            for child in self._runtime_nodes(node):
                if isinstance(child, ast.Import):
                    self.import_nodes += [(alias.name, child.lineno) for alias in child.names]
                    for alias in child.names:
                        name = alias.asname or alias.name.split(".")[0]
                        self.imports[name] = alias.name if alias.asname else name
                elif isinstance(child, ast.ImportFrom):
                    base = self._absolute(child)
                    for alias in child.names:
                        if alias.name == "*":
                            self.star_imports.append((base, child.lineno))
                            continue
                        self.import_nodes.append((f"{base}.{alias.name}", child.lineno))
                        self.imports[alias.asname or alias.name] = f"{base}.{alias.name}"
                elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    self.defs[child.name] = child

    def _runtime_nodes(self, node):
        if isinstance(node, ast.If) and is_guard(node.test, "TYPE_CHECKING"):
            for child in node.orelse:
                yield from self._runtime_nodes(child)
            return
        yield node
        for child in ast.iter_child_nodes(node):
            yield from self._runtime_nodes(child)

    def _absolute(self, node):
        if not node.level:
            return node.module or ""
        package = list(self.path.relative_to(self.root).parent.parts)
        package = package[: len(package) - node.level + 1]
        return ".".join([*package, *([node.module] if node.module else [])])


class Project:
    """Parses each local file once and resolves imports that point back into the scanned tree."""

    def __init__(self, root):
        self.root, self.modules = root, {}

    def load(self, path):
        if path not in self.modules:
            self.modules[path] = Module(
                path, self.root, ast.parse(path.read_bytes(), filename=str(path))
            )
        return self.modules[path]

    def locate(self, name, importer):
        """`a.b.C` -> (Module of a/b.py, "C"), or None when the name is not in the scanned tree."""
        parts = name.split(".")
        for base in dict.fromkeys((self.root, importer.path.parent)):
            for cut in range(len(parts), 0, -1):
                stem = base.joinpath(*parts[:cut])
                for candidate in (stem.with_suffix(".py"), stem / "__init__.py"):
                    if candidate.is_file() and candidate != importer.path:
                        return self.load(candidate), ".".join(parts[cut:])
        return None


class Scan:
    def __init__(self, project, path):
        self.project = project
        self.module = project.load(path)
        self.entry = self.module
        self.dags, self.stack, self.named = [], [], {}
        self.file_reasons, self.orphans = set(), []
        self.env, self.calls, self.seen_modules, self.entered = {}, [], set(), 0
        self._module_body(self.module)
        self._settle()

    # --- reporting

    def reason(self, severity, message, node):
        line = node if isinstance(node, int) else node.lineno
        item = Reason(severity, message, self.module.file, line)
        (self.stack[-1].reasons if self.stack else self.file_reasons).add(item)

    def _settle(self):
        for dag in self.dags:
            dag.reasons |= self.file_reasons
        for features, node_file, line in self.orphans:
            targets = self.dags
            for dag in targets:
                for kind, counts in features.items():
                    dag.features[kind].update(counts)
                if len(targets) > 1:
                    dag.reasons.add(
                        Reason("unknown", "task is not tied to one DAG statically", node_file, line)
                    )

    # --- names and constants

    def qualify(self, node):
        name = dotted(node)
        if name is None:
            return None
        head, _, rest = name.partition(".")
        if head in self.env:
            return None
        if head in self.module.defs:
            return f"<local>.{name}"
        if head in self.module.imports:
            return ".".join(filter(None, (self.module.imports[head], rest)))
        return name if hasattr(builtins, head) else None

    def definition(self, qualified):
        """Function or class behind a qualified name, when its source is in the scanned tree."""
        if qualified is None:
            return None
        if qualified.startswith("<local>."):
            name, module = qualified.removeprefix("<local>."), self.module
        else:
            found = self._locate(qualified)
            if not found:
                return None
            module, name = found
        node = module.defs.get(name)
        if node is None and name in module.imports and module is not self.module:
            found = self._locate(module.imports[name], module)
            return (
                (found[0], found[0].defs[found[1]]) if found and found[1] in found[0].defs else None
            )
        return (module, node) if node is not None else None

    def _locate(self, name, importer=None):
        try:
            return self.project.locate(name, importer or self.module)
        except (SyntaxError, ValueError):
            return None

    def const(self, node):
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.Name):
            if node.id in self.env:
                return self.env[node.id]
            if node.id in self.module.constants:
                return self.const(self.module.constants[node.id])
            found = (
                self._locate(self.module.imports[node.id])
                if node.id in self.module.imports
                else None
            )
            if found and found[1] in found[0].constants:
                value = found[0].constants[found[1]]
                return value.value if isinstance(value, ast.Constant) else UNRESOLVED
            return UNRESOLVED
        if isinstance(node, ast.Attribute):
            name = self.qualify(node) or ""
            rule = name.rpartition("TriggerRule.")[2].lower()
            return rule if "TriggerRule." in name and rule in rules.TRIGGER_RULES else UNRESOLVED
        if isinstance(node, (ast.List, ast.Tuple)):
            values = [self.const(item) for item in node.elts]
            return UNRESOLVED if any(v is UNRESOLVED for v in values) else values
        if isinstance(node, ast.JoinedStr):
            values = [
                self.const(v.value if isinstance(v, ast.FormattedValue) else v) for v in node.values
            ]
            return UNRESOLVED if any(v is UNRESOLVED for v in values) else "".join(map(str, values))
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            left, right = self.const(node.left), self.const(node.right)
            return left + right if isinstance(left, str) and isinstance(right, str) else UNRESOLVED
        return UNRESOLVED

    def keywords(self, call):
        """Keyword arguments with `**name` expanded when `name` is a dict literal."""
        result = {}
        for keyword in call.keywords:
            if keyword.arg:
                result[keyword.arg] = keyword.value
                continue
            entries = self.dict_entries(keyword.value)
            if entries is None:
                self.reason(
                    "unknown", "arguments passed through ** cannot be read statically", call
                )
            else:
                result.update(entries)
        return result

    def dict_entries(self, node):
        if isinstance(node, ast.Name):
            node = self.module.constants.get(node.id) if node.id not in self.env else None
        if isinstance(node, ast.Call) and self.qualify(node.func) == "dict" and not node.args:
            return (
                {k.arg: k.value for k in node.keywords}
                if all(k.arg for k in node.keywords)
                else None
            )
        if isinstance(node, ast.Dict) and all(isinstance(k, ast.Constant) for k in node.keys):
            return {k.value: v for k, v in zip(node.keys, node.values)}
        return None

    # --- parse-time walk

    def _module_body(self, module):
        if module.path in self.seen_modules:
            return
        self.seen_modules.add(module.path)
        previous, self.module = self.module, module
        for name, line in module.import_nodes:
            self._check_import(name, line)
        for base, line in module.star_imports:
            self.reason("unknown", f"star import from {base or '.'} hides names", line)
        self.body(module.tree.body)
        self.module = previous

    def _check_import(self, name, line):
        why = matches(name, rules.MANUAL_MODULES) or matches(name, rules.MANUAL_NAMES)
        if why:
            return self.reason("manual", f"imports {name}: {why}", line)
        uncovered = matches(name, rules.UNCOVERED)
        if uncovered:
            return self.reason(
                "unknown", f"uses {uncovered}, which no design decision covers yet", line
            )
        if name.split(".")[0] == "airflow":
            known = (
                name == "airflow"
                or name in rules.KNOWN_NAMES
                or any(name == m or name.startswith(m + ".") for m in rules.KNOWN_MODULES)
            )
            if not known:
                self.reason(
                    "unknown", f"imports {name}: not known to work through the Task SDK", line
                )
            return None
        try:
            found = self.project.locate(name, self.module)
        except (SyntaxError, ValueError) as error:
            return self.reason("unknown", f"imports {name}, which does not parse: {error}", line)
        if found:
            self._module_body(found[0])
        return None

    def body(self, statements):
        for node in statements:
            self.statement(node)

    def statement(self, node):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return self._function_def(node)
        if isinstance(node, ast.If) and is_guard(node.test, "TYPE_CHECKING"):
            return self.body(node.orelse)
        if isinstance(node, ast.If) and is_guard(node.test, "__name__"):
            return None
        if isinstance(node, (ast.With, ast.AsyncWith)):
            return self._with(node)
        if isinstance(node, (ast.For, ast.AsyncFor)):
            self.expression(node.iter)
            saved = dict(self.env)
            self.env.update(
                {n.id: UNRESOLVED for n in ast.walk(node.target) if isinstance(n, ast.Name)}
            )
            self.body(node.body + node.orelse)
            self.env = saved
            return None
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and isinstance(node.value, ast.Call):
            dag = self._dag_call(node.value)
            if dag:
                for target in node.targets if isinstance(node, ast.Assign) else [node.target]:
                    self.named[dotted(target)] = dag
                return None
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.stmt):
                self.statement(child)
            elif isinstance(child, (ast.ExceptHandler, ast.match_case)):
                self.body(child.body)
            elif isinstance(child, ast.expr) and not isinstance(node, ast.ClassDef):
                self.expression(child)
        return None

    def _function_def(self, node):
        for decorator in node.decorator_list:
            call = decorator if isinstance(decorator, ast.Call) else None
            if self.qualify(call.func if call else decorator) in rules.DAG_DECORATORS:
                dag = self._new_dag(node, call, default_id=node.name)
                self._within(
                    dag,
                    node.body,
                    {a.arg: UNRESOLVED for a in node.args.args + node.args.kwonlyargs},
                )

    def _with(self, node):
        pushed = 0
        for item in node.items:
            context = item.context_expr
            dag = (
                self._dag_call(context)
                if isinstance(context, ast.Call)
                else self.named.get(dotted(context))
            )
            if dag:
                if item.optional_vars is not None:
                    self.named[dotted(item.optional_vars)] = dag
                self.stack.append(dag)
                pushed += 1
            else:
                self.expression(context)
        self.body(node.body)
        del self.stack[len(self.stack) - pushed :]

    def _within(self, dag, statements, env):
        saved, self.env = self.env, {**self.env, **env}
        self.stack.append(dag)
        self.body(statements)
        self.stack.pop()
        self.env = saved

    def expression(self, node):
        if isinstance(node, (ast.Lambda, ast.Constant)):
            return
        if isinstance(node, ast.Call):
            self.call(node)
            return
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.GeneratorExp, ast.DictComp)):
            saved = dict(self.env)
            for generator in node.generators:
                self.expression(generator.iter)
                names = [n.id for n in ast.walk(generator.target) if isinstance(n, ast.Name)]
                self.env.update(dict.fromkeys(names, UNRESOLVED))
                for test in generator.ifs:
                    self.expression(test)
            for part in (node.key, node.value) if isinstance(node, ast.DictComp) else (node.elt,):
                self.expression(part)
            self.env = saved
            return
        if isinstance(node, ast.Attribute) and self.qualify(node) == "os.environ":
            self.reason(
                "needs_inputs", "reads an environment variable while the file is parsed", node
            )
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.expr, ast.keyword)):
                self.expression(child.value if isinstance(child, ast.keyword) else child)

    # --- calls

    def _dag_call(self, node):
        if self.qualify(node.func) not in rules.DAG_CLASSES:
            return None
        return self._new_dag(node, node)

    def _new_dag(self, node, call, default_id=UNRESOLVED):
        keywords = self.keywords(call) if call else {}
        id_node = keywords.get("dag_id") or (call.args[0] if call and call.args else None)
        dag_id = self.const(id_node) if id_node is not None else default_id
        dag = Dag(dag_id if isinstance(dag_id, str) else "unknown", self.module.file, node.lineno)
        self.dags.append(dag)
        self.stack.append(dag)
        if not isinstance(dag_id, str):
            self.reason("unknown", "dag_id is computed, so the number of DAGs is not known", node)
        for name in ("schedule_interval", "timetable"):
            if name in keywords:
                self.reason("manual", f"`{name}` was removed in Airflow 3", node)
        self._schedule(keywords.get("schedule"), node)
        self._task_features(
            self.dict_entries(keywords.get("default_args")) or {}, dag.features, node
        )
        if "default_args" in keywords and self.dict_entries(keywords["default_args"]) is None:
            self.reason("unknown", "default_args cannot be read statically", node)
        self._callbacks(keywords, dag.features)
        self._unbuilt(rules.UNBUILT_DAG_ARGUMENTS, keywords, node)
        for value in [*(call.args if call else []), *keywords.values()]:
            self.expression(value)
        self.stack.pop()
        return dag

    def _schedule(self, node, dag_node):
        kinds = self.stack[-1].features["timetables"]
        if node is None:
            kinds["none"] += 1
            return
        value = self.const(node)
        if value is None or isinstance(value, str):
            kinds["none" if value is None else value if value.startswith("@") else "cron"] += 1
            if value == "@continuous":
                self.reason(
                    "unknown",
                    "uses the @continuous schedule, which the prototype does not have",
                    dag_node,
                )
            return
        target = node.func if isinstance(node, ast.Call) else node
        name = self.qualify(target) or ""
        if name.startswith(("datetime.timedelta", "dateutil.relativedelta", "pendulum.duration")):
            kinds["timedelta"] += 1
        elif name.startswith("airflow.timetables.") or (
            name.startswith("airflow.sdk.") and "Timetable" in name
        ):
            kinds[name.rpartition(".")[2]] += 1
        elif self._is_asset(node):
            kinds["assets"] += 1
            self.reason(
                "unknown",
                "its schedule depends on assets, which the prototype does not have",
                dag_node,
            )
        elif (found := self.definition(name)) and self._inherits(found, "Timetable"):
            kinds["custom timetable"] += 1
        else:
            kinds["unknown"] += 1
            self.reason("unknown", "schedule cannot be determined statically", dag_node)

    def _is_asset(self, node):
        if (
            isinstance(node, ast.Name)
            and node.id in self.module.constants
            and node.id not in self.env
        ):
            node = self.module.constants[node.id]
        if isinstance(node, (ast.List, ast.Tuple)):
            return bool(node.elts) and all(map(self._is_asset, node.elts))
        if isinstance(node, ast.BinOp):
            return self._is_asset(node.left) and self._is_asset(node.right)
        name = self.qualify(node.func) if isinstance(node, ast.Call) else None
        return (
            bool(name)
            and name.startswith("airflow.")
            and name.rpartition(".")[2]
            in ("Asset", "Dataset", "AssetAlias", "DatasetAlias", "AssetAll", "AssetAny", "Model")
        )

    def _inherits(self, found, suffix, depth=0):
        """Whether a class from the scanned tree derives from an Airflow class ending in `suffix`."""
        module, node = found
        if not isinstance(node, ast.ClassDef) or depth > 10:
            return False
        previous, self.module = self.module, module
        try:
            for base in node.bases:
                name = self.qualify(base) or ""
                if name.startswith("airflow.") and name.endswith(suffix):
                    return True
                parent = self.definition(name)
                if parent and parent[1] is not node and self._inherits(parent, suffix, depth + 1):
                    return True
            return False
        finally:
            self.module = previous

    def _task_kind(self, name):
        """(label, is_sensor, trusted) when calling `name` creates a task, else None."""
        if name is None:
            return None
        last = name.rpartition(".")[2]
        looks_like = last.endswith(("Operator", "Sensor", "OperatorAsync", "SensorAsync"))
        if name.startswith("airflow."):
            return (last, "Sensor" in last, True) if looks_like else None
        found = self.definition(name)
        if found and isinstance(found[1], (ast.FunctionDef, ast.AsyncFunctionDef)):
            previous, self.module = self.module, found[0]
            try:
                for decorator in found[1].decorator_list:
                    target = (
                        self.qualify(
                            decorator.func if isinstance(decorator, ast.Call) else decorator
                        )
                        or ""
                    )
                    if (
                        matches(target, dict.fromkeys(rules.TASK_DECORATORS, True))
                        or target in rules.OTHER_DECORATORS
                    ):
                        kind = target.rpartition("task.")[2] if "task." in target else ""
                        return (f"@task.{kind}" if kind else "@task", kind == "sensor", True)
            finally:
                self.module = previous
            return None
        if found and isinstance(found[1], ast.ClassDef):
            for suffix in ("Sensor", "Operator"):
                if self._inherits(found, suffix) or self._inherits(
                    found, "Base" + suffix + "Operator"
                ):
                    return last, suffix == "Sensor", True
            return (last, "Sensor" in last, False) if looks_like else None
        return (last, "Sensor" in last, False) if looks_like and "." in name else None

    def call(self, node):
        keywords, mapped, target = self.keywords(node), False, node.func
        while True:  # Operator.partial(...).expand(...), task.override(...)(...)
            if isinstance(target, ast.Attribute) and target.attr in CHAIN:
                mapped |= target.attr in ("expand", "expand_kwargs")
                target = target.value
            elif (
                isinstance(target, ast.Call)
                and isinstance(target.func, ast.Attribute)
                and target.func.attr in CHAIN
            ):
                keywords = {**self.keywords(target), **keywords}
                target = target.func
            else:
                break
        name = self.qualify(target)
        arguments = [*node.args, *keywords.values()]
        if self._dag_call(node):
            return
        kind = self._task_kind(name)
        if kind:
            self._task(node, name, kind, keywords, mapped)
        else:
            if mapped:
                self.reason(
                    "unknown", "uses a mapped task group, which the prototype does not have", node
                )
            self._plain_call(node, target, name, keywords)
        for argument in arguments:
            self.expression(argument.value if isinstance(argument, ast.Starred) else argument)

    def _task(self, node, name, kind, keywords, mapped):
        label, is_sensor, trusted = kind
        features = {k: Counter() for k in FEATURES}
        features["operators"][label] += 1
        if is_sensor:
            features["sensors"][label] += 1
        if mapped:
            features["mapped_tasks"][label] += 1
        found = self.definition(name)
        if label.startswith("@task"):
            for decorator in found[1].decorator_list:
                if isinstance(decorator, ast.Call):
                    keywords = {**self.keywords(decorator), **keywords}
        self._task_features(keywords, features, node)
        dag = self.named.get(dotted(keywords["dag"])) if "dag" in keywords else None
        dag = dag or (self.stack[-1] if self.stack else None)
        if dag:
            for feature, counts in features.items():
                dag.features[feature].update(counts)
        else:
            self.orphans.append((features, self.module.file, node.lineno))
        if not trusted:
            self.reason("unknown", f"{label} comes from code that was not analyzed", node)
        elif found and isinstance(found[1], ast.ClassDef):
            init = next(
                (
                    n
                    for n in found[1].body
                    if isinstance(n, ast.FunctionDef) and n.name == "__init__"
                ),
                None,
            )
            if init:
                self._enter(found[0], init, node)

    def _task_features(self, keywords, features, node):
        for key, feature in (("trigger_rule", "trigger_rules"), ("pool", "pools")):
            if key not in keywords:
                continue
            value = self.const(keywords[key])
            known = isinstance(value, str) and (key == "pool" or value in rules.TRIGGER_RULES)
            features[feature][value if known else "unknown"] += 1
            if not known:
                self.reason("unknown", f"{key} cannot be determined statically", node)
        self._callbacks(keywords, features)
        self._unbuilt(rules.UNBUILT_TASK_ARGUMENTS, keywords, node)

    def _callbacks(self, keywords, features):
        for key in rules.CALLBACKS:
            if self._is_set(keywords.get(key)):
                features["callbacks"][key] += 1

    def _is_set(self, value):
        return value is not None and not (isinstance(value, ast.Constant) and not value.value)

    def _unbuilt(self, arguments, keywords, node):
        for key in arguments:
            if self._is_set(keywords.get(key)):
                self.reason("unknown", f"uses {key}, which the prototype does not have", node)

    def _plain_call(self, node, target, name, keywords):
        if (
            isinstance(target, ast.Attribute)
            and target.attr == "loop"
            and keywords.keys() & {"max_iterations", "until"}
        ):
            return self.reason(
                "unknown", "uses task loops, which no design decision covers yet", node
            )
        if isinstance(target, ast.Call):
            self.expression(target)
            if (self.qualify(target.func) or "").startswith("airflow."):
                return
            return self.reason("unknown", "calls the result of another call", node)
        if name is None:
            root = target
            while isinstance(root, (ast.Attribute, ast.Subscript, ast.Call)):
                root = root.func if isinstance(root, ast.Call) else root.value
            if isinstance(target, ast.Attribute):
                self.expression(target.value)
                why = rules.INPUT_METHODS.get(target.attr)
                if why:
                    self.reason(
                        "needs_inputs",
                        f"reads a {why} (.{target.attr}) while the file is parsed",
                        node,
                    )
            elif isinstance(target, ast.Name):
                self.reason(
                    "unknown", f"calls {target.id}, which cannot be resolved statically", node
                )
            return None
        why = matches(name, rules.INPUT_CALLS)
        if why:
            return self.reason(
                "needs_inputs", f"reads {why} ({name}) while the file is parsed", node
            )
        if name in rules.DYNAMIC_CODE:
            return self.reason("unknown", f"runs dynamic code ({name})", node)
        last = name.rpartition(".")[2]
        if last in rules.INPUT_METHODS:
            return self.reason(
                "needs_inputs",
                f"reads a {rules.INPUT_METHODS[last]} ({name}) while the file is parsed",
                node,
            )
        found = self.definition(name)
        if found:
            if isinstance(found[1], ast.ClassDef):
                init = next(
                    (
                        n
                        for n in found[1].body
                        if isinstance(n, ast.FunctionDef) and n.name == "__init__"
                    ),
                    None,
                )
                return self._enter(found[0], init, node) if init else None
            decorators = [d.func if isinstance(d, ast.Call) else d for d in found[1].decorator_list]
            if any(self.qualify(d) in rules.DAG_DECORATORS for d in decorators):
                return None  # the DAG was recorded where it is defined
            return self._enter(found[0], found[1], node)
        head = name.split(".")[0]
        if (
            name.startswith("<local>.")
            or head == "airflow"
            or hasattr(builtins, head)
            or head in sys.stdlib_module_names
        ):
            return None
        if name.startswith(rules.PURE_PREFIXES):
            return None
        return self.reason("unknown", f"calls {name} from a package that was not analyzed", node)

    def _enter(self, module, function, call):
        """Follow a call into a function of the scanned tree, binding constant arguments."""
        if any(active is function for active in self.calls):
            return self.reason("unknown", f"{function.name} calls itself", call)
        if len(self.calls) >= MAX_CALL_DEPTH or self.entered >= MAX_CALLS:
            return self.reason("unknown", "too many nested calls to follow", call)
        self.entered += 1
        names = [a.arg for a in function.args.posonlyargs + function.args.args]
        names = names[1:] if names[:1] == ["self"] else names
        env = {a.arg: UNRESOLVED for a in ast.walk(function.args) if isinstance(a, ast.arg)}
        defaults = function.args.defaults
        env.update(
            {n: self.const(d) for n, d in zip(names[len(names) - len(defaults) :], defaults)}
        )
        env.update(
            {
                a.arg: self.const(d)
                for a, d in zip(function.args.kwonlyargs, function.args.kw_defaults)
                if d
            }
        )
        if not any(isinstance(a, ast.Starred) for a in call.args):
            env.update({n: self.const(a) for n, a in zip(names, call.args)})
        env.update({k.arg: self.const(k.value) for k in call.keywords if k.arg})
        stored = {
            n.id
            for n in ast.walk(function)
            if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)
        }
        env.update(dict.fromkeys(stored, UNRESOLVED))
        saved = self.env, self.module
        self.env, self.module = env, module
        self.calls.append(function)
        self.body(function.body)
        self.calls.pop()
        self.env, self.module = saved
        return None


def scan_tree(root):
    root = Path(root).resolve()
    project, dags, others = Project(root), [], []
    for path in sorted(
        p
        for p in root.rglob("*")
        if p.is_file()
        and not any(
            part.startswith(".") or part in ("__pycache__", "node_modules")
            for part in p.relative_to(root).parts
        )
    ):
        file = path.relative_to(root).as_posix()
        if path.suffix == ".zip":
            others.append(
                {"file": file, "status": "unknown", "why": "packaged DAGs are not opened"}
            )
        if path.suffix != ".py":
            continue
        try:
            result = Scan(project, path)
        except (SyntaxError, ValueError, RecursionError) as error:
            others.append({"file": file, "status": "unknown", "why": f"cannot be parsed: {error}"})
            continue
        for dag in result.dags:
            dag.entry = file
        dags += result.dags
        if not result.dags:
            source = path.read_bytes()
            doubt = sorted(
                (r for r in result.file_reasons if r.severity == "unknown"), key=lambda r: r.line
            )
            unsure = doubt and b"airflow" in source.lower() and b"dag" in source.lower()
            others.append(
                {
                    "file": file,
                    "status": "unknown" if unsure else "no_dag",
                    "why": f"line {doubt[0].line}: {doubt[0].message}"
                    if unsure
                    else "defines no DAG",
                }
            )
    return dags, others
