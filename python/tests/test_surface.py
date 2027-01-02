"""What the SDK shows its users: the names they import and how they call them.

Flows that people have written depend on every line here. A change to this file is a change for
them: a new name or a new parameter with a default adds to it, anything else breaks their code.
"""

import inspect
import unittest

import ostro
import ostro.testing
from ostro import authoring

NAMES = {
    "ostro": [
        "CompileError",
        "Compiled",
        "Connection",
        "Context",
        "Limit",
        "Ref",
        "Retry",
        "Schema",
        "Table",
        "after",
        "compile_flow",
        "connection",
        "container",
        "context",
        "cron",
        "daily",
        "every",
        "flow",
        "secret",
        "task",
    ],
    "ostro.testing": ["LocalError", "Outcome", "Run", "run"],
}

# A parameter as its name; `=` after one that may be left out, `*` before one given by name only,
# `/` before one given by position only, `*args:` and `**` before those that take the rest.
CALLS = {
    "ostro.CompileError": ["problems"],
    "ostro.Compiled": ["ir", "limits", "sources"],
    "ostro.Connection": ["type", "host", "port", "login", "password", "schema", "extra"],
    "ostro.Context": ["attempt", "idempotency_key", "partition", "params"],
    "ostro.Limit": ["name", "capacity"],
    "ostro.Retry": ["max_attempts=", "delay=", "backoff=", "max_delay="],
    "ostro.after": ["downstream", "*args:upstream"],
    "ostro.compile_flow": ["target", "*image", "*pool"],
    "ostro.connection": ["name"],
    "ostro.container": ["*command", "*inputs", "*output=", "*image=", "*name=", "**options"],
    "ostro.context": [],
    "ostro.cron": ["expression", "*tz="],
    "ostro.daily": ["*at=", "*tz="],
    "ostro.every": ["interval", "*anchor="],
    "ostro.flow": [
        "*namespace",
        "*schedule=",
        "*max_active_runs=",
        "*max_active_tasks=",
        "*catch_up=",
    ],
    "ostro.secret": ["name"],
    "ostro.task": ["/fn=", "**options"],
    "ostro.testing.Outcome": ["state", "attempts", "reason", "cause", "printed", "_read"],
    "ostro.testing.Run": ["end", "tasks", "path", "text", "facts"],
    "ostro.testing.run": ["flow", "*params=", "*partition=", "*secrets=", "*timeout="],
}

# What `@task(...)` and `container(...)` take by name.
TASK_OPTIONS = ["lease", "limits", "mode", "resources", "retry", "rule", "secrets", "timeout"]

MARK = {
    inspect.Parameter.POSITIONAL_ONLY: "/",
    inspect.Parameter.POSITIONAL_OR_KEYWORD: "",
    inspect.Parameter.KEYWORD_ONLY: "*",
    inspect.Parameter.VAR_POSITIONAL: "*args:",
    inspect.Parameter.VAR_KEYWORD: "**",
}


def call(target: object) -> list[str]:
    parameters = inspect.signature(target).parameters.values()
    return [
        MARK[parameter.kind]
        + parameter.name
        + ("=" if parameter.default is not parameter.empty else "")
        for parameter in parameters
    ]


class Surface(unittest.TestCase):
    def test_the_names_a_flow_may_import_are_these(self):
        self.assertEqual({"ostro": ostro.__all__, "ostro.testing": ostro.testing.__all__}, NAMES)
        for module in (ostro, ostro.testing):
            for name in module.__all__:
                getattr(module, name)

    def test_each_is_called_as_before(self):
        modules = {"ostro": ostro, "ostro.testing": ostro.testing}
        found = {}
        for path in CALLS:
            module, _, name = path.rpartition(".")
            found[path] = call(getattr(modules[module], name))
        self.assertEqual(found, CALLS)

    def test_a_task_takes_these_options(self):
        self.assertEqual(sorted(authoring.TaskOptions.__annotations__), TASK_OPTIONS)


if __name__ == "__main__":
    unittest.main()
