"""The Python SDK: authoring, type descriptors, and compiling to the IR the core reads."""

import enum
import importlib
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from ostro import (
    CompileError,
    Limit,
    Ref,
    Retry,
    Table,
    compile_flow,
    container,
    cron,
    daily,
    every,
    flow,
    task,
)
from ostro.__main__ import main
from ostro.compiler import canonical, cron_problem
from ostro.types import accepts, describe

from tests.flows import nightly, sales

PYTHON = Path(__file__).resolve().parent.parent
FIXTURES = PYTHON / "tests" / "fixtures" / "ir"
IMAGE = "sha256:0000"
POOL = "sales-warm"

# The fields of the serde types in the core's IR module, which refuses unknown ones.
FLOW_FIELDS = {
    "format", "id", "namespace", "version", "image", "pool", "params", "schedule", "catch_up",
    "max_active_runs", "max_active_tasks", "tasks",
}  # fmt: skip
TASK_FIELDS = {
    "id", "kind", "entrypoint", "code_hash", "inputs", "after", "rule", "outputs", "retry",
    "timeout_ms", "lease_ms", "limits", "resources", "mode",
}  # fmt: skip
RETRY_FIELDS = {"max_attempts", "delay_ms", "backoff", "max_delay_ms"}


def compile_ir(target, **kwargs):
    return compile_flow(target, image=IMAGE, pool=POOL, **kwargs).ir


def problems(target):
    with unittest.TestCase().assertRaises(CompileError) as caught:
        compile_flow(target, image=IMAGE, pool=POOL)
    return caught.exception.problems


class Example(unittest.TestCase):
    def test_compiles_to_the_checked_in_fixtures(self):
        for module, flow_id in [("sales", "sales_daily"), ("nightly", "nightly")]:
            with tempfile.TemporaryDirectory() as out:
                argv = ["compile", f"tests.flows.{module}", "--image", IMAGE, "--pool", POOL]
                self.assertEqual(main([*argv, "--out", out]), 0)
                written = sorted(path.name for path in Path(out).iterdir())
                self.assertEqual(written, sorted(["limits.json", f"{flow_id}.json"]))
                self.assertEqual(
                    (Path(out) / f"{flow_id}.json").read_bytes(),
                    (FIXTURES / f"{flow_id}.json").read_bytes(),
                )
                limits = json.loads((Path(out) / "limits.json").read_text())
                self.assertEqual(limits, {"crm-db": 10})

    def test_the_second_example_maps_as_written(self):
        ir = compile_ir(nightly.nightly)
        self.assertEqual(
            ir["schedule"],
            {
                "kind": "cron",
                "expression": "30 2 * * mon-fri",
                "tz": "Europe/Berlin",
                "interval": False,
            },
        )
        self.assertEqual(ir["catch_up"], {"all": {"window_ms": 3 * 86_400_000}})
        self.assertEqual(ir["params"], {"day": {"type": {"kind": "date"}, "default": "2026-01-01"}})
        tasks = {t["id"]: t for t in ir["tasks"]}
        self.assertEqual(list(tasks), ["extract", "convert", "announce"])
        convert = tasks["convert"]
        self.assertEqual(convert["kind"], "container")
        self.assertEqual(
            convert["entrypoint"], '["convert", "--from", "/ostro/in", "--to", "/ostro/out"]'
        )
        self.assertEqual(
            convert["inputs"],
            [
                {"name": "rows", "from": {"output": {"task": "extract", "name": "return"}}},
                {"name": "format", "from": {"constant": "parquet"}},
            ],
        )
        self.assertEqual(convert["after"], ["announce"])
        self.assertEqual(tasks["announce"]["outputs"], [])

    def test_a_second_compile_gives_the_same_bytes(self):
        first = canonical(compile_ir(sales.sales_daily))
        self.assertEqual(first, canonical(compile_ir(sales.sales_daily)))

    def test_the_ir_has_exactly_the_fields_the_core_reads(self):
        ir = compile_ir(sales.sales_daily)
        self.assertEqual(set(ir), FLOW_FIELDS)
        self.assertEqual(ir["format"], 2)
        for compiled in ir["tasks"]:
            self.assertEqual(set(compiled), TASK_FIELDS)
            self.assertEqual(set(compiled["retry"]), RETRY_FIELDS)
            for item in compiled["inputs"]:
                self.assertEqual(set(item), {"name", "from"})
                self.assertEqual(len(item["from"]), 1)
                self.assertIn(next(iter(item["from"])), {"param", "output", "constant"})
            for output in compiled["outputs"]:
                self.assertEqual(set(output), {"name", "type", "inline"})
            for use in compiled["limits"]:
                self.assertEqual(set(use), {"name", "weight"})

    def test_the_example_maps_as_written(self):
        tasks = {t["id"]: t for t in compile_ir(sales.sales_daily)["tasks"]}
        self.assertEqual(list(tasks), ["extract", "count", "load"])
        self.assertEqual(tasks["extract"]["entrypoint"], "tests.flows.sales:extract")
        self.assertFalse(tasks["extract"]["outputs"][0]["inline"])
        self.assertTrue(tasks["count"]["outputs"][0]["inline"])
        self.assertEqual(tasks["extract"]["limits"], [{"name": "crm-db", "weight": 1}])
        self.assertEqual(
            tasks["extract"]["retry"],
            {"max_attempts": 3, "delay_ms": 1000, "backoff": 2.0, "max_delay_ms": 3_600_000},
        )
        load = tasks["load"]
        self.assertEqual(
            [item["from"] for item in load["inputs"]],
            [
                {"output": {"task": "extract", "name": "return"}},
                {"param": "day"},
                {"output": {"task": "count", "name": "return"}},
            ],
        )
        self.assertEqual(
            (load["mode"], load["rule"], load["timeout_ms"]), ("pod", "all_done", 3_600_000)
        )
        self.assertEqual(load["resources"], {"cpu": 4, "memory": "8Gi"})
        self.assertEqual((tasks["count"]["mode"], tasks["count"]["lease_ms"]), ("warm", 300_000))


VARIANT = """
from ostro import flow, task

# {comment}


@task
def double(x: int) -> int:
    return x * {factor}


@flow(namespace="n")
def f(x: int) -> None:
    double(x)
"""


class CodeHash(unittest.TestCase):
    def compile_variant(self, comment, factor):
        """Each variant gets a directory of its own, so no cached source or bytecode is reused."""
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        (Path(directory.name) / "variant.py").write_text(
            VARIANT.format(comment=comment, factor=factor)
        )
        sys.modules.pop("variant", None)
        sys.path.insert(0, directory.name)
        try:
            importlib.invalidate_caches()
            module = importlib.import_module("variant")
        finally:
            sys.path.remove(directory.name)
            sys.modules.pop("variant", None)
        ir = compile_ir(module.f)
        return ir["tasks"][0]["code_hash"], ir["version"]

    def test_the_body_changes_the_hash_and_a_comment_elsewhere_does_not(self):
        base = self.compile_variant("one comment", 2)
        self.assertEqual(self.compile_variant("another comment", 2), base)
        body_hash, body_version = self.compile_variant("one comment", 3)
        self.assertNotEqual(body_hash, base[0])
        self.assertNotEqual(body_version, base[1])


class Color(enum.StrEnum):
    RED = "red"
    BLUE = "blue"


@dataclass
class Point:
    x: int
    label: str | None


class Types(unittest.TestCase):
    def test_every_kind_maps_as_specified(self):
        for scalar, kind in [
            (int, "int"), (float, "float"), (str, "str"), (bool, "bool"), (bytes, "bytes"),
            (date, "date"), (datetime, "datetime"), (Decimal, "decimal"), (dict, "json"),
            (dict[str, int], "json"),
        ]:  # fmt: skip
            self.assertEqual(describe(scalar), {"kind": kind}, scalar)
        self.assertEqual(describe(list[int]), {"kind": "list", "item": {"kind": "int"}})
        self.assertEqual(describe(int | None), {"kind": "optional", "of": {"kind": "int"}})
        self.assertEqual(describe(Color), {"kind": "enum", "values": ["red", "blue"]})
        point = {
            "kind": "record",
            "fields": {"x": {"kind": "int"}, "label": {"kind": "optional", "of": {"kind": "str"}}},
        }
        self.assertEqual(describe(Point), point)
        self.assertEqual(
            describe(sales.OrderRow),
            {
                "kind": "record",
                "fields": {"order_id": {"kind": "int"}, "amount": {"kind": "decimal"}},
            },
        )
        self.assertEqual(describe(Table[Point]), {"kind": "table", "columns": point["fields"]})

    def test_unsupported_annotations_are_named(self):
        for wrong in [list, set[int], int | str, Ref[int], Table[int], object]:
            with self.assertRaises(TypeError, msg=wrong):
                describe(wrong)

    def test_accepts(self):
        def table(**columns):
            return {
                "kind": "table",
                "columns": {name: {"kind": kind} for name, kind in columns.items()},
            }

        def enum_of(*values):
            return {"kind": "enum", "values": list(values)}

        int_, float_, str_, json_ = ({"kind": k} for k in ("int", "float", "str", "json"))
        optional_int = {"kind": "optional", "of": int_}
        for reader, writer, expected in [
            (int_, int_, True),
            (int_, str_, False),
            (float_, int_, True),
            (int_, float_, False),
            (optional_int, int_, True),
            (optional_int, optional_int, True),
            (int_, optional_int, False),
            (enum_of("a", "b"), enum_of("a"), True),
            (enum_of("a"), enum_of("a", "b"), False),
            (enum_of("a"), str_, False),
            (json_, table(a="int"), True),
            ({"kind": "list", "item": float_}, {"kind": "list", "item": int_}, True),
            ({"kind": "list", "item": int_}, {"kind": "list", "item": str_}, False),
            (table(a="int"), table(a="int", extra="str"), True),
            (table(a="int", b="str"), table(a="int"), False),
            (table(a="float"), table(a="int"), True),
            (table(a="int"), {"kind": "record", "fields": {"a": int_}}, False),
        ]:
            self.assertEqual(accepts(reader, writer), expected, (reader, writer))


@task
def number() -> int:
    return 1


@task
def text() -> str:
    return "a"


@task
def table_out() -> Ref[Table[Point]]:
    raise NotImplementedError


@task
def wants_int(n: int) -> None:
    del n


@task
def wants_table(rows: Ref[Table[Point]]) -> None:
    del rows


@task
def wants_inline_table(rows: Table[Point]) -> None:
    del rows


@task
def nothing() -> None:
    pass


@task
def unannotated(n):
    return n


class Errors(unittest.TestCase):
    def test_a_missing_annotation(self):
        @flow(namespace="n")
        def missing() -> None:
            unannotated(number())

        found = problems(missing)
        self.assertIn(
            "flow `missing`, task `unannotated`, parameter `n`: no type annotation", found
        )
        self.assertIn(
            "flow `missing`, task `unannotated`: the return type is not annotated "
            "(`-> None` if it returns nothing)",
            found,
        )

    def test_a_type_mismatch_on_an_edge_names_flow_task_parameter_and_both_types(self):
        @flow(namespace="n")
        def mismatch() -> None:
            wants_int(text())

        self.assertEqual(
            problems(mismatch),
            [
                "flow `mismatch`, task `wants_int`, parameter `n`: "
                "expects int but task `text` gives str"
            ],
        )

    def test_a_ref_against_an_inline_value_and_the_reverse(self):
        @flow(namespace="n")
        def mixed() -> None:
            wants_table(wants_inline_table(table_out()))

        found = problems(mixed)
        self.assertEqual(len(found), 2, found)
        self.assertIn(
            "flow `mixed`, task `wants_inline_table`, parameter `rows`: expects "
            "table(x: int, label: str | None) but task `table_out` gives "
            "Ref[table(x: int, label: str | None)]",
            found[0],
        )
        self.assertIn("task `wants_inline_table` returns nothing", found[1])

    def test_a_handle_used_in_if_says_control_flow_must_be_declared(self):
        @flow(namespace="n")
        def branching(flag: bool) -> None:
            if number():
                wants_int(1)
            del flag

        [found] = problems(branching)
        self.assertIn("flow `branching`: `if`", found)
        self.assertIn("Control flow must be declared", found)
        self.assertIn("(line ", found)

    def test_loops_len_and_arithmetic_on_handles_are_refused(self):
        def body(use):
            @flow(namespace="n")
            def misuse(x: int) -> None:
                use(x)

            return misuse

        for use in [lambda x: [*x], len, lambda x: x + 1, lambda x: x == 1, lambda x: f"{x}", str]:
            [found] = problems(body(use))
            self.assertIn("Control flow must be declared", found)

    def test_one_limit_name_with_two_capacities(self):
        @task(limits=[Limit("db", capacity=1)])
        def first() -> None:
            pass

        @task(limits=[Limit("db", capacity=2).use(2)])
        def second() -> None:
            pass

        @flow(namespace="n")
        def limited() -> None:
            first()
            second()

        self.assertEqual(
            problems(limited), ["flow `limited`: limit `db` is declared with capacities 1 and 2"]
        )

    def test_a_scheduled_flow_with_a_required_parameter(self):
        @flow(namespace="n", schedule=daily(at="03:00"))
        def scheduled(day: date, size: int = 3) -> None:
            wants_int(size)
            del day

        [found] = problems(scheduled)
        self.assertIn(
            "flow `scheduled`, parameter `day`: a scheduled flow gets no parameters", found
        )

    def test_a_bad_cron(self):
        @flow(namespace="n", schedule=cron("61 * * * *", tz="Europe/Nowhere"))
        def bad() -> None:
            nothing()

        self.assertEqual(
            problems(bad),
            [
                "flow `bad`: cron `61 * * * *`: `61` is not understood",
                "flow `bad`: unknown time zone `Europe/Nowhere`",
            ],
        )

    def test_cron_follows_the_grammar_of_the_core(self):
        # The expressions the core's own schedule test refuses and accepts.
        for wrong in [
            "", "* * * *", "* * * * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *",
            "* * * * 8", "*/0 * * * *", "a * * * *", "+5 * * * *", "1- * * * *", ", * * * *",
            "* * * * 5#6", "@daily",
        ]:  # fmt: skip
            self.assertIsNotNone(cron_problem(wrong), wrong)
        for right in [
            "0 0 31 2 *",
            "*/15 9-17 * * mon-fri",
            "0 0 L * *",
            "0 3 * * 5#3",
            "5/10 22-2 * jan,dec 0,7",
        ]:
            self.assertIsNone(cron_problem(right), right)

    def test_bad_ids(self):
        @flow(namespace="n")
        def ids() -> None:
            nothing.named("has space")()
            nothing.named("x")()
            nothing.named("x")()

        found = problems(ids)
        self.assertIn("flow `ids`, task `has space`: the id must be 1 to 250 letters", found[0])
        self.assertIn("flow `ids`, task `x`: the id is used by more than one task", found[1])

    def test_every_problem_is_reported_together(self):
        @flow(namespace="n", schedule=cron("bad"), max_active_runs=0)
        def many(day: date) -> None:
            wants_int(text())
            unannotated(day)

        self.assertEqual(len(problems(many)), 6, problems(many))

    def test_a_cycle_through_after(self):
        @flow(namespace="n")
        def cycle() -> None:
            first = number()
            second = wants_int(first)
            first.after(second)

        self.assertEqual(
            problems(cycle),
            ["flow `cycle`: tasks wait for each other in a cycle: number -> wants_int -> number"],
        )

    def test_a_schedule_that_is_not_one(self):
        @flow(namespace="n", schedule="0 3 * * *")
        def airflow_style() -> None:
            nothing()

        self.assertEqual(
            problems(airflow_style),
            [
                "flow `airflow_style`: schedule must come from cron(), daily() or every(), "
                "not '0 3 * * *'"
            ],
        )

    def test_a_constant_for_a_ref_parameter(self):
        @flow(namespace="n")
        def constant_ref() -> None:
            wants_table([])

        self.assertEqual(
            problems(constant_ref),
            [
                "flow `constant_ref`, task `wants_table`, parameter `rows`: expects "
                "Ref[table(x: int, label: str | None)], which only a task's output can give"
            ],
        )

    def test_durations_the_core_would_refuse(self):
        @task(lease=timedelta(0), timeout=timedelta(days=4000), retry=Retry(max_attempts=0))
        def odd() -> None:
            pass

        @flow(namespace="n", catch_up=timedelta(0))
        def durations() -> None:
            odd()

        found = problems(durations)
        self.assertEqual(len(found), 4, found)
        self.assertIn("flow `durations`, task `odd`: max_attempts must be positive, not 0", found)
        self.assertIn("flow `durations`, task `odd`: lease must be between 1 ms", found[2])
        self.assertIn("flow `durations`, task `odd`: timeout must be between 1 ms", found[1])
        self.assertIn("flow `durations`: the catch_up window must be between 1 ms", found[3])


class Graph(unittest.TestCase):
    def test_an_order_only_dependency_lands_in_after(self):
        @flow(namespace="n")
        def ordered() -> None:
            first = nothing()
            nothing().after(first)

        tasks = compile_ir(ordered)["tasks"]
        self.assertEqual(
            [(t["id"], t["after"], t["inputs"]) for t in tasks],
            [("nothing", [], []), ("nothing_2", ["nothing"], [])],
        )

    def test_a_task_used_twice_gets_distinct_ids(self):
        @flow(namespace="n")
        def twice(n: int) -> None:
            wants_int(n)
            wants_int(n)
            wants_int.named("third")(n)

        ids = [t["id"] for t in compile_ir(twice)["tasks"]]
        self.assertEqual(ids, ["wants_int", "wants_int_2", "third"])

    def test_a_task_called_outside_a_flow_runs(self):
        self.assertEqual(number(), 1)
        self.assertEqual(sales.sales_daily.fn.__name__, "sales_daily")

    def test_constants_and_parameters(self):
        @task
        def takes(day: date, amount: Decimal, when: datetime, n: int, color: Color) -> None:
            del day, amount, when, n, color

        @flow(namespace="n")
        def constants(n: int = 5) -> None:
            takes(
                date(2026, 1, 2), Decimal("1.50"), datetime(2026, 1, 2, 3, tzinfo=UTC), n, Color.RED
            )

        ir = compile_ir(constants)
        self.assertEqual(ir["params"], {"n": {"type": {"kind": "int"}, "default": 5}})
        self.assertEqual(
            [item["from"] for item in ir["tasks"][0]["inputs"]],
            [
                {"constant": "2026-01-02"},
                {"constant": "1.50"},
                {"constant": "2026-01-02T03:00:00+00:00"},
                {"param": "n"},
                {"constant": "red"},
            ],
        )

    def test_a_container_task(self):
        transform = container(
            image="registry.example/transform@sha256:1111",
            command=["transform", "--in", "/ostro/in"],
            inputs={"rows": Ref[Table[Point]]},
            output=Ref[Table[Point]],
        )

        @flow(namespace="n")
        def contained() -> None:
            wants_table(transform(table_out()))

        compiled = compile_ir(contained)["tasks"][1]
        self.assertEqual(compiled["id"], "container")
        self.assertEqual(compiled["kind"], "container")
        self.assertEqual(compiled["entrypoint"], '["transform", "--in", "/ostro/in"]')
        self.assertEqual(compiled["outputs"][0]["inline"], False)
        with self.assertRaises(TypeError):
            transform(None)

    def test_schedules(self):
        cases = [
            (
                cron("0 3 * * *", tz="UTC"),
                {"kind": "cron", "expression": "0 3 * * *", "tz": "UTC", "interval": False},
            ),
            (
                daily(at="03:30", tz="Europe/Berlin"),
                {
                    "kind": "cron",
                    "expression": "30 3 * * *",
                    "tz": "Europe/Berlin",
                    "interval": False,
                },
            ),
            (
                every(timedelta(hours=1)),
                {"kind": "every", "ms": 3_600_000, "anchor": 0, "interval": False},
            ),
            (
                every(timedelta(minutes=30), anchor=datetime(2026, 1, 1, tzinfo=UTC)),
                {"kind": "every", "ms": 1_800_000, "anchor": 1_767_225_600_000, "interval": False},
            ),
        ]
        for schedule, expected in cases:

            @flow(namespace="n", schedule=schedule, catch_up=timedelta(days=1))
            def scheduled() -> None:
                nothing()

            ir = compile_ir(scheduled)
            self.assertEqual(ir["schedule"], expected)
            self.assertEqual(ir["catch_up"], {"all": {"window_ms": 86_400_000}})


class Cli(unittest.TestCase):
    def run_cli(self, module, out, path):
        env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(PYTHON), path])}
        return subprocess.run(
            [
                sys.executable,
                "-m",
                "ostro",
                "compile",
                module,
                "--image",
                IMAGE,
                "--pool",
                POOL,
                "--out",
                out,
            ],
            capture_output=True,
            text=True,
            env=env,
            cwd=path,
            check=False,
        )

    def test_writes_a_file_per_flow_and_the_limits(self):
        with tempfile.TemporaryDirectory() as out:
            result = self.run_cli("tests.flows.sales", out, str(PYTHON))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(
                sorted(p.name for p in Path(out).iterdir()), ["limits.json", "sales_daily.json"]
            )

    def test_exits_1_with_every_problem_of_a_bad_module(self):
        source = textwrap.dedent("""
            from ostro import flow, task

            @task
            def one() -> str:
                return "1"

            @task
            def two(n: int) -> None:
                pass

            @flow(namespace="n")
            def good() -> None:
                one()

            @flow(namespace="n")
            def bad() -> None:
                two(one())

            @flow(namespace="n")
            def worse(x) -> None:
                two(x)
        """)
        with tempfile.TemporaryDirectory() as path, tempfile.TemporaryDirectory() as out:
            (Path(path) / "broken.py").write_text(source)
            result = self.run_cli("broken", out, path)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(
                result.stderr.splitlines(),
                [
                    "flow `bad`, task `two`, parameter `n`: expects int but task `one` gives str",
                    "flow `worse`, parameter `x`: no type annotation",
                ],
            )
            self.assertEqual(list(Path(out).iterdir()), [], "nothing is written when a flow fails")


if __name__ == "__main__":
    unittest.main()
