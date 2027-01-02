"""The Python SDK: authoring, type descriptors, and compiling to the IR the core reads.

Tasks are defined at module level: the compiler refuses tasks the runner could not import.
"""

import contextlib
import enum
import functools
import hashlib
import importlib
import inspect
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import typing
import unittest
import unittest.mock
import zipfile
from dataclasses import FrozenInstanceError, dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from ostro import (
    CompileError,
    Limit,
    Ref,
    Retry,
    Schema,
    Table,
    after,
    compile_flow,
    container,
    cron,
    daily,
    every,
    flow,
    task,
)
from ostro.__main__ import MOST_SOURCE_BYTES, main, write_code
from ostro.code import MOST_BYTES, MOST_FILES, pack
from ostro.compiler import MAX_TASKS, canonical
from ostro.schedule import cron_problem
from ostro.types import UnsupportedTypeError, accepts, describe, fits, mismatch, unref

from tests.flows import hourly, nightly, sales, typed, with_secrets

PYTHON = Path(__file__).resolve().parent.parent
FIXTURES = PYTHON / "tests" / "fixtures" / "ir"
IMAGE = "sha256:0000"
POOL = "sales-warm"
EXAMPLES = [
    ("sales", "sales_daily"),
    ("nightly", "nightly"),
    ("hourly", "hourly"),
    ("with_secrets", "reads_secrets"),
]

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
# Where a task call is, as messages give it.
LOCATION = re.compile(r" \(\w+\.py:\d+\)")


def compile_ir(target):
    return compile_flow(target, image=IMAGE, pool=POOL).ir


def located_problems(target):
    with unittest.TestCase().assertRaises(CompileError) as caught:
        compile_flow(target, image=IMAGE, pool=POOL)
    return caught.exception.problems


def problems(target):
    """The problems without the call sites, which move when this file is edited."""
    return [LOCATION.sub("", problem) for problem in located_problems(target)]


def cli(module, out, cwd, env=None):
    path = os.pathsep.join([str(PYTHON), str(cwd)])
    argv = ["compile", module, "--image", IMAGE, "--pool", POOL, "--out", str(out)]
    return subprocess.run(
        [sys.executable, "-m", "ostro", *argv],
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": path, **(env or {})},
        cwd=cwd,
        check=False,
    )


class Example(unittest.TestCase):
    def test_compiles_to_the_checked_in_fixtures(self):
        for module, flow_id in EXAMPLES:
            with tempfile.TemporaryDirectory() as out:
                argv = ["compile", f"tests.flows.{module}", "--image", IMAGE, "--pool", POOL]
                self.assertEqual(main([*argv, "--out", out]), 0)
                written = sorted(path.name for path in Path(out).iterdir())
                self.assertEqual(written, sorted(["limits.json", "source", f"{flow_id}.json"]))
                self.assertEqual(
                    (Path(out) / f"{flow_id}.json").read_bytes(),
                    (FIXTURES / f"{flow_id}.json").read_bytes(),
                    module,
                )
        self.assertEqual(
            sorted(p.name for p in FIXTURES.iterdir()), sorted(f"{f}.json" for _, f in EXAMPLES)
        )

    def test_processes_with_other_hash_seeds_give_the_same_bytes(self):
        outputs = []
        for seed in ("1", "99"):
            with tempfile.TemporaryDirectory() as out:
                result = cli("tests.flows.hourly", out, PYTHON, {"PYTHONHASHSEED": seed})
                self.assertEqual(result.returncode, 0, result.stderr)
                outputs.append((Path(out) / "hourly.json").read_bytes())
        self.assertEqual(outputs[0], outputs[1])
        self.assertEqual(outputs[0], (FIXTURES / "hourly.json").read_bytes())

    def test_a_second_compile_in_one_process_gives_the_same_bytes(self):
        first = canonical(compile_ir(sales.sales_daily))
        self.assertEqual(first, canonical(compile_ir(sales.sales_daily)))

    def test_the_ir_has_exactly_the_fields_the_core_reads(self):
        for target in (
            sales.sales_daily,
            nightly.nightly,
            hourly.hourly,
            with_secrets.reads_secrets,
        ):
            ir = compile_ir(target)
            self.assertEqual(set(ir), FLOW_FIELDS)
            self.assertEqual(ir["format"], 2)
            for compiled in ir["tasks"]:
                # The field is there only for a task that has some: an older core refuses it.
                secret = (
                    {"secrets"}
                    if compiled["id"] == "extract" and "crm" in str(compiled.get("secrets"))
                    else set()
                )
                self.assertEqual(set(compiled), TASK_FIELDS | secret)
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
            convert["entrypoint"],
            '{"image": "registry.example/convert@sha256:1111", '
            '"command": ["convert", "--from", "/ostro/in", "--to", "/ostro/out"]}',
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

    def test_the_third_example_maps_as_written(self):
        ir = compile_ir(hourly.hourly)
        self.assertEqual(
            ir["schedule"],
            {"kind": "every", "ms": 3_600_000, "anchor": 1_767_225_600_000, "interval": False},
        )
        self.assertEqual(ir["catch_up"], "latest")
        self.assertEqual(
            ir["params"], {"level": {"type": {"kind": "enum", "values": [1, 2]}, "default": 1}}
        )
        sample, report = ir["tasks"]
        self.assertEqual(
            [item["from"] for item in sample["inputs"]],
            [
                {"param": "level"},
                {"constant": {"start_hour": 0, "end_hour": None}},
                {"constant": ["a", "b"]},
            ],
        )
        self.assertEqual(report["inputs"][1], {"name": "limit", "from": {"constant": 2}})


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


class Source(unittest.TestCase):
    """What `compile` leaves beside a description for `put-flow` to publish."""

    def compile_module(self, source, returncode=0):
        """A module of its own compiled by the command: the result, and the directory written."""
        path, out = tempfile.TemporaryDirectory(), tempfile.TemporaryDirectory()
        self.addCleanup(path.cleanup)
        self.addCleanup(out.cleanup)
        (Path(path.name) / "module_under_test.py").write_text(source, encoding="utf-8")
        result = cli("module_under_test", out.name, path.name)
        self.assertEqual(result.returncode, returncode, result.stderr)
        return result, Path(out.name)

    def files(self, out):
        return {path.name: path.read_bytes() for path in (out / "source").iterdir()}

    def test_the_text_that_was_hashed_is_written_under_its_hash(self):
        with tempfile.TemporaryDirectory() as out:
            result = cli("tests.flows.typed", out, PYTHON)
            self.assertEqual((result.returncode, result.stderr), (0, ""))
            tasks = compile_ir(typed.typed)["tasks"]
            of_python = [task for task in tasks if task["kind"] == "python"]
            self.assertLess(len(of_python), len(tasks), "the example has a container task too")
            expected = {}
            for task_ir in of_python:
                function = getattr(typed, task_ir["entrypoint"].split(":")[1]).fn
                text = inspect.getsource(function).encode()
                self.assertEqual(hashlib.sha256(text).hexdigest(), task_ir["code_hash"])
                expected[f"{task_ir['code_hash']}.py"] = text
            self.assertEqual(self.files(Path(out)), expected)

    def test_two_tasks_of_one_function_give_one_file(self):
        _, out = self.compile_module(
            "from ostro import flow, task\n\n\n@task\ndef one() -> None:\n    pass\n\n\n"
            '@flow(namespace="n")\ndef f() -> None:\n    one()\n    one()\n'
        )
        [name] = self.files(out)
        tasks = json.loads((out / "f.json").read_bytes())["tasks"]
        self.assertEqual([f"{task['code_hash']}.py" for task in tasks], [name, name])

    def test_a_function_whose_source_cannot_be_read_is_a_compile_error(self):
        result, out = self.compile_module(
            "from ostro import flow, task\n\n"
            'exec("@task\\ndef made() -> None:\\n    pass\\n")\n\n\n'
            '@flow(namespace="n")\ndef f() -> None:\n    made()\n',
            returncode=1,
        )
        self.assertIn("the source cannot be read", result.stderr)
        self.assertEqual(list(out.iterdir()), [], "nothing is written")

    def test_a_function_over_the_limit_is_said_and_not_written(self):
        def function(name, filler):
            return f'@task\ndef {name}() -> None:\n    """{filler}"""\n'

        room = MOST_SOURCE_BYTES - len(function("fits", ""))
        # One byte more than fits, in two-byte characters: what is limited is bytes, not characters.
        over = "\u00e9" * ((room + 2) // 2)
        self.assertGreater(len(function("over", over).encode()), MOST_SOURCE_BYTES)
        self.assertLess(len(function("over", over)), MOST_SOURCE_BYTES)
        result, out = self.compile_module(
            "from ostro import flow, task\n\n\n"
            + function("fits", "x" * room)
            + "\n\n"
            + function("over", over)
            + '\n\n@flow(namespace="n")\ndef f() -> None:\n    fits()\n    over()\n'
        )
        fits_ir, over_ir = json.loads((out / "f.json").read_bytes())["tasks"]
        self.assertEqual(list(self.files(out)), [f"{fits_ir['code_hash']}.py"])
        self.assertEqual(len(self.files(out)[f"{fits_ir['code_hash']}.py"]), MOST_SOURCE_BYTES)
        self.assertEqual(len(over_ir["code_hash"]), 64, "the description has its hash all the same")
        [line] = result.stderr.splitlines()
        self.assertRegex(
            line, r"^flow `f`, task `over`: its source is \d+ bytes, more than 1048576, so it is "
        )


class Color(enum.StrEnum):
    RED = "red"
    BLUE = "blue"


class Rank(enum.IntEnum):
    ONE = 1
    TWO = 2


class Shape(enum.Enum):
    ROUND = 1
    SQUARE = 2


class Flag(enum.Enum):
    ON = True


class Scale(enum.Enum):
    ONE = 1.0


class OfSets(enum.Enum):
    ONE = frozenset({1})


class OfNan(enum.Enum):
    NOT_A_NUMBER = float("nan")


class OfInf(enum.Enum):
    UP = float("inf")


class OfObjects(enum.Enum):
    ANY = object()


@dataclass
class Point:
    x: int
    label: str | None


@dataclass
class Labelled:
    x: str


class Tree(Schema):
    name: str
    kids: "list[Tree]"


class Size(Schema):
    width: int
    height: float


@dataclass(frozen=True)
class FrozenSize(Schema):
    width: int
    height: float


def table(**columns):
    return {"kind": "table", "columns": {name: {"kind": kind} for name, kind in columns.items()}}


class Types(unittest.TestCase):
    def test_every_kind_maps_as_specified(self):
        for scalar, kind in [
            (int, "int"), (float, "float"), (str, "str"), (bool, "bool"), (bytes, "bytes"),
            (date, "date"), (datetime, "datetime"), (Decimal, "decimal"), (dict, "json"),
            (dict[str, int], "json"), (dict[str, object], "json"), (dict[str, typing.Any], "json"),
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
        for wrong in [
            list,
            set[int],
            int | str,
            Ref[int],
            Table[int],
            object,
            dict[str, set[int]],
            dict[int, str],
        ]:
            with self.assertRaises(TypeError, msg=wrong):
                describe(wrong)

    def test_ref_takes_exactly_one_type(self):
        # Python accepts any number of arguments to the alias; only a type checker counts them.
        with self.assertRaisesRegex(UnsupportedTypeError, "Ref takes exactly one type"):
            unref(Ref[int, str])

        @flow(namespace="n")
        def two() -> None:
            two_refs()

        self.assertEqual(
            problems(two),
            ["flow `two`, task `two_refs`: `Ref[int, str]`: Ref takes exactly one type"],
        )

    def test_a_record_that_contains_itself_is_refused(self):
        with self.assertRaisesRegex(UnsupportedTypeError, "record `Tree` contains itself"):
            describe(Tree)

    def test_accepts(self):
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

    def test_an_enum_value_is_one_of_the_values_by_kind_as_the_reader_has_it(self):
        def enum_of(*values):
            return {"kind": "enum", "values": list(values)}

        # `True == 1` and `1 == 1.0` in Python, but the runner's reader refuses `true` for 1 and
        # 1 for 1.0.
        for reader, writer, expected in [
            (enum_of(1, 2), enum_of(1), True),
            (enum_of(1), enum_of(True), False),
            (enum_of(1.0), enum_of(1), False),
            (enum_of(1), enum_of(1.0), False),
            (enum_of(0), enum_of(False), False),
            (enum_of(True), enum_of(True), True),
        ]:
            self.assertEqual(accepts(reader, writer), expected, (reader, writer))
        self.assertEqual(
            mismatch(enum_of(1), enum_of(True)), "value True is not one of the expected values"
        )
        for annotation, value, why in [
            (Shape, 1, None),
            (Shape, Shape.ROUND, None),
            (Shape, True, "True is not a member"),
            (Scale, 1, "1 is not a member"),
            (Scale, 1.0, None),
            (Flag, 1, "1 is not a member"),
        ]:
            self.assertEqual(fits(describe(annotation), value), why, (annotation, value))

    def test_a_mismatch_names_the_column(self):
        reader = table(id="int", name="str", amount="float")
        self.assertEqual(
            mismatch(reader, table(id="int", name="str", amount="decimal", extra="float")),
            "column `amount`: expected float, got decimal",
        )
        self.assertEqual(
            mismatch(reader, table(id="int", amount="float")), "column `name` is missing"
        )
        listed = {"kind": "list", "item": describe(Point)}
        self.assertEqual(
            mismatch(listed, {"kind": "list", "item": describe(Labelled)}),
            "list item: field `x`: expected int, got str",
        )

    def test_a_frozen_schema_record_works(self):
        size = FrozenSize(width=1, height=2.5)
        with self.assertRaises(FrozenInstanceError):
            size.width = 2
        self.assertEqual(hash(size), hash(FrozenSize(width=1, height=2.5)))
        self.assertEqual(
            describe(FrozenSize),
            {"kind": "record", "fields": {"width": {"kind": "int"}, "height": {"kind": "float"}}},
        )
        self.assertEqual(Size(width=1, height=2).width, 1)

    def test_constants_fit_or_say_why(self):
        for annotation, value, why in [
            (int, 3, None),
            (int, True, "expected int, got bool"),
            (int, "3", "expected int, got str"),
            (float, 3, None),
            (date, datetime(2026, 1, 1), "expected date, got datetime"),
            (int | None, None, None),
            (list[int], [1, "a"], "item 1: expected int, got str"),
            (Shape, Shape.ROUND, None),
            (Shape, 3, "3 is not a member"),
            (Point, Point(1, None), None),
            (Point, {"x": 1}, None),
            (Point, {"label": "a"}, "field `x` is missing"),
            (str, Color.RED, None),
            (int, Rank.TWO, None),
            (float, Rank.TWO, None),
            (int, Shape.ROUND, "expected int, got Shape"),
            (FrozenSize, FrozenSize(width=1, height=2.5), None),
            (Size, Size(width=1, height=2), None),
            (Table[Point], [], "a table cannot be a constant"),
        ]:
            self.assertEqual(fits(describe(annotation), value), why, (annotation, value))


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
def inline_table_out() -> Table[Point]:
    raise NotImplementedError


@task
def wants_int(n: int) -> None:
    del n


@task
def wants_str(s: str) -> None:
    del s


@task
def wants_table(rows: Ref[Table[Point]]) -> None:
    del rows


@task
def wants_labelled(rows: Ref[Table[Labelled]]) -> None:
    del rows


@task
def two_refs() -> Ref[int, str]:
    raise NotImplementedError


@task
def wants_inline_table(rows: Table[Point]) -> None:
    del rows


@task
def nothing() -> None:
    pass


@task
def unannotated(n):
    return n


@task
async def later() -> None:
    pass


@task
def generated() -> None:
    yield


@task
def gives_bytes() -> bytes:
    return b""


@task
def takes_bytes(data: bytes) -> None:
    pass


@task
def keyed_by_int(table: dict[int, str]) -> None:
    pass


@task
def gives_sets() -> OfSets:
    raise NotImplementedError


@task
def gives_nan() -> OfNan:
    raise NotImplementedError


@task
def takes_inf(value: OfInf) -> None:
    pass


@task
def gives_objects() -> OfObjects:
    raise NotImplementedError


@task
def by_day(days: dict[str, date]) -> None:
    pass


@task
def takes(day: date, amount: Decimal, when: datetime, n: int, color: Color) -> None:
    del day, amount, when, n, color


@task
def wants_point(point: Point, size: Size, shape: Shape) -> None:
    del point, size, shape


@task(limits=[Limit("db", capacity=1)])
def first_db() -> None:
    pass


@task(limits=[Limit("db", capacity=2).use(2)])
def second_db() -> None:
    pass


@task(limits=[Limit("small", capacity=1).use(5)])
def too_heavy() -> None:
    pass


@task(lease=timedelta(0), timeout=timedelta(days=4000), retry=Retry(max_attempts=0))
def odd_durations() -> None:
    pass


@task(retry=Retry(max_attempts=1.5, backoff=0.5), limits=[Limit("x", capacity="10").use(True)])
def odd_numbers() -> None:
    pass


@task(retry=Retry(delay=5, max_delay="soon"))
def odd_delay() -> None:
    pass


@task(retry=Retry(max_attempts=2**40), timeout=60)
def huge_numbers() -> None:
    pass


@task(retry=3, limits=Limit("x", 1), resources=[1], mode="hot", retires=2)
def odd_options() -> None:
    pass


def plain_decorator(fn):
    def wrapper(*args, **kwargs):
        return fn(*args, **kwargs)

    return wrapper


def wrapping_decorator(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        return fn(*args, **kwargs)

    return wrapper


@task
@plain_decorator
def hidden(n: int) -> int:
    return n


@task
@wrapping_decorator
def wrapped(n: int) -> int:
    return n


@task
def recursive(tree: Tree) -> None:
    del tree


def make_local_task():
    @task
    def local() -> None:
        pass

    return local


local_task = make_local_task()
SCRIPT: dict[str, object] = {"__name__": "__main__", "task": task}
exec("@task\ndef in_a_script() -> None:\n    pass\n", SCRIPT)
script_task = SCRIPT["in_a_script"]


# Handles kept from one flow body and used in another: the classic way is a module global.
KEPT = []


@flow(namespace="n")
def keeps(day: date) -> None:
    KEPT.extend([text(), day])


def container_flow(contained):
    @flow(namespace="n")
    def contains() -> None:
        contained()

    return contains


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

    def test_tasks_the_runner_cannot_call_or_values_without_a_json_form(self):
        @flow(namespace="n")
        def unrunnable() -> None:
            later()
            generated()
            takes_bytes(gives_bytes())
            keyed_by_int({1: "a"})
            by_day({"a": date(2026, 1, 1)})

        self.assertCountEqual(
            problems(unrunnable),
            [
                "flow `unrunnable`, task `later`: a task is a plain function; "
                "`async def` and generators are not supported",
                "flow `unrunnable`, task `generated`: a task is a plain function; "
                "`async def` and generators are not supported",
                "flow `unrunnable`, task `gives_bytes`: bytes have no JSON form yet, so they "
                "cannot be passed inline",
                "flow `unrunnable`, task `takes_bytes`, parameter `data`: bytes have no JSON form "
                "yet, so they cannot be passed inline",
                "flow `unrunnable`, task `keyed_by_int`, parameter `table`: `dict[int, str]`: "
                "JSON keys are strings, so a mapping's keys must be `str`",
            ],
        )

    def test_enum_values_without_a_json_form_are_problems_that_name_the_task_and_the_value(self):
        @flow(namespace="n")
        def odd_values() -> None:
            gives_sets()
            gives_nan()
            takes_inf(number())
            gives_objects()

        found = problems(odd_values)
        self.assertEqual(len(found), 4, found)
        for task_name, value in [
            ("gives_sets", "frozenset({1})"),
            ("gives_nan", "nan"),
            ("takes_inf", "inf"),
            ("gives_objects", "<object object at "),
        ]:
            [problem] = [text for text in found if f"task `{task_name}`" in text]
            self.assertIn(f"enum value {value}", problem)
            self.assertIn("no JSON form", problem)

    def test_a_type_mismatch_names_flow_task_call_site_parameter_and_both_types(self):
        @flow(namespace="n")
        def mismatched() -> None:
            wants_int(text())

        [found] = located_problems(mismatched)
        self.assertRegex(
            found,
            r"^flow `mismatched`, task `wants_int` \(test_ostro\.py:\d+\), parameter `n`: "
            r"expects int but task `text` gives str$",
        )

    def test_a_table_mismatch_names_the_column(self):
        @flow(namespace="n")
        def columns() -> None:
            wants_labelled(table_out())

        self.assertEqual(
            problems(columns),
            [
                "flow `columns`, task `wants_labelled`, parameter `rows`: expects "
                "Ref[table(x: str)] but task `table_out` gives "
                "Ref[table(x: int, label: str | None)]: column `x`: expected str, got int"
            ],
        )

    def test_a_ref_against_an_inline_value_and_the_reverse(self):
        @flow(namespace="n")
        def ref_to_inline() -> None:
            wants_inline_table(table_out())

        @flow(namespace="n")
        def inline_to_ref() -> None:
            wants_table(inline_table_out())

        point = "table(x: int, label: str | None)"
        self.assertEqual(
            problems(ref_to_inline),
            [
                f"flow `ref_to_inline`, task `wants_inline_table`, parameter `rows`: expects "
                f"{point} but task `table_out` gives Ref[{point}]; a Ref and an inline value "
                "do not convert into each other"
            ],
        )
        self.assertEqual(
            problems(inline_to_ref),
            [
                f"flow `inline_to_ref`, task `wants_table`, parameter `rows`: expects "
                f"Ref[{point}] but task `inline_table_out` gives {point}; a Ref and an inline "
                "value do not convert into each other"
            ],
        )

    def test_an_output_of_a_task_that_returns_nothing(self):
        @flow(namespace="n")
        def from_nothing() -> None:
            wants_int(nothing())

        self.assertEqual(
            problems(from_nothing),
            [
                "flow `from_nothing`, task `wants_int`, parameter `n`: "
                "task `nothing` returns nothing"
            ],
        )

    def test_a_handle_used_in_if_says_control_flow_must_be_declared(self):
        @flow(namespace="n")
        def branching(flag: bool) -> None:
            if number():
                wants_int(1)
            del flag

        [found] = located_problems(branching)
        self.assertRegex(found, r"^flow `branching` \(test_ostro\.py:\d+\): `if`")
        self.assertIn("Control flow must be declared", found)
        self.assertIn("Branch and map blocks are not available yet", found)

    def test_computing_with_a_handle_says_to_compute_inside_a_task(self):
        def body(use):
            @flow(namespace="n")
            def misuse(x: int) -> None:
                use(x)

            return misuse

        control = [lambda x: [*x], len, lambda x: 1 in x]
        compute = [
            lambda x: x + 1,
            lambda x: x == 1,
            lambda x: f"{x}",
            str,
            lambda x: x[0],
            lambda x: x.replace(day=1),
        ]
        for use in control + compute:
            [found] = problems(body(use))
            self.assertIn("Branch and map blocks are not available yet", found)
            advice = "Control flow must be declared" if use in control else "Compute it inside"
            self.assertIn(advice, found)

    def test_a_flow_body_that_raises_goes_up_and_the_next_compile_is_clean(self):
        @flow(namespace="n")
        def raising() -> None:
            nothing()
            raise ZeroDivisionError

        with self.assertRaises(ZeroDivisionError):
            compile_ir(raising)

        @flow(namespace="n")
        def clean() -> None:
            nothing()

        self.assertEqual([t["id"] for t in compile_ir(clean)["tasks"]], ["nothing"])

    def test_one_limit_name_with_two_capacities(self):
        @flow(namespace="n")
        def limited() -> None:
            first_db()
            second_db()

        self.assertEqual(
            problems(limited), ["flow `limited`: limit `db` is declared with capacities 1 and 2"]
        )

    def test_a_weight_above_the_capacity(self):
        @flow(namespace="n")
        def heavy() -> None:
            too_heavy()

        self.assertEqual(
            problems(heavy),
            [
                "flow `heavy`, task `too_heavy`: needs 5 of limit `small`, whose capacity is 1, "
                "so it never runs"
            ],
        )

    def test_numbers_of_the_wrong_type_or_out_of_range(self):
        @flow(namespace="n", max_active_runs=2**40, max_active_tasks=1.5)
        def numbers() -> None:
            odd_numbers()
            huge_numbers()

        found = problems(numbers)
        u32 = "a whole number from 1 to 4294967295"
        for expected in [
            f"task `odd_numbers`: max_attempts must be {u32}, not 1.5",
            "task `odd_numbers`: retry backoff must be a finite number of 1 or more, not 0.5",
            f"task `odd_numbers`: the weight of limit `x` must be {u32}, not True",
            f"task `odd_numbers`: the capacity of limit `x` must be {u32}, not '10'",
            f"task `huge_numbers`: max_attempts must be {u32}, not 1099511627776",
            "task `huge_numbers`: option `timeout` must be a timedelta or None, not 60",
            f"flow `numbers`: max_active_runs must be {u32}, not 1099511627776",
            f"flow `numbers`: max_active_tasks must be {u32}, not 1.5",
        ]:
            self.assertTrue(any(expected in problem for problem in found), (expected, found))
        self.assertEqual(len(found), 8, found)

    def test_options_of_the_wrong_type(self):
        @flow(namespace="n")
        def options() -> None:
            odd_options()

        self.assertEqual(
            problems(options),
            [
                "flow `options`, task `odd_options`: unknown task option `retires`",
                "flow `options`, task `odd_options`: option `retry` must be a Retry(...), not 3",
                "flow `options`, task `odd_options`: option `limits` must be a list of Limit or "
                "Limit.use(n), not Limit(name='x', capacity=1)",
                "flow `options`, task `odd_options`: option `resources` must be a dict, not [1]",
                "flow `options`, task `odd_options`: mode must be one of warm, pod, not 'hot'",
            ],
        )

    def test_the_names_of_secrets_are_checked_and_their_order_says_nothing(self):
        def using(*names):
            @task(secrets=list(names))
            def reads() -> None:
                pass

            reads.fn.__module__, reads.fn.__qualname__ = "m", "reads"

            @flow(namespace="n")
            def f() -> None:
                reads()

            return f

        longest = "s" * 64
        for fine in [("crm",), ("a", "a-b_2"), tuple(f"s{n}" for n in range(32)), (longest,)]:
            [compiled] = compile_ir(using(*fine))["tasks"]
            self.assertEqual(compiled["secrets"], sorted(fine))
        self.assertEqual(
            compile_ir(using("b", "a"))["version"], compile_ir(using("a", "b"))["version"]
        )
        [bare] = compile_ir(using())["tasks"]
        self.assertEqual(set(bare), TASK_FIELDS)

        rule = (
            "flow `f`, task `reads`: the name of a secret must be 1 to 64 of a-z, 0-9, `_` and "
            "`-`, and start with a letter, not "
        )
        for wrong in ["", "A", "1a", "-a", "_a", "a.b", "a/b", "a b", "a\n", "é", 7, None]:
            self.assertEqual(problems(using(wrong)), [f"{rule}{wrong!r}"])
        self.assertEqual(len(problems(using(longest + "s"))), 1)
        self.assertEqual(
            problems(using("a", "a")), ["flow `f`, task `reads`: secret `a` is named twice"]
        )
        self.assertEqual(
            problems(using(*(f"s{n}" for n in range(33)))),
            ["flow `f`, task `reads`: declares 33 secrets; a task may have 32"],
        )

        @task(secrets="crm")
        def letters() -> None:
            pass

        letters.fn.__qualname__ = "letters"

        @flow(namespace="n")
        def g() -> None:
            letters()

        self.assertEqual(
            problems(g),
            ["flow `g`, task `letters`: option `secrets` must be a list of names, not 'crm'"],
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

    def test_bad_every_and_daily(self):
        for schedule, expected in [
            (every(timedelta(hours=1), anchor=datetime(2026, 1, 1)), "needs a time zone"),
            (every(timedelta(milliseconds=500)), "between one second and ten years"),
            (every(timedelta(hours=1), anchor=datetime(9999, 1, 1, tzinfo=UTC)), "out of range"),
        ]:

            @flow(namespace="n", schedule=schedule)
            def scheduled() -> None:
                nothing()

            [found] = problems(scheduled)
            self.assertIn(expected, found)
        with self.assertRaisesRegex(ValueError, "write the time as HH:MM"):
            daily(at="3:00")
        with self.assertRaisesRegex(ValueError, "give the time zone as tz="):
            daily(at="03:00+02:00")

    def test_bad_ids_and_namespaces(self):
        @flow(namespace="a/../b")
        def ids() -> None:
            nothing.named("has space")()
            nothing.named("..")()
            nothing.named("x")()
            nothing.named("x")()

        found = problems(ids)
        self.assertEqual(len(found), 4, found)
        self.assertIn("flow `ids`: the namespace must be 1 to 250 letters", found[0])
        self.assertIn("flow `ids`, task `has space`: the id must be 1 to 250 letters", found[1])
        self.assertIn("flow `ids`, task `..`: the id must be 1 to 250 letters", found[2])
        self.assertIn("flow `ids`, task `x`: the id is used by more than one task", found[3])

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
            after(first, second)

        self.assertEqual(
            problems(cycle),
            ["flow `cycle`: tasks wait for each other in a cycle: number -> wants_int -> number"],
        )

    def test_after_refuses_tasks_parameters_and_other_values(self):
        @flow(namespace="n")
        def wrong_after(day: date) -> None:
            done = nothing()
            after(done, nothing)
            after(done, day)
            after(done, 3)

        self.assertEqual(
            problems(wrong_after),
            [
                "flow `wrong_after`: after() got the task `nothing` itself; pass what calling it "
                "returned",
                "flow `wrong_after`: after() got flow parameter `day`; it orders tasks only",
                "flow `wrong_after`: after() takes what task calls returned, not int",
            ],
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

    def test_constants_and_defaults_of_the_wrong_type(self):
        @flow(namespace="n")
        def constants(day: date = 5) -> None:
            wants_int("not an int")
            wants_int(3.5)
            wants_int(2**63)
            wants_int([text()])
            wants_int(object())
            del day

        self.assertEqual(
            problems(constants),
            [
                "flow `constants`, parameter `day`: the constant 5 does not fit date: expected "
                "date, got int",
                "flow `constants`, task `wants_int`, parameter `n`: the constant 'not an int' "
                "does not fit int: expected int, got str",
                "flow `constants`, task `wants_int_2`, parameter `n`: the constant 3.5 does not "
                "fit int: expected int, got float",
                "flow `constants`, task `wants_int_3`, parameter `n`: integers outside the 64-bit "
                "signed range are not supported: 9223372036854775808",
                "flow `constants`, task `wants_int_4`, parameter `n`: a task's output or a flow "
                "parameter inside a list, dict or record is not supported; pass it as an argument "
                "of its own",
                "flow `constants`, task `wants_int_5`, parameter `n`: a constant must be JSON: "
                "object is not JSON",
            ],
        )

    def test_integers_of_the_64_bit_range_compile_exactly(self):
        @flow(namespace="n")
        def big_ids(n: int = -(2**63)) -> None:
            wants_int(1234567890123456789)
            wants_int(2**63 - 1)
            del n

        ir = compile_ir(big_ids)
        self.assertEqual(ir["params"]["n"]["default"], -(2**63))
        constants = [task["inputs"][0]["from"]["constant"] for task in ir["tasks"]]
        self.assertEqual(constants, [1234567890123456789, 2**63 - 1])
        self.assertIn("1234567890123456789", canonical(ir))

    def test_a_retry_delay_that_is_not_a_timedelta(self):
        @flow(namespace="n")
        def delays() -> None:
            odd_delay()

        self.assertEqual(
            problems(delays),
            [
                "flow `delays`, task `odd_delay`: retry delay must be a timedelta, not 5",
                "flow `delays`, task `odd_delay`: retry max_delay must be a timedelta, not 'soon'",
            ],
        )

    def test_more_tasks_than_the_core_accepts(self):
        @flow(namespace="n")
        def huge() -> None:
            for _ in range(MAX_TASKS + 1):
                nothing()

        self.assertEqual(MAX_TASKS, 4_000)
        self.assertEqual(problems(huge), ["flow `huge`: more than 4000 tasks"])

    def test_durations_the_core_would_refuse(self):
        @flow(namespace="n", catch_up=timedelta(0))
        def durations() -> None:
            odd_durations()

        found = problems(durations)
        self.assertEqual(len(found), 4, found)
        self.assertIn("task `odd_durations`: max_attempts must be a whole number", found[0])
        self.assertIn("task `odd_durations`: timeout must be between 1 ms", found[1])
        self.assertIn("task `odd_durations`: lease must be between 1 ms", found[2])
        self.assertIn("flow `durations`: the catch_up window must be between 1 ms", found[3])

    def test_handles_from_another_flow(self):
        KEPT.clear()
        compile_ir(keeps)
        kept_text, kept_day = KEPT

        @flow(namespace="n")
        def borrows() -> None:
            wants_int(kept_text)
            wants_int(kept_day)

        @flow(namespace="n")
        def has_its_own_text(day: date) -> None:
            text()
            wants_int(kept_text)
            after(nothing(), kept_text)
            del day

        foreign = "from another flow or an earlier compile; handles cannot be shared between flows"
        self.assertEqual(
            problems(borrows),
            [
                f"flow `borrows`, task `wants_int`, parameter `n`: gets task `text`'s output "
                f"{foreign}",
                f"flow `borrows`, task `wants_int_2`, parameter `n`: gets flow parameter `day` "
                f"{foreign}",
            ],
        )
        self.assertEqual(
            problems(has_its_own_text),
            [
                "flow `has_its_own_text`: after() got a handle from another flow; handles cannot "
                "be shared",
                f"flow `has_its_own_text`, task `wants_int`, parameter `n`: gets task `text`'s "
                f"output {foreign}",
            ],
        )

    def test_a_decorator_that_hides_the_signature(self):
        @flow(namespace="n")
        def decorated() -> None:
            hidden(1)

        found = problems(decorated)
        self.assertIn(
            "flow `decorated`, task `wrapper`: *args and **kwargs are not supported; a decorator "
            "under @task needs functools.wraps to keep the function's own parameters",
            found,
        )

        @flow(namespace="n")
        def decorated_well() -> None:
            wants_int(wrapped(1))

        [compiled, _] = compile_ir(decorated_well)["tasks"]
        self.assertEqual(
            (compiled["id"], compiled["entrypoint"]), ("wrapped", f"{__name__}:wrapped")
        )

    def test_flow_parameters_must_be_named(self):
        @flow(namespace="n")
        def starred(*days: date) -> None:
            del days

        @flow(namespace="n")
        def positional(day: date, /) -> None:
            del day

        for target in (starred, positional):
            [found] = problems(target)
            self.assertIn("flow parameters are passed by name", found)

    def test_a_recursive_record_parameter(self):
        @flow(namespace="n")
        def trees() -> None:
            recursive(None)

        self.assertEqual(
            problems(trees),
            ["flow `trees`, task `recursive`, parameter `tree`: record `Tree` contains itself"],
        )

    def test_tasks_the_runner_cannot_import(self):
        @flow(namespace="n")
        def unreachable() -> None:
            local_task()
            script_task()

        found = problems(unreachable)
        self.assertIn(f"(it is `{__name__}:make_local_task.<locals>.local`)", found[0])
        self.assertIn("define it at the top level of a module", found[0])
        self.assertIn("(it is `__main__:in_a_script`)", found[1])

    def test_bad_containers(self):
        for kwargs, expected in [
            ({"image": "i", "command": "echo hi"}, "command must be a non-empty list of strings"),
            ({"image": "i", "command": []}, "command must be a non-empty list of strings"),
            ({"image": "", "command": ["run"]}, "image is a non-empty string, or left out"),
            ({"image": 5, "command": ["run"]}, "image is a non-empty string, or left out"),
            ({"command": "echo hi"}, "command must be a non-empty list of strings"),
        ]:
            [found] = problems(container_flow(container(inputs={}, **kwargs)))
            self.assertIn(expected, found)
        with self.assertRaisesRegex(TypeError, "input 'not valid' must be a Python name"):
            container(image="i", command=["run"], inputs={"not valid": int})

    def test_backoff_below_one(self):
        @flow(namespace="n")
        def backing_off() -> None:
            odd_numbers()

        self.assertTrue(any("backoff" in problem for problem in problems(backing_off)))


class Graph(unittest.TestCase):
    def test_enum_members_of_a_scalar_type_are_written_as_their_values(self):
        @flow(namespace="n")
        def members() -> None:
            wants_int(Rank.TWO)
            wants_str(Color.BLUE)
            wants_point({"x": 1}, Size(width=1, height=2), Shape.ROUND)

        tasks = compile_ir(members)["tasks"]
        self.assertEqual(
            [task["inputs"][0]["from"] for task in tasks],
            [{"constant": 2}, {"constant": "blue"}, {"constant": {"x": 1}}],
        )

    def test_the_typed_example_compiles(self):
        tasks = compile_ir(typed.typed)["tasks"]
        self.assertEqual(
            [(task["id"], task["kind"], task["after"]) for task in tasks],
            [
                ("extract", "python", []),
                ("copy", "container", []),
                ("count", "python", []),
                ("done", "python", ["copy"]),
            ],
        )

    def test_an_order_only_dependency_lands_in_after(self):
        @flow(namespace="n")
        def ordered() -> None:
            first = nothing()
            after(nothing(), first)

        tasks = compile_ir(ordered)["tasks"]
        self.assertEqual(
            [(t["id"], t["after"], t["inputs"]) for t in tasks],
            [("nothing", [], []), ("nothing_2", ["nothing"], [])],
        )
        ordered()  # outside a compile, after() does nothing and the tasks run

    def test_the_order_of_after_arguments_does_not_change_the_version(self):
        def build(reverse):
            @flow(namespace="n")
            def ordered() -> None:
                first, second = nothing.named("a")(), nothing.named("b")()
                upstream = [second, first] if reverse else [first, second]
                after(nothing.named("c")(), *upstream)

            return compile_ir(ordered)

        self.assertEqual(build(reverse=False), build(reverse=True))
        self.assertEqual(build(reverse=False)["tasks"][2]["after"], ["a", "b"])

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
        @flow(namespace="n")
        def constants(n: int = 5) -> None:
            takes(
                date(2026, 1, 2),
                Decimal("1.50"),
                datetime(2026, 1, 2, 3, tzinfo=UTC),
                n,
                Color.RED,
            )
            wants_point(Point(1, None), Size(width=2, height=3), Shape.SQUARE)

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
        self.assertEqual(
            [item["from"] for item in ir["tasks"][1]["inputs"]],
            [
                {"constant": {"x": 1, "label": None}},
                {"constant": {"width": 2, "height": 3}},
                {"constant": 2},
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
        self.assertEqual(
            compiled["entrypoint"],
            '{"image": "registry.example/transform@sha256:1111", '
            '"command": ["transform", "--in", "/ostro/in"]}',
        )
        self.assertEqual(compiled["outputs"][0]["inline"], False)
        with self.assertRaises(TypeError):
            transform(None)

    def test_a_command_task_without_an_image_names_only_its_command(self):
        def compiled(**image):
            square = container(
                command=["square", "--once"], inputs={"n": int}, output=int, name="square", **image
            )

            @flow(namespace="n")
            def squared(n: int = 2) -> None:
                square(n)

            [task_ir] = compile_ir(squared)["tasks"]
            return task_ir

        plain, imaged = compiled(), compiled(image="registry.example/square@sha256:1")
        self.assertEqual((plain["kind"], plain["id"]), ("container", "square"))
        self.assertEqual(plain["entrypoint"], '{"command": ["square", "--once"]}')
        self.assertEqual(plain, compiled(image=None))
        self.assertEqual(
            imaged["entrypoint"],
            '{"image": "registry.example/square@sha256:1", "command": ["square", "--once"]}',
        )
        # The image and the command both make the code.
        self.assertNotEqual(plain["code_hash"], imaged["code_hash"])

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
        ]
        for schedule, expected in cases:

            @flow(namespace="n", schedule=schedule, catch_up=timedelta(days=1))
            def scheduled() -> None:
                nothing()

            ir = compile_ir(scheduled)
            self.assertEqual(ir["schedule"], expected)
            self.assertEqual(ir["catch_up"], {"all": {"window_ms": 86_400_000}})


class Cli(unittest.TestCase):
    def run_source(self, source):
        """Compiles a module written to a directory of its own; the result and what was written."""
        with tempfile.TemporaryDirectory() as path, tempfile.TemporaryDirectory() as out:
            (Path(path) / "module_under_test.py").write_text(textwrap.dedent(source))
            result = cli("module_under_test", out, path)
            return result, sorted(p.name for p in Path(out).iterdir())

    def test_writes_a_file_per_flow_and_the_limits(self):
        with tempfile.TemporaryDirectory() as out:
            result = cli("tests.flows.sales", out, PYTHON)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(
                sorted(p.name for p in Path(out).iterdir()),
                ["limits.json", "sales_daily.json", "source"],
            )

    def test_exits_1_with_every_problem_of_a_bad_module(self):
        result, written = self.run_source("""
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

            bad_alias = bad
        """)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(
            result.stderr.splitlines(),
            [
                "flow `bad`, task `two` (module_under_test.py:18), parameter `n`: expects int "
                "but task `one` gives str",
                "flow `worse`, parameter `x`: no type annotation",
            ],
        )
        self.assertEqual(written, [], "nothing is written when a flow fails")

    def test_refuses_flows_that_would_overwrite_each_other_or_the_limits(self):
        result, written = self.run_source("""
            from ostro import flow, task

            @task
            def one() -> None:
                pass

            def make(namespace):
                @flow(namespace=namespace)
                def nightly() -> None:
                    one()
                return nightly

            east, west = make("east"), make("west")

            @flow(namespace="n")
            def limits() -> None:
                one()
        """)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(
            result.stderr.splitlines(),
            [
                "flow `nightly`: 2 flows have this id",
                "flow `limits`: the id is taken by the file of limit capacities",
            ],
        )
        self.assertEqual(written, [])


HELPED = """
from ostro import flow, task

from helper import FACTOR
from parts.unit import UNIT


@task
def double(x: int) -> str:
    return f"{x * FACTOR} {UNIT}"


@flow(namespace="n")
def f(x: int) -> None:
    double(x)
"""


class Code(unittest.TestCase):
    """What `compile --code` packs, and what it compiles."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="ostro-"))
        self.addCleanup(shutil.rmtree, self.root)
        self.outs = 0

    def tree(self, name="code", **changed):
        """A directory with a flow that uses a helper and a package. `changed` is the text of
        further files, or of these; None leaves one out."""
        files = {
            "flow_under_test.py": HELPED,
            "helper.py": "FACTOR = 2\n",
            "parts/__init__.py": "",
            "parts/unit.py": 'UNIT = "kg"\n',
        } | changed
        directory = self.root / name
        for file, text in files.items():
            if text is not None:
                (directory / file).parent.mkdir(parents=True, exist_ok=True)
                (directory / file).write_text(text, encoding="utf-8")
        return directory

    def compile(self, *options, module="flow_under_test", path=(), out=None, cwd=None):
        """The command, run where none of the code is, and the directory it was to write."""
        self.outs += 1
        out = out or self.root / f"out-{self.outs}"
        elsewhere = self.root / "elsewhere"
        elsewhere.mkdir(exist_ok=True)
        argv = ["compile", module, *map(str, options), "--pool", POOL, "--out", str(out)]
        result = subprocess.run(
            [sys.executable, "-m", "ostro", *argv],
            capture_output=True,
            text=True,
            env={**os.environ, "PYTHONPATH": os.pathsep.join(map(str, [PYTHON, *path]))},
            cwd=cwd or elsewhere,
            check=False,
        )
        return result, out

    def compiled(self, *options, **more):
        result, out = self.compile(*options, **more)
        self.assertEqual((result.returncode, result.stderr), (0, ""))
        return json.loads((out / "f.json").read_bytes()), out

    def refused(self, *options, **more):
        """What a refusal says. It leaves nothing behind."""
        result, out = self.compile(*options, **more)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        self.assertFalse(out.exists(), "nothing is written")
        return result.stderr

    def test_the_file_is_named_by_its_digest_and_the_image_names_it(self):
        directory = self.tree()
        first, out = self.compiled("--code", directory)
        [file] = (out / "code").iterdir()
        digest = hashlib.sha256(file.read_bytes()).hexdigest()
        self.assertEqual(file.name, f"{digest}.zip")
        self.assertEqual(first["image"], f"code:sha256:{digest}")
        # Of a tree nobody touched, the same bytes again.
        second, again = self.compiled("--code", directory)
        self.assertEqual(second, first)
        self.assertEqual((again / "code" / file.name).read_bytes(), file.read_bytes())

    def test_the_same_tree_gives_the_same_bytes(self):
        one = self.tree("one")
        two = self.root / "two"
        (two / "parts" / "__pycache__").mkdir(parents=True)
        (two / "parts" / "__pycache__" / "unit.cpython-312.pyc").write_bytes(b"old")
        for file in sorted(one.rglob("*.py"), reverse=True):
            copy = two / file.relative_to(one)
            copy.write_bytes(file.read_bytes())
            copy.chmod(0o700)
            os.utime(copy, (1_000_000_000, 1_000_000_000))
        self.assertEqual(pack(one), pack(two))
        with zipfile.ZipFile(io.BytesIO(pack(one)[0])) as archive:
            entries = archive.infolist()
        self.assertEqual(
            [entry.filename for entry in entries],
            ["flow_under_test.py", "helper.py", "parts/__init__.py", "parts/unit.py"],
        )
        for entry in entries:
            self.assertEqual(entry.date_time, (1980, 1, 1, 0, 0, 0))
            self.assertEqual(entry.compress_type, zipfile.ZIP_STORED)
            self.assertEqual((entry.create_system, entry.external_attr >> 16), (3, 0o100644))

    def test_a_changed_helper_changes_the_version(self):
        before, after_it = self.tree("before"), self.tree("after", **{"helper.py": "FACTOR = 3\n"})
        first, _ = self.compiled("--code", before)
        second, _ = self.compiled("--code", after_it)
        self.assertNotEqual(first["version"], second["version"])
        self.assertEqual(first["tasks"], second["tasks"], "a task's own hash is of its own text")
        # An image is what its name says: a helper changed under one name is not seen.
        named = [
            self.compiled("--image", IMAGE, path=[directory])[0] for directory in (before, after_it)
        ]
        self.assertEqual(named[0], named[1])

    def test_only_python_files_are_packed(self):
        directory = self.tree(
            **{
                ".env": "SECRET=1",
                ".venv/x.py": "",
                ".hidden.py": "",
                "parts/.git/hook.py": "",
                "parts/__pycache__/stale.py": "",
                "q.sql": "select 1",
                "parts/data.json": "{}",
            }
        )
        # Python only by its name, and its open would wait for a writer.
        os.mkfifo(directory / "pipe.py")
        # Where nothing is packed or walked, a link is no matter.
        (directory / ".venv" / "lib").symlink_to(directory)
        (directory / "latest.sql").symlink_to(directory / "q.sql")
        result, out = self.compile("--code", directory)
        self.assertEqual(result.returncode, 0, result.stderr)
        [file] = (out / "code").iterdir()
        with zipfile.ZipFile(file) as archive:
            self.assertEqual(
                archive.namelist(),
                ["flow_under_test.py", "helper.py", "parts/__init__.py", "parts/unit.py"],
            )
        # What starts with a dot is never code, so it is not counted.
        self.assertEqual(
            result.stderr, f"4 files under {directory} are not Python files: they are not packed\n"
        )

    def test_a_link_a_large_tree_a_taken_name_or_a_bare_directory_is_refused(self):
        no_package = "holds Python files and no `__init__.py`"
        taken = "is a name of Python's standard library or of this SDK"
        half = "#" * (MOST_BYTES // 2)
        # Beside the tree's own four files: more files, and links by name with what they name.
        cases = [
            ({}, {"linked.py": "helper.py"}, ["`linked.py` is a link"]),
            ({}, {"parts/linked.py": "missing.py"}, ["`parts/linked.py` is a link"]),
            ({}, {"linked": "parts"}, ["`linked` is a link"]),
            (
                {f"m{number}.py": "" for number in range(MOST_FILES - 3)},
                {},
                [f"{MOST_FILES + 1} Python files, more than {MOST_FILES}"],
            ),
            ({"large.py": half + half}, {}, [f"more than {MOST_BYTES} bytes"]),
            ({"a.py": half, "b.py": half}, {}, [f"more than {MOST_BYTES} bytes"]),
            ({"json.py": ""}, {}, [f"`json` {taken}"]),
            ({"ostro/__init__.py": ""}, {}, [f"`ostro` {taken}"]),
            ({"bare/x.py": "", "bare/below/y.py": ""}, {}, [f"`bare` {no_package}"]),
            ({"parts/bare/x.py": ""}, {}, [f"`parts/bare` {no_package}"]),
            # Python would take `outer` for the package of that name a worker has.
            ({"outer/inner/__init__.py": ""}, {}, [f"`outer` {no_package}"]),
            (
                {"json.py": "", "bare/x.py": ""},
                {"linked.py": "helper.py"},
                ["`linked.py` is a link", f"`bare` {no_package}", f"`json` {taken}"],
            ),
        ]
        for number, (files, links, expected) in enumerate(cases):
            with self.subTest(expected):
                directory = self.tree(f"code-{number}", **files)
                for name, target in links.items():
                    (directory / name).symlink_to(directory / target)
                lines = self.refused("--code", directory).splitlines()
                self.assertEqual(len(lines), len(expected), lines)
                for line, part in zip(lines, expected, strict=True):
                    self.assertIn(part, line)
        with self.subTest("no such directory"):
            self.assertIn("nowhere", self.refused("--code", self.root / "nowhere"))

    def test_a_tree_of_just_the_most_files_and_bytes_is_packed(self):
        directory = self.root / "most"
        directory.mkdir()
        for number in range(MOST_FILES):
            (directory / f"m{number}.py").touch()
        room = MOST_BYTES - len(pack(directory)[0])
        (directory / "m0.py").write_text("#" * room)
        self.assertEqual(len(pack(directory)[0]), MOST_BYTES)
        (directory / "m0.py").write_text("#" * (room + 1))
        with self.assertRaises(CompileError):
            pack(directory)

    def test_a_module_from_elsewhere_is_refused(self):
        elsewhere = self.tree("installed")
        directory = self.tree(**{"flow_under_test.py": None})
        told = self.refused("--code", directory, path=[elsewhere])
        self.assertIn(f"`flow_under_test` is not from {directory}", told)
        self.assertIn(str(elsewhere / "flow_under_test.py"), told)
        # Found in both, the one that is shipped is compiled.
        ir, _ = self.compiled("--code", self.tree("both"), path=[elsewhere])
        self.assertEqual(ir["tasks"][0]["entrypoint"], "flow_under_test:double")

    def test_a_helper_loaded_before_the_shipped_one_is_refused(self):
        # As an installation's own start-up may load one: it is not what a worker would run.
        installed = self.tree("installed", **{"sitecustomize.py": "import helper\n"})
        told = self.refused("--code", self.tree(), path=[installed])
        self.assertIn("`helper` is not from", told)
        self.assertIn(str(installed / "helper.py"), told)

    def test_a_flow_that_does_not_compile_leaves_no_code(self):
        told = self.refused(
            "--code", self.tree(**{"flow_under_test.py": HELPED.replace("x: int) -> None", "x)")})
        )
        self.assertIn("flow `f`", told)

    def test_an_output_directory_inside_the_code_is_refused(self):
        directory = self.tree()
        before = sorted(directory.rglob("*"))
        (self.root / "link").symlink_to(directory)
        for out in (directory / "build", directory, self.root / "link" / "build"):
            with self.subTest(out):
                result, _ = self.compile("--code", directory, out=out)
                self.assertEqual(result.returncode, 1)
                self.assertEqual(
                    result.stderr,
                    f"--out {out} is inside --code {directory}: what is written there would be "
                    "packed the next time, so name a directory outside it\n",
                )
                self.assertEqual(sorted(directory.rglob("*")), before, "nothing is written")
        (directory / "build").mkdir()
        again, _ = self.compile("--code", directory, out=directory / "build")
        self.assertEqual(again.returncode, 1)
        self.assertIn("is inside --code", again.stderr)
        self.assertEqual(list((directory / "build").iterdir()), [])

    def test_a_submodule_that_a_shipped_module_makes_is_no_stranger(self):
        made = """
import sys
import types

FACTOR = 2
sys.modules["helper.made"] = types.ModuleType("helper.made")
"""
        self.compiled("--code", self.tree(**{"helper.py": made}))

    def test_a_module_beside_the_code_is_said_not_to_be_packed(self):
        project = self.tree("project", **{"common/__init__.py": "", "common/units.py": "KG = 1\n"})
        packages = project / ".venv" / "lib" / "site-packages"
        packages.mkdir(parents=True)
        (packages / "installed.py").touch()
        flow_text = "import json\nimport installed\nfrom common.units import KG\n" + HELPED
        directory = self.tree("project/flows", **{"flow_under_test.py": flow_text})
        result, out = self.compile("--code", directory, cwd=project, path=[packages])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((out / "f.json").exists())
        common = project.resolve() / "common"
        self.assertEqual(
            result.stderr.splitlines(),
            [
                f"module `{name}` is not packed: {file} is not under {directory}, so a worker must "
                "have it installed"
                for name, file in (
                    ("common", common / "__init__.py"),
                    ("common.units", common / "units.py"),
                )
            ],
        )

    def test_a_file_name_that_is_not_utf_8_is_refused(self):
        directory = self.root / "code"
        directory.mkdir()
        name = os.fsdecode(b"\xff.py")
        with contextlib.ExitStack() as patches:
            try:
                (directory / name).touch()
            except OSError:  # this file system has no such names: as if it had this one
                found = ([name], 0, [])
                patches.enter_context(unittest.mock.patch("ostro.code._find", return_value=found))
                opened = unittest.mock.patch.object(Path, "open", return_value=io.BytesIO())
                patches.enter_context(opened)
            with self.assertRaisesRegex(CompileError, "the code cannot be read: 'utf-8' codec"):
                pack(directory)

    def test_a_file_of_code_that_cannot_be_written_whole_is_not_there(self):
        code = self.root / "digest.zip"
        code.write_bytes(b"whole")
        write_whole = Path.write_bytes

        def full_disk(path, data):
            write_whole(path, data[:2])
            raise OSError("no space left")

        with (
            unittest.mock.patch.object(Path, "write_bytes", full_disk),
            self.assertRaisesRegex(OSError, "no space left"),
        ):
            write_code(self.root / "out", code)
        self.assertEqual(list((self.root / "out").iterdir()), [])
        write_code(self.root / "out", code)
        [written] = (self.root / "out").iterdir()
        self.assertEqual((written.name, written.read_bytes()), ("digest.zip", b"whole"))

    def test_code_hash_is_the_same_from_a_zip(self):
        directory = self.tree()
        shipped, out = self.compiled("--code", directory)
        plain, plain_out = self.compiled("--image", IMAGE, path=[directory])
        self.assertEqual(shipped["tasks"], plain["tasks"])
        [text], [plain_text] = (list((each / "source").iterdir()) for each in (out, plain_out))
        self.assertEqual((text.name, text.read_bytes()), (plain_text.name, plain_text.read_bytes()))

    def test_what_ends_a_line_to_a_string_and_not_to_python_moves_no_task_text(self):
        # A page break above a task, another encoding, line ends of two characters, none at the end.
        flow_text = HELPED.replace("\n@task", "\n\f\n# \x85\n@task").rstrip("\n")
        text = "# coding: latin-1" + flow_text
        directory = self.tree()
        (directory / "flow_under_test.py").write_bytes(text.replace("\n", "\r\n").encode("latin-1"))
        shipped, out = self.compiled("--code", directory)
        plain, _ = self.compiled("--image", IMAGE, path=[directory])
        self.assertEqual(shipped["tasks"], plain["tasks"])
        [source] = (out / "source").iterdir()
        self.assertTrue(source.read_text().startswith("@task\ndef double("), source.read_text())

    def test_code_and_an_image_exclude_each_other_and_one_is_required(self):
        directory = self.tree()
        for options, expected in (
            (["--code", directory, "--image", IMAGE], "not allowed with argument"),
            ([], "one of the arguments"),
        ):
            result, out = self.compile(*options)
            self.assertEqual(result.returncode, 2)
            self.assertIn(expected, result.stderr)
            self.assertFalse(out.exists())
