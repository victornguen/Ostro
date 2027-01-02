import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path
from unittest import mock

from analyzer.__main__ import report
from analyzer.mentions import WITHOUT_MARK
from analyzer.rules import SUPPORT
from analyzer.walk import scan_file

HEAD = (
    "from airflow.sdk import DAG, Asset, Variable, dag, task\n"
    "from airflow.providers.standard.operators.bash import BashOperator\n"
)


def analyze(**files):
    with tempfile.TemporaryDirectory() as root:
        for name, source in files.items():
            Path(root, f"{name}.py").write_text(textwrap.dedent(source))
        return report(Path(root)).to_json()


def one(body, **files):
    data = analyze(main=HEAD + textwrap.dedent(body), **files)
    assert len(data["dags"]) == 1, data
    return data["dags"][0]


CASES = {
    # convertible
    "plain": (
        "convertible",
        "with DAG('a', schedule='0 3 * * *'):\n BashOperator(task_id='x', bash_command='true')",
    ),
    "input read inside a task": (
        "convertible",
        "@dag\ndef a():\n @task\n def t(): return Variable.get('k')\n t()\na()",
    ),
    "literal loop": (
        "convertible",
        "with DAG('a'):\n for n in range(3):\n  BashOperator(task_id=f'x{n}', bash_command='true')",
    ),
    "helper never called": (
        "convertible",
        "def f(): return Variable.get('k')\nwith DAG('a'): pass",
    ),
    "lambda stored": ("convertible", "f = lambda: Variable.get('k')\nwith DAG('a'): pass"),
    "lambda kept by a task": (
        "convertible",
        "with DAG('a'):\n BashOperator(task_id='x', bash_command='true',\n"
        "  on_failure_callback=lambda c: Variable.get('k'))",
    ),
    "main guard": (
        "convertible",
        "with DAG('a') as d: pass\nif __name__ == '__main__': print(Variable.get('k'))",
    ),
    # needs_inputs
    "variable at parse time": ("needs_inputs", "k = Variable.get('k')\nwith DAG('a'): pass"),
    "variable through a helper": (
        "needs_inputs",
        "def f(): return Variable.get('k')\nwith DAG('a'):\n f()",
    ),
    "environment": (
        "needs_inputs",
        "import os\nwith DAG('a', schedule=None):\n x = os.environ['T']",
    ),
    "file": (
        "needs_inputs",
        "with DAG('a'):\n for l in open('t.txt'): BashOperator(task_id=l, bash_command='true')",
    ),
    "current time": (
        "needs_inputs",
        "from datetime import datetime\nwith DAG('a', start_date=datetime.now()): pass",
    ),
    "variable through a static method": (
        "needs_inputs",
        "class F:\n @staticmethod\n def rows(): return Variable.get('k')\n"
        "with DAG('a'):\n F.rows()",
    ),
    "variable through an instance": (
        "needs_inputs",
        "class F:\n def rows(self): return Variable.get('k')\nf = F()\nwith DAG('a'):\n f.rows()",
    ),
    "variable through a new instance": (
        "needs_inputs",
        "class F:\n def rows(self): return Variable.get('k')\nwith DAG('a'):\n F().rows()",
    ),
    "variable through self": (
        "needs_inputs",
        "class F:\n def rows(self): return Variable.get('k')\n def run(self): self.rows()\n"
        "with DAG('a'):\n F().run()",
    ),
    "variable through an inherited method": (
        "needs_inputs",
        "class A:\n @staticmethod\n def rows(): return Variable.get('k')\nclass B(A): pass\n"
        "with DAG('a'):\n B.rows()",
    ),
    "variable through an override": (
        "needs_inputs",
        "class A:\n def build(self): self.hook()\n def hook(self): pass\n"
        "class B(A):\n def hook(self): Variable.get('k')\n"
        "with DAG('a'):\n B().build()",
    ),
    "variable through cls": (
        "needs_inputs",
        "class F:\n @classmethod\n def make(cls): cls.rows()\n @classmethod\n"
        " def rows(cls): return Variable.get('k')\nwith DAG('a'):\n F.make()",
    ),
    "variable through a constructor": (
        "needs_inputs",
        "class A:\n def __init__(self): Variable.get('k')\nclass B(A): pass\nwith DAG('a'):\n B()",
    ),
    "lambda run by sorted": (
        "needs_inputs",
        "sorted([1], key=lambda v: Variable.get('k'))\nwith DAG('a'): pass",
    ),
    "lambda called at once": (
        "needs_inputs",
        "with DAG('a'):\n (lambda: Variable.get('k'))()",
    ),
    "lambda default": (
        "needs_inputs",
        "f = lambda x=Variable.get('k'): x\nwith DAG('a'): pass",
    ),
    # manual
    "metadata database": (
        "manual",
        "from airflow.utils.session import create_session\nwith DAG('a'): pass",
    ),
    "metadata database inside a task": (
        "manual",
        "@dag\ndef a():\n @task\n def t():\n  from airflow.models import TaskInstance\n t()\na()",
    ),
    "removed argument": ("manual", "with DAG('a', schedule_interval='@daily'): pass"),
    # unknown, never convertible
    "computed dag_id": ("unknown", "for n in ['a', 'b']:\n with DAG(dag_id=n): pass"),
    "computed schedule": (
        "unknown",
        "import company\nwith DAG('a', schedule=company.when()): pass",
    ),
    "computed trigger rule": (
        "unknown",
        "import company\nwith DAG('a'):\n"
        " BashOperator(task_id='x', bash_command='', trigger_rule=company.RULE)",
    ),
    "computed pool": (
        "unknown",
        "import company\nwith DAG('a'):\n"
        " BashOperator(task_id='x', bash_command='', pool=company.POOL)",
    ),
    "third-party factory": ("unknown", "import company\nwith DAG('a'):\n company.add_tasks()"),
    "third-party operator": (
        "unknown",
        "from company import LoadOperator\nwith DAG('a'):\n LoadOperator(task_id='x')",
    ),
    "dynamic code": ("unknown", "with DAG('a'):\n exec('x = 1')"),
    "star import": ("unknown", "from company import *\nwith DAG('a'): pass"),
    "star arguments": ("unknown", "import company\nwith DAG('a', **company.ARGS): pass"),
    "unlisted airflow module": ("unknown", "import airflow.something_new\nwith DAG('a'): pass"),
    "recursion": ("unknown", "def f(n): f(n)\nwith DAG('a'):\n f(1)"),
    "exponential helpers": (
        "unknown",
        "def f0(): pass\n"
        + "".join(f"def f{n}():\n f{n - 1}()\n f{n - 1}()\n" for n in range(1, 24))
        + "with DAG('a'):\n f23()",
    ),
    "asset schedule": ("blocked", "with DAG('a', schedule=[Asset('s3://a')]): pass"),
    "DAG feature that is not built": ("blocked", "with DAG('a', fail_fast=True): pass"),
    "DAG feature switched off": (
        "convertible",
        "with DAG('a', fail_fast=False, on_failure_callback=None): pass",
    ),
    "task feature that is not built": (
        "blocked",
        "with DAG('a', default_args={'depends_on_past': True}): pass",
    ),
    "sensor for a task group": (
        "blocked",
        "from airflow.providers.standard.sensors.external_task import ExternalTaskSensor\n"
        "with DAG('a'): ExternalTaskSensor(task_id='b', external_task_group_id='c')",
    ),
    "callback of tasks": (
        "convertible",
        "with DAG('a', default_args={'on_failure_callback': print}): pass",
    ),
    "mapped task group": (
        "convertible",
        "from airflow.sdk import task_group\n@task_group\ndef g(x): pass\n"
        "with DAG('a'):\n g.expand(x=[1])",
    ),
    "task loop": (
        "blocked",
        "@dag\ndef a():\n @task\n def t(): ...\n t.loop(max_iterations=3)\na()",
    ),
}


class Classification(unittest.TestCase):
    def test_cases(self):
        for name, (expected, body) in CASES.items():
            with self.subTest(name):
                dag = one(body)
                self.assertEqual(dag["classification"], expected, dag["reasons"])

    def test_reason_has_file_and_line_of_the_cause(self):
        dag = one(
            "from lib import rows\nwith DAG('a'):\n rows()",
            lib="from airflow.sdk import Variable\ndef rows():\n    return Variable.get('k')\n",
        )
        self.assertEqual([(r["file"], r["line"]) for r in dag["reasons"]], [("lib.py", 3)])

    def test_manual_import_in_a_local_module_reaches_the_dag(self):
        dag = one("import lib\nwith DAG('a'): pass", lib="from airflow.settings import Session\n")
        self.assertEqual(dag["classification"], "manual")

    def test_broken_file_is_unknown(self):
        data = analyze(broken="with DAG('a'\n")
        self.assertEqual([f["status"] for f in data["other_files"]], ["unknown"])
        self.assertEqual(data["totals"]["files_not_determined"], 1)

    def test_factory_hiding_dags_is_reported(self):
        data = analyze(
            main="import company\nfrom airflow.sdk import Asset\nglobals().update(company.dags())\n"
        )
        self.assertEqual([f["status"] for f in data["other_files"]], ["unknown"])

    def test_scanned_code_is_never_executed(self):
        with tempfile.TemporaryDirectory() as root:
            marker = Path(root, "executed")
            Path(root, "evil.py").write_text(
                f"open({str(marker)!r}, 'w')\nfrom airflow.sdk import DAG\nDAG('a')\n"
            )
            data = report(Path(root)).to_json()
            self.assertFalse(marker.exists())
            self.assertEqual([d["classification"] for d in data["dags"]], ["needs_inputs"])

    def test_an_imported_module_is_never_executed_either(self):
        with tempfile.TemporaryDirectory() as root:
            marker = Path(root, "executed")
            Path(root, "helper.py").write_text(f"open({str(marker)!r}, 'w')\n")
            Path(root, "main.py").write_text(
                "import helper\nfrom airflow.sdk import DAG\nDAG('a')\n"
            )
            data = report(Path(root)).to_json()
            self.assertFalse(marker.exists())
            self.assertEqual([d["classification"] for d in data["dags"]], ["needs_inputs"])


class Methods(unittest.TestCase):
    def test_arguments_of_a_class_method_are_bound_without_cls(self):
        dag = one(
            "class F:\n @classmethod\n def add(cls, pool):\n"
            "  BashOperator(task_id='x', bash_command='', pool=pool)\n"
            "with DAG('a'):\n F.add('p')"
        )
        self.assertEqual(dag["pools"], {"p": 1})

    def test_first_parameter_of_a_plain_function_is_an_argument_even_when_named_self(self):
        dag = one(
            "def build(self, pool='s'):\n BashOperator(task_id='x', bash_command='', pool=pool)\n"
            "with DAG('a'):\n build(1)"
        )
        self.assertEqual(dag["pools"], {"s": 1})

    def test_dag_built_in_a_method_is_found(self):
        data = analyze(
            main=HEAD
            + "class F:\n @staticmethod\n def make():\n  with DAG('inner'): pass\nF.make()"
        )
        self.assertEqual([d["dag_id"] for d in data["dags"]], ["inner"])

    def test_method_of_an_imported_class_is_followed(self):
        dag = one(
            "from lib import F\nwith DAG('a'):\n F.rows()",
            lib="from airflow.sdk import Variable\nclass F:\n @staticmethod\n"
            " def rows(): return Variable.get('k')\n",
        )
        self.assertEqual(dag["classification"], "needs_inputs")


class DagFunctions(unittest.TestCase):
    DAG_FUNCTION = "@dag\ndef a():\n BashOperator(task_id='x', bash_command='true')\n"

    def dag_ids(self, body):
        return [d["dag_id"] for d in analyze(main=HEAD + body)["dags"]]

    def test_a_dag_function_that_is_never_called_is_not_a_dag(self):
        self.assertEqual(self.dag_ids(self.DAG_FUNCTION), [])

    def test_a_dag_function_that_is_called_is_a_dag(self):
        self.assertEqual(self.dag_ids(self.DAG_FUNCTION + "a()"), ["a"])

    def test_a_dag_function_called_by_a_helper_is_a_dag_once_the_helper_runs(self):
        helper = self.DAG_FUNCTION + "def go():\n a()\n"
        self.assertEqual(self.dag_ids(helper), [])
        self.assertEqual(self.dag_ids(helper + "go()"), ["a"])

    def test_the_call_gives_the_parameters_of_the_dag_function(self):
        dag = one(
            "@dag\ndef a(p):\n BashOperator(task_id='x', bash_command='true', pool=p)\na(p='y')"
        )
        self.assertEqual(dag["pools"], {"y": 1})


class MainGuard(unittest.TestCase):
    def test_else_of_the_guard_runs_on_import(self):
        dag = one("if __name__ == '__main__':\n pass\nelse:\n with DAG('a'): Variable.get('k')")
        self.assertEqual(dag["classification"], "needs_inputs")

    def test_a_negated_guard_runs_on_import(self):
        dag = one("if __name__ != '__main__':\n with DAG('a'): Variable.get('k')")
        self.assertEqual(dag["classification"], "needs_inputs")

    def test_else_of_a_negated_guard_does_not_run(self):
        data = analyze(main=HEAD + "if __name__ != '__main__':\n pass\nelse:\n with DAG('a'): pass")
        self.assertEqual(data["dags"], [])

    def test_the_operands_may_be_swapped(self):
        data = analyze(main=HEAD + "if '__main__' == __name__:\n with DAG('a'): pass")
        self.assertEqual(data["dags"], [])

    def test_imports_under_the_guard_are_not_imports_of_the_file(self):
        dag = one(
            "if __name__ == '__main__':\n from airflow.utils.db import resetdb\nwith DAG('a'): pass"
        )
        self.assertEqual(dag["classification"], "convertible")

    def test_other_tests_of_the_name_may_go_either_way(self):
        data = analyze(main=HEAD + "if __name__ in ('x',):\n with DAG('a'): pass")
        self.assertEqual([d["dag_id"] for d in data["dags"]], ["a"])


class FormattedValues(unittest.TestCase):
    def dag(self, setup, dag_id):
        return one(f"{setup}\nwith DAG({dag_id}): pass")

    def test_a_format_spec_is_applied(self):
        self.assertEqual(self.dag("N = 7", "f'a_{N:03d}'")["dag_id"], "a_007")

    def test_a_conversion_is_applied(self):
        self.assertEqual(self.dag("N = 'x'", "f'a_{N!s}{N!r}'")["dag_id"], "a_x'x'")

    def test_a_spec_with_a_field_of_its_own_is_applied(self):
        self.assertEqual(self.dag("N = 7\nW = 3", "f'a_{N:0{W}d}'")["dag_id"], "a_007")

    def test_a_spec_that_cannot_be_applied_leaves_the_id_unknown(self):
        for setup, dag_id in (
            ("N = 7\nW = int('3')", "f'a_{N:{W}d}'"),
            ("N = 7", "f'a_{N:q}'"),
            ("N = 'x'", "f'a_{N:d}'"),
        ):
            with self.subTest(dag_id):
                self.assertEqual(self.dag(setup, dag_id)["classification"], "unknown")

    def test_a_tuple_is_not_formatted_like_a_list(self):
        self.assertEqual(self.dag("N = (1, 2)", "f'a_{N}'")["classification"], "unknown")


class TriggerRules(unittest.TestCase):
    def dag(self, imports, rule):
        body = f"{imports}\nwith DAG('a'):\n BashOperator(task_id='x', bash_command='', {rule})"
        return one(body)

    def test_the_enum_of_airflow_is_read_under_each_of_its_names(self):
        for imports in (
            "from airflow.sdk import TriggerRule",
            "from airflow.utils.trigger_rule import TriggerRule",
            "from airflow.task.trigger_rule import TriggerRule",
        ):
            for rule in ("TriggerRule.ALL_DONE", "TriggerRule.ALL_DONE.value"):
                with self.subTest(imports=imports, rule=rule):
                    dag = self.dag(imports, f"trigger_rule={rule}")
                    self.assertEqual(dag["trigger_rules"], {"all_done": 1})
                    self.assertEqual(dag["classification"], "convertible")

    def test_a_class_of_that_name_from_elsewhere_is_not_the_enum_of_airflow(self):
        dag = self.dag("from company import TriggerRule", "trigger_rule=TriggerRule.ALL_DONE")
        self.assertEqual(dag["classification"], "unknown")


class UnbuiltArguments(unittest.TestCase):
    """Arguments for features the prototype does not have: a value that leaves one off is no use."""

    def task(self, argument, before=""):
        body = f"{before}\nwith DAG('a'):\n BashOperator(task_id='x', bash_command='', {argument})"
        return one(body)["classification"]

    def test_values_that_leave_the_feature_off_are_not_a_use_of_it(self):
        for argument, before in (
            ("outlets=[]", ""),
            ("outlets=()", ""),
            ("executor_config={}", ""),
            ("depends_on_past=False", ""),
            ("wait_for_downstream=0", ""),
            ("run_as_user=None", ""),
            ("depends_on_past=OFF", "OFF = False"),
            ("max_active_tis_per_dag=None", ""),
        ):
            with self.subTest(argument):
                self.assertEqual(self.task(argument, before), "convertible")

    def test_values_that_turn_the_feature_on_or_are_not_known_are_a_use_of_it(self):
        for argument, before in (
            ("depends_on_past=True", ""),
            ("outlets=[Asset('x')]", ""),
            ("executor_config={'k': 1}", ""),
            ("run_as_user='u'", ""),
            ("depends_on_past=flag", "flag = int('1')"),
        ):
            with self.subTest(argument):
                self.assertEqual(self.task(argument, before), "blocked")

    def test_zero_is_a_limit_not_the_absence_of_one(self):
        for argument in ("max_active_tis_per_dag=0", "max_active_tis_per_dagrun=0"):
            with self.subTest(argument):
                self.assertEqual(self.task(argument), "convertible")

    def test_a_removed_argument_is_a_use_whatever_its_value(self):
        dag = one("with DAG('a', schedule_interval=None): pass")
        self.assertEqual(dag["classification"], "manual")


class ComputedDagIds(unittest.TestCase):
    def test_a_dag_named_unknown_is_not_taken_for_one_whose_id_is_computed(self):
        data = analyze(
            main=HEAD + "import company\nwith DAG('unknown'): pass\nwith DAG(company.name()): pass"
        )
        by_line = {d["defined_at"]: d["dag_id"] for d in data["dags"]}
        self.assertEqual(by_line["main.py:4"], "unknown")
        self.assertNotEqual(by_line["main.py:5"], "unknown")

    def test_every_dag_whose_id_is_computed_is_listed(self):
        data = analyze(
            main=HEAD + "import company\nwith DAG(company.a()): pass\nwith DAG(company.b()): pass"
        )
        self.assertEqual([d["defined_at"] for d in data["dags"]], ["main.py:4", "main.py:5"])
        self.assertEqual(data["totals"]["dags"], 2)


class SameLine(unittest.TestCase):
    def test_the_doubt_named_for_a_file_does_not_depend_on_the_hash_seed(self):
        source = HEAD + "import company\ncompany.b(); company.a()\n"
        expected = "line 4: calls company.a from a package that was not analyzed"
        for seed in range(1, 9):
            with self.subTest(seed=seed), tempfile.TemporaryDirectory() as root:
                Path(root, "main.py").write_text(source)
                out = Path(root, "out.json")
                subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "analyzer",
                        root,
                        "--json",
                        str(out),
                        "--summary",
                        "/dev/null",
                    ],
                    cwd=Path(__file__).parents[1],
                    env={**os.environ, "PYTHONHASHSEED": str(seed)},
                    capture_output=True,
                    check=True,
                )
                self.assertEqual(json.loads(out.read_text())["other_files"][0]["why"], expected)


class Arguments(unittest.TestCase):
    HELPER = "def f(p='a'):\n BashOperator(task_id='x', bash_command='', pool=p)\n"

    def pools(self, call):
        return one(f"{self.HELPER}with DAG('a'):\n {call}")["pools"]

    def test_defaults_are_read_where_the_function_is_defined(self):
        dag = one(
            "from lib import f\nPOOL = 'b'\nwith DAG('a'):\n f()",
            lib="from airflow.providers.standard.operators.bash import BashOperator\n"
            "POOL = 'a'\ndef f(p=POOL):\n BashOperator(task_id='x', bash_command='', pool=p)\n",
        )
        self.assertEqual(dag["pools"], {"a": 1})

    def test_arguments_from_a_dict_literal_are_bound(self):
        self.assertEqual(self.pools("f(**{'p': 'b'})"), {"b": 1})

    def test_arguments_from_an_unreadable_dict_are_not_known(self):
        self.assertEqual(self.pools("f(**dict(zip(['p'], ['b'])))"), {"unknown": 1})

    def test_arguments_from_a_star_are_not_known(self):
        self.assertEqual(self.pools("f(*['b'])"), {"unknown": 1})

    def test_arguments_given_by_name_stay_known_next_to_a_star_star(self):
        self.assertEqual(self.pools("f('b', **dict(zip([], [])))"), {"b": 1})


class CurrentTime(unittest.TestCase):
    def verdict(self, call):
        return one(f"import time\nwith DAG('a'): {call}")["classification"]

    def test_every_read_of_the_clock_needs_inputs(self):
        for call in (
            "time.time()",
            "time.time_ns()",
            "time.monotonic()",
            "time.monotonic_ns()",
            "time.perf_counter()",
            "time.process_time()",
            "time.clock_gettime(0)",
            "time.localtime()",
            "time.gmtime()",
            "time.ctime()",
            "time.asctime()",
            "time.strftime('%Y')",
        ):
            with self.subTest(call):
                self.assertEqual(self.verdict(call), "needs_inputs")

    def test_a_given_time_is_not_a_read_of_the_clock(self):
        for call in (
            "time.localtime(0)",
            "time.gmtime(0)",
            "time.ctime(0)",
            "time.strftime('%Y', time.gmtime(0))",
            "time.mktime(time.gmtime(0))",
            "time.sleep(0)",
        ):
            with self.subTest(call):
                self.assertEqual(self.verdict(call), "convertible")


class Features(unittest.TestCase):
    def test_counts(self):
        dag = one("""
            from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
            from airflow.sdk import TriggerRule
            ARGS = {"pool": "crm", "on_failure_callback": print}
            with DAG("a", schedule=[Asset("x")], default_args=ARGS):
                wait = TimeDeltaSensor(task_id="w", delta=1, pool="slow")
                @task(trigger_rule=TriggerRule.ALL_DONE)
                def one(x): ...
                one.expand(x=[1, 2])
                one.override(trigger_rule="none_failed")(1)
                BashOperator.partial(task_id="b").expand(bash_command=["true"])
        """)
        self.assertEqual(
            [r["message"].split(",")[0] for r in dag["reasons"]], ["its schedule depends on assets"]
        )
        self.assertEqual(dag["operators"], {"@task": 2, "BashOperator": 1, "TimeDeltaSensor": 1})
        self.assertEqual(dag["trigger_rules"], {"all_done": 1, "none_failed": 1})
        self.assertEqual(dag["pools"], {"crm": 1, "slow": 1})
        self.assertEqual(dag["sensors"], {"TimeDeltaSensor": 1})
        self.assertEqual(dag["mapped_tasks"], {"@task": 1, "BashOperator": 1})
        self.assertEqual(dag["callbacks"], {"on_failure_callback": 1})
        self.assertEqual(dag["timetables"], {"assets": 1})


@unittest.skipUnless(
    os.environ.get("TEST_DATABASE_URL") and shutil.which("psql"), "needs TEST_DATABASE_URL and psql"
)
class BaselineSql(unittest.TestCase):
    """Delays are 1..100 s queued and 2..200 s running, so the percentiles are known."""

    TABLE = "(scheduled_dttm timestamptz, queued_dttm timestamptz, start_date timestamptz)"
    ROWS = (
        "SELECT t, t + n * interval '1 s', t + 3 * n * interval '1 s' FROM generate_series({}) n, "
        "(SELECT date_trunc('hour', now()) - interval '5 hours' AS t) x"
    )

    def psql(self, *args):
        result = subprocess.run(
            ["psql", os.environ["TEST_DATABASE_URL"], "-XqAt", "-v", "ON_ERROR_STOP=1", *args],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PGOPTIONS": f"-c search_path={self.schema}"},
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.split()

    def test_both_schema_layouts_give_the_same_numbers(self):
        sql = Path(__file__).parents[1] / "analyzer/sql"
        for history in (False, True):
            with self.subTest(history=history):
                self.schema = f"baseline_{os.getpid()}_{int(history)}"
                setup = f"CREATE SCHEMA {self.schema}; CREATE TABLE task_instance {self.TABLE};"
                split = ("1, 60", "61, 100") if history else ("1, 100",)
                setup += f"INSERT INTO task_instance {self.ROWS.format(split[0])};"
                if history:
                    setup += f"CREATE TABLE task_instance_history {self.TABLE};"
                    setup += f"INSERT INTO task_instance_history {self.ROWS.format(split[1])};"
                try:
                    self.psql("-c", setup)
                    rows = self.psql("-v", "days=7", "-F", ",", "-f", str(sql / "start_delays.sql"))
                    queued = [
                        r.split(",")[2:] for r in rows if "scheduled" in r or r.startswith(">")
                    ]
                    text = " ".join(rows)
                    self.assertIn("queued,100,50.500,95.050,99.010,0", text, queued)
                    load = self.psql("-v", "days=7", "-F", ",", "-f", str(sql / "load.sql"))
                    self.assertEqual(
                        sum(int(r.split(",")[1]) for r in load if r.count(",") == 2), 100
                    )
                finally:
                    self.psql("-c", f"DROP SCHEMA IF EXISTS {self.schema} CASCADE")


class AirflowExamples(unittest.TestCase):
    def test_every_example_is_classified(self):
        try:
            spec = importlib.util.find_spec("airflow.example_dags")
        except ImportError:
            spec = None
        if spec is None:
            self.skipTest("Airflow is not installed")
        data = report(Path(next(iter(spec.submodule_search_locations)))).to_json()
        self.assertGreater(data["totals"]["dags"], 80)
        loops = [d for d in data["dags"] if d["file"] == "example_task_loops.py"]
        self.assertTrue(loops and all(d["classification"] == "blocked" for d in loops))
        found = {(d["file"], d["dag_id"]): d["classification"] for d in data["dags"]}
        for key, verdict in {
            ("example_branch_labels.py", "example_branch_labels"): "convertible",
            ("example_complex.py", "example_complex"): "convertible",
            ("example_asset_alias.py", "asset_s3_bucket_producer"): "blocked",
            ("example_asset_alias.py", "asset_s3_bucket_consumer"): "blocked",
        }.items():
            self.assertEqual(found.get(key), verdict, key)


class Limits(unittest.TestCase):
    """A DAG file may hold anything: none of it may take long, use much memory or lose the file."""

    def messages(self, dag):
        return [reason["message"] for reason in dag["reasons"]]

    def test_a_huge_field_width_leaves_the_id_unknown(self):
        dag = one("N = 7\nwith DAG(f'a_{N:>5000}'): pass")
        self.assertEqual(dag["classification"], "unknown")

    def test_a_long_computed_string_leaves_the_id_unknown(self):
        doubled = "".join(f"C{n} = C{n - 1} + C{n - 1}\n" for n in range(1, 12))
        dag = one(f"C0 = 'abcdefghij'\n{doubled}with DAG(C11): pass")
        self.assertEqual(dag["classification"], "unknown")

    def test_a_long_string_from_f_strings_leaves_the_id_unknown(self):
        # 20 doublings of ten characters are 10 MB; a few more would use all memory.
        doubled = "".join(f"C{n} = f'{{C{n - 1}}}{{C{n - 1}}}'\n" for n in range(1, 21))
        dag = one(f"C0 = 'abcdefghij'\n{doubled}with DAG(C20): pass")
        self.assertEqual(dag["classification"], "unknown")

    def test_a_constant_is_read_once_however_often_it_is_used(self):
        # Read again at every use, 40 doublings would be 2**40 reads.
        doubled = "".join(f"C{n} = C{n - 1} + C{n - 1}\n" for n in range(1, 41))
        dag = one(f"C0 = ''\n{doubled}with DAG('a' + C40): pass")
        self.assertEqual(dag["dag_id"], "a")

    def test_a_constant_defined_through_itself_is_unknown(self):
        dag = one("A = B\nB = A\nwith DAG(A): pass")
        self.assertEqual(dag["classification"], "unknown")

    def test_a_lambda_that_calls_itself_is_reported(self):
        dag = one("f = lambda: f()\nwith DAG('a'):\n f()")
        self.assertIn("a lambda calls itself", self.messages(dag))

    def test_lambdas_count_as_followed_calls(self):
        # 2**12 calls, more than the analyzer follows in one file.
        doubled = "".join(f"f{n} = lambda: (f{n - 1}(), f{n - 1}())\n" for n in range(1, 13))
        dag = one(f"f0 = lambda: 1\n{doubled}with DAG('a'):\n f12()")
        self.assertIn("too many nested calls to follow", self.messages(dag))


class Constants(unittest.TestCase):
    def test_a_constant_is_read_where_its_module_defines_it(self):
        dag = one("X = 'a'\nY = X + 'b'\ndef f(X):\n with DAG(Y): pass\nf('z')")
        self.assertEqual(dag["dag_id"], "ab")


def outputs(**files):
    """The JSON report and the Markdown summary of the files."""
    with tempfile.TemporaryDirectory() as root:
        for name, source in files.items():
            path = Path(root, f"{name}.py")
            path.parent.mkdir(exist_ok=True)
            path.write_text(textwrap.dedent(source))
        result = report(Path(root))
        return result.to_json(), result.to_markdown(20)


class Counts(unittest.TestCase):
    """One test per thing that is counted to tell what moving a DAG takes."""

    def test_provider_packages_and_their_classes(self):
        dag = one("""
            from airflow.providers.amazon.aws.hooks.s3 import S3Hook
            from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
            from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

            class Load(SQLExecuteQueryOperator): pass

            with DAG("a"):
                S3KeySensor(task_id="s", bucket_key="k")
                Load(task_id="l", sql="q")
                @task
                def copy():
                    S3Hook(aws_conn_id="lake").load_string("x", "k")
                copy()
        """)
        self.assertEqual(
            sorted(dag["providers"]),
            [
                "airflow.providers.amazon",
                "airflow.providers.common.sql",
                "airflow.providers.standard",
            ],
        )
        self.assertEqual(
            dag["provider_classes"],
            {
                "airflow.providers.amazon S3Hook": 1,
                "airflow.providers.amazon S3KeySensor": 1,
                "airflow.providers.common.sql SQLExecuteQueryOperator": 1,
            },
        )

    def test_a_provider_that_only_a_helper_of_the_tree_imports(self):
        data, _ = outputs(
            main="""
                from airflow.sdk import DAG
                import helper
                with DAG("a"): pass
            """,
            helper="from airflow.providers.slack.notifications import slack",
        )
        self.assertEqual(data["dags"][0]["providers"], {"airflow.providers.slack": 1})

    def test_a_limit_of_zero_is_counted_and_a_setting_left_off_is_not(self):
        # Both limits have a counterpart, so the verdict alone does not tell 0 from no limit.
        for argument, counted in (
            ("max_active_tis_per_dag=0", {"max_active_tis_per_dag": 1}),
            ("max_active_tis_per_dagrun=0", {"max_active_tis_per_dagrun": 1}),
            ("max_active_tis_per_dag=None", {}),
            ("depends_on_past=False", {}),
        ):
            with self.subTest(argument):
                body = f"with DAG('a'):\n BashOperator(task_id='x', bash_command='', {argument})"
                self.assertEqual(one(body)["unbuilt_task_arguments"], counted)

    def test_a_file_without_dags_that_needs_something_missing_is_not_determined(self):
        data, _ = outputs(
            helpers="from airflow.providers.standard.operators.hitl import HITLOperator  # DAGs"
        )
        self.assertEqual(data["totals"]["files_not_determined"], 1)

    def test_the_sample_says_what_a_convertible_dag_has_only_in_part(self):
        _, summary = outputs(main=HEAD + "with DAG('a'):\n BashOperator(task_id='x')")
        self.assertIn("| convertible | partly there: shell commands |", summary)

    def test_connection_ids_and_never_a_value(self):
        data, summary = outputs(
            main=HEAD
            + textwrap.dedent("""
                from airflow.sdk import BaseHook, Connection
                from airflow.providers.postgres.hooks.postgres import PostgresHook
                import company
                CONN = "by_constant"
                SHADOWED = "not_this_one"
                password = Connection.get("at_parse").password
                with DAG("a", default_args={"postgres_conn_id": "from_defaults"}):
                    BashOperator(task_id="x", bash_command="{{ conn.in_template.password }}",
                                 http_conn_id=CONN, ssh_conn_id=company.pick(),
                                 op_kwargs={"warehouse_conn_id": "in_op_kwargs"})
                    @task
                    def t(given, SHADOWED):
                        BaseHook.get_connection("in_task")
                        BaseHook.get_connection(given)
                        BaseHook.get_connection(SHADOWED)
                        PostgresHook()
                        PostgresHook(postgres_conn_id="postgres://user:hunter2@host/db")
                    t("x", "y")
            """)
        )
        self.assertEqual(
            data["dags"][0]["connections"],
            {
                "at_parse": 1,
                "by_constant": 1,
                "computed": 3,
                "from_defaults": 1,
                "in_op_kwargs": 1,
                "in_task": 1,
                "in_template": 1,
                "not an id": 1,
                "not named": 1,
            },
        )
        self.assertNotIn("hunter2", json.dumps(data) + summary)

    def test_variables_read_at_parse_time_and_inside_tasks(self):
        data, summary = outputs(
            main=HEAD
            + textwrap.dedent("""
                region = Variable.get("at_parse", default_var="hunter2")
                with DAG("a"):
                    BashOperator(
                        task_id="x",
                        bash_command="{{ var.value.templated }} {{ var.json.get('asked') }}")
                    @task
                    def t(name):
                        Variable.get(key="in_task")
                        Variable.get(name)
                        Variable.set("written", "hunter2")
                    t("n")
            """)
        )
        dag = data["dags"][0]
        self.assertEqual(dag["variables_at_parse"], {"at_parse": 1})
        self.assertEqual(
            dag["variables_in_tasks"], {"asked": 1, "computed": 1, "in_task": 1, "templated": 1}
        )
        self.assertNotIn("hunter2", json.dumps(data) + summary)

    def test_explicit_xcom_and_return_values_are_counted_apart(self):
        dag = one("""
            from airflow.providers.standard.operators.python import PythonOperator

            def push(ti):
                ti.xcom_push(key="k", value=1)

            with DAG("a"):
                @task
                def make(): return 1
                @task
                def use(x, y=None):
                    context()["ti"].xcom_pull(task_ids="make")
                first = PythonOperator(task_id="p", python_callable=push)
                made = make()
                use(made, first.output)
                use(make())
                BashOperator(task_id="b",
                             bash_command="{{ ti.xcom_pull(task_ids='p', dag_id='other') }}")
        """)
        self.assertEqual(
            dag["xcom"],
            {"return value": 3, "xcom_pull": 1, "xcom_pull from another DAG": 1, "xcom_push": 1},
        )

    def test_templates_by_the_first_part_of_the_name(self):
        dag = one("""
            SQL = (
                "select '{{ ds }}' where {{ params.region | default('x') }} is not none"
                " and {{ data_interval_start.strftime('%Y') }}"
            )
            with DAG("a"):
                BashOperator(
                    task_id="x", bash_command=SQL,
                    env={"A": "{{ macros.ds_add(ds, 1) }}", "B": f"{{{{ var.value.{SQL} }}}}"})
                BashOperator(task_id="y", bash_command="echo {name} {{ my_macro(key='a') }}")
        """)
        self.assertEqual(
            sorted(dag["templates"]),
            ["data_interval_start", "ds", "macros", "my_macro", "params", "var"],
        )

    def test_control_flow(self):
        dag = one("""
            from airflow.sdk import setup, teardown
            from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
            from airflow.providers.standard.operators.python import (
                BranchPythonOperator,
                ShortCircuitOperator,
            )
            from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
            from airflow.providers.standard.sensors.external_task import ExternalTaskSensor

            with DAG("a"):
                BranchPythonOperator(task_id="b", python_callable=print)
                @task.branch
                def choose(): return "x"
                choose()
                ShortCircuitOperator(task_id="s", python_callable=print)
                LatestOnlyOperator(task_id="l")
                TriggerDagRunOperator(task_id="t", trigger_dag_id="other")
                ExternalTaskSensor(task_id="e", external_dag_id="other")
                @setup
                def make(): ...
                @teardown
                def drop(): ...
                make() >> drop()
                BashOperator(task_id="c", bash_command="true").as_teardown()
        """)
        self.assertEqual(
            dag["control_flow"],
            {
                "ExternalTaskSensor": 1,
                "TriggerDagRunOperator": 1,
                "branch": 2,
                "latest only": 1,
                "setup": 1,
                "short circuit": 1,
                "teardown": 2,
            },
        )
        self.assertEqual(
            dag["blocked_by"],
            [
                "branching",
                "short circuit and skip conditions",
                "starting another DAG",
                "waiting for another DAG",
            ],
        )
        self.assertEqual(dag["reasons"], [])

    def test_what_a_task_is_mapped_over(self):
        dag = one("""
            import company
            with DAG("a"):
                @task
                def t(x): ...
                made = t(1)
                t.expand(x=made)
                t.expand(x=[{"k": 1}, {"k": 2}])
                t.expand(x=company.values())
        """)
        self.assertEqual(
            dag["control_flow"],
            {
                "mapped over a computed value": 1,
                "mapped over a task's output": 1,
                "mapped over values in the file": 1,
            },
        )
        self.assertEqual(dag["blocked_by"], ["mapping over a task's output"])

    def test_catchup_and_deferrable_operators(self):
        dag = one("""
            from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
            with DAG("a", catchup=True, schedule="0 3 * * *",
                     default_args={"deferrable": True}):
                TimeDeltaSensor(task_id="w", delta=1, deferrable=True)
        """)
        self.assertEqual(dag["scheduling"], {"catchup=True": 1, "deferrable=True": 2})

    def test_unbuilt_arguments_by_name_where_zero_is_a_limit(self):
        dag = one("""
            with DAG("a", fail_fast=True, dagrun_timeout=1,
                     default_args={"depends_on_past": True}):
                BashOperator(task_id="x", bash_command="", max_active_tis_per_dag=0,
                             max_active_tis_per_dagrun=0, run_as_user="u")
                BashOperator(task_id="y", bash_command="", max_active_tis_per_dag=None, outlets=[])
        """)
        self.assertEqual(dag["unbuilt_dag_arguments"], {"dagrun_timeout": 1, "fail_fast": 1})
        self.assertEqual(
            dag["unbuilt_task_arguments"],
            {
                "depends_on_past": 1,
                "max_active_tis_per_dag": 1,
                "max_active_tis_per_dagrun": 1,
                "run_as_user": 1,
            },
        )

    def test_text_kept_in_a_name_or_a_notifier_is_read_for_templates(self):
        dag = one("""
            from airflow.sdk import DAG
            from airflow.providers.standard.operators.bash import BashOperator
            from airflow.providers.smtp.notifications.smtp import SmtpNotifier

            notice = SmtpNotifier(to="x", subject="{{ run_id }}")
            with DAG("a"):
                command = "echo {{ ds }} && {{ ti.xcom_push(key='k', value=1) }}"
                first = BashOperator(task_id="x", bash_command=command,
                                     on_failure_callback=notice)
                BashOperator(task_id="y", bash_command="true", env={"A": first.output})
        """)
        self.assertEqual(dag["templates"], {"ds": 1, "run_id": 1, "ti": 1})
        self.assertEqual(dag["xcom"], {"return value": 1, "xcom_push": 1})

    def test_a_setting_assigned_after_the_task_is_made(self):
        dag = one("""
            from airflow.sdk import DAG
            from airflow.providers.standard.operators.bash import BashOperator

            with DAG("a"):
                last = BashOperator(task_id="x", bash_command="true")
                last.trigger_rule = "none_failed"
        """)
        self.assertEqual(dag["trigger_rules"], {"none_failed": 1})
        self.assertEqual(dag["blocked_by"], ["trigger rule none_failed"])

    def test_what_a_looped_task_group_does_is_counted(self):
        dag = one("""
            from airflow.sdk import dag, task, task_group, Variable

            @dag
            def d():
                @task_group
                def batch():
                    @task
                    def items(): return [Variable.get("inside_a_loop")]
                    @task
                    def process(value): ...
                    process.expand(value=items())

                def ready(): return Variable.get("in_the_condition")
                batch.loop(max_iterations=3, until=ready)

            d()
        """)
        self.assertEqual(dag["variables_in_tasks"], {"in_the_condition": 1, "inside_a_loop": 1})
        self.assertEqual(dag["blocked_by"], ["mapping over a task's output", "task loops"])

    def test_branch_operators_and_asset_timetables_by_other_names(self):
        dag = one("""
            from airflow.sdk import DAG
            from airflow.providers.standard.operators.hitl import HITLBranchOperator
            from airflow.timetables.simple import PartitionedAssetTimetable

            with DAG("a", schedule=PartitionedAssetTimetable(assets=None)):
                HITLBranchOperator(task_id="x", subject="s", options=["y"])
        """)
        self.assertEqual(dag["control_flow"], {"branch": 1})
        self.assertEqual(dag["blocked_by"], ["assets", "branching", "human-in-the-loop tasks"])


SENSOR_IMPORT = "from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor\n"
THREE_FILES = {
    "first": SENSOR_IMPORT
    + textwrap.dedent("""
        from airflow.sdk import DAG
        with DAG("first", schedule="@daily"):
            TimeDeltaSensor(task_id="w", delta=1)
    """),
    "second": SENSOR_IMPORT
    + textwrap.dedent("""
        import company
        from airflow.sdk import DAG, task
        with DAG("second", catchup=True):
            TimeDeltaSensor(task_id="w", delta=1)
            @task.branch
            def choose(): return "x"
            choose()
            company.more()
    """),
    "third": textwrap.dedent("""
        from airflow.sdk import dag, task

        @dag
        def third():
            @task
            def make(): return 1
            @task
            def use(x): ...
            use(make())

        third()
    """),
}


class GapTable(unittest.TestCase):
    """Three DAG files: what stands in the way, and how many DAGs each thing holds up."""

    def test_gaps_over_three_files(self):
        data, summary = outputs(**THREE_FILES)
        self.assertEqual(
            [(gap["needs"], gap["status"], gap["dags"]) for gap in data["totals"]["gaps"]],
            [("sensors", "missing", 2), ("branching", "missing", 1), ("catchup=True", "partly", 1)],
        )
        self.assertEqual(
            data["totals"]["classification"],
            {"blocked": 2, "manual": 0, "unknown": 0, "needs_inputs": 0, "convertible": 1},
        )
        self.assertEqual(
            {d["dag_id"]: d["blocked_by"] for d in data["dags"]},
            {"first": ["sensors"], "second": ["branching", "sensors"], "third": []},
        )
        self.assertLess(summary.index("| sensors |"), summary.index("| Classification |"))
        self.assertIn(
            "1 of 3 DAGs were read in full and need nothing that is missing; "
            "0 more could not be settled.",
            summary,
        )
        self.assertIn("1 DAG has parts that could not be read", summary)
        self.assertNotIn("unchanged", json.dumps(data) + summary)


def verdicts(data):
    return {d["dag_id"]: (d["classification"], d["blocked_by"]) for d in data["dags"]}


class CountedOrSaidNot(unittest.TestCase):
    """Ways of writing a DAG that must not drop a need from the numbers, or overstate them."""

    def test_default_args_wherever_the_tree_keeps_them(self):
        data, _ = outputs(
            **{
                "common/shared": """
                    BASE = {"retries": 2, "postgres_conn_id": "dwh", "depends_on_past": True}

                    def defaults():
                        return {"mysql_conn_id": "shop", "depends_on_past": True}
                """,
                "main": """
                    from airflow.sdk import DAG
                    from airflow.providers.standard.operators.empty import EmptyOperator
                    from common.shared import BASE, defaults

                    with DAG("imported", default_args=BASE):
                        EmptyOperator(task_id="a")
                    with DAG("merged", default_args={**BASE, "owner": "me"}):
                        EmptyOperator(task_id="a")
                    with DAG("returned", default_args=defaults()):
                        EmptyOperator(task_id="a")

                    def make():
                        args = {"postgres_conn_id": "local", "depends_on_past": True}
                        with DAG("in_a_factory", default_args=args):
                            EmptyOperator(task_id="a")

                    make()
                """,
            }
        )
        needs = ("blocked", ["waiting for the previous run"])
        ids = {"imported": "dwh", "merged": "dwh", "returned": "shop", "in_a_factory": "local"}
        self.assertEqual(verdicts(data), dict.fromkeys(ids, needs))
        self.assertEqual(
            {d["dag_id"]: (d["connections"], d["partly"]) for d in data["dags"]},
            {name: ({conn_id: 1}, ["connections"]) for name, conn_id in ids.items()},
        )

    def test_default_args_that_cannot_be_read_in_full(self):
        data, summary = outputs(
            main="""
                import company
                from airflow.sdk import DAG

                EXTENDED = {"owner": "me"}
                EXTENDED["pool"] = "p"

                with DAG("built", default_args=company.defaults()): pass
                with DAG("in_part", default_args={**company.more(), "sla": 1}): pass
                with DAG("extended", default_args=EXTENDED): pass
                if company.PRODUCTION:
                    CHOSEN = {"depends_on_past": True}
                else:
                    CHOSEN = {}
                with DAG("chosen", default_args=CHOSEN): pass
            """,
            # In a file of its own: what is unread outside a DAG counts for every DAG of a file.
            other="""
                from airflow.sdk import DAG
                with DAG("without", default_args=None): pass
            """,
        )
        self.assertEqual(
            {d["dag_id"]: d["classification"] for d in data["dags"]},
            {
                "built": "unknown",
                "in_part": "blocked",
                "extended": "unknown",
                "chosen": "unknown",
                "without": "convertible",
            },
        )
        unread = "default_args cannot be read statically"
        self.assertEqual(
            {d["dag_id"] for d in data["dags"] if unread in [r["message"] for r in d["reasons"]]},
            {"built", "in_part", "extended", "chosen"},
        )
        self.assertIn(
            "1 of 5 DAGs were read in full and need nothing that is missing; "
            "3 more could not be settled.",
            summary,
        )
        self.assertIn("3 unknown", summary)
        self.assertIn("4 DAGs have parts that could not be read", summary)

    def test_a_subclass_needs_what_its_base_class_needs(self):
        data, _ = outputs(
            ops="""
                from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
                from airflow.providers.docker.operators.docker import DockerOperator
                from airflow.providers.standard.operators.bash import BashOperator
                class Pod(KubernetesPodOperator): pass
                class Box(DockerOperator): pass
                class Shell(BashOperator): pass
            """,
            main="""
                from airflow.sdk import DAG
                from airflow.providers.google.cloud.operators.kubernetes_engine import (
                    GKEStartPodOperator,
                )
                from ops import Box, Pod, Shell
                with DAG("pod"): Pod(task_id="a", image="x")
                with DAG("box"): Box(task_id="a", image="x")
                with DAG("shell"): Shell(task_id="a", bash_command="ls")
                with DAG("hosted"): GKEStartPodOperator(task_id="a", gcp_conn_id="g")
            """,
        )
        image = "a container image of a task's own"
        self.assertEqual(
            {d["dag_id"]: (d["blocked_by"], d["partly"]) for d in data["dags"]},
            {
                "pod": ([image], []),
                "box": ([image], []),
                "shell": ([], ["shell commands"]),
                "hosted": ([image], ["connections"]),
            },
        )

    def test_a_provider_operator_without_a_connection_id_takes_one_by_default(self):
        data, _ = outputs(
            main="""
                from airflow.sdk import DAG
                from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
                from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
                from airflow.providers.standard.operators.empty import EmptyOperator
                from airflow.sensors.s3_key_sensor import S3KeySensor
                from airflow.operators.bash_operator import BashOperator
                from airflow.providers.standard.sensors.filesystem import FileSensor
                with DAG("sql"): SQLExecuteQueryOperator(task_id="a", sql="select 1")
                with DAG("old_sensor"): S3KeySensor(task_id="a", bucket_key="k")
                with DAG("none_needed"):
                    EmptyOperator(task_id="a") >> BashOperator(task_id="b", bash_command="x")
                with DAG("pod"): KubernetesPodOperator(task_id="a", image="x")
                with DAG("file"): FileSensor(task_id="a", filepath="x")
            """
        )
        self.assertEqual(
            {d["dag_id"]: d["connections"] for d in data["dags"]},
            {
                "sql": {"not named": 1},
                "old_sensor": {"not named": 1},
                "file": {"not named": 1},
                "none_needed": {},
                "pod": {},
            },
        )

    def test_the_schedule_is_read_under_its_old_names_too(self):
        data, _ = outputs(
            main="""
                from datetime import timedelta
                from airflow import DAG
                from airflow.timetables.base import Timetable
                class Holidays(Timetable): pass
                with DAG("cron", schedule_interval="0 3 * * *"): pass
                with DAG("delta", schedule_interval=timedelta(hours=1)): pass
                with DAG("own", timetable=Holidays()): pass
            """
        )
        self.assertEqual(
            {d["dag_id"]: (d["classification"], d["timetables"]) for d in data["dags"]},
            {
                "cron": ("manual", {"cron": 1}),
                "delta": ("manual", {"timedelta": 1}),
                "own": ("blocked", {"custom timetable": 1}),
            },
        )

    def test_the_headline_counts_only_what_is_settled(self):
        _, summary = outputs(
            main="""
                import company
                from airflow.sdk import DAG
                with DAG("plain"): pass
                with DAG("unread"): company.more()
                with DAG("old", schedule_interval=None): pass
            """
        )
        self.assertIn(
            "\n1 of 3 DAGs were read in full and need nothing that is missing; "
            "2 more could not be settled.\n"
            "Of the 1: 1 convertible, 0 need inputs. Of the 2: 1 unknown, 1 manual.",
            summary,
        )

    def test_a_notifier_takes_its_default_connection(self):
        data, _ = outputs(
            main="""
                from airflow.sdk import DAG
                from airflow.providers.slack.notifications.slack import send_slack_notification
                with DAG("a", on_failure_callback=send_slack_notification(text="x")): pass
            """
        )
        self.assertEqual(data["dags"][0]["connections"], {"not named": 1})
        gaps = {gap["needs"]: gap["dags"] for gap in data["totals"]["gaps"]}
        self.assertEqual(gaps, {"callbacks on success or failure": 1, "connections": 1})

    def test_the_function_inside_partial_is_scanned(self):
        dag = one("""
            from functools import partial
            from airflow.providers.standard.operators.python import PythonOperator

            def load(table):
                Variable.get("inside_partial")

            def other():
                Variable.get("inside_a_kept_partial")

            bound = partial(other)
            with DAG("a"):
                PythonOperator(task_id="x", python_callable=partial(load, table="x"))
                PythonOperator(task_id="y", python_callable=bound)
        """)
        self.assertEqual(
            dag["variables_in_tasks"], {"inside_a_kept_partial": 1, "inside_partial": 1}
        )

    def test_raising_a_skip_is_a_short_circuit(self):
        dag = one("""
            from airflow.exceptions import AirflowSkipException
            with DAG("a"):
                @task
                def maybe():
                    raise AirflowSkipException("not today")
                maybe()
        """)
        self.assertEqual(dag["blocked_by"], ["short circuit and skip conditions"])

    def test_trigger_rules_under_their_old_names(self):
        dag = one("""
            from airflow.utils.trigger_rule import TriggerRule
            with DAG("a"):
                BashOperator(task_id="x", bash_command="x", trigger_rule="none_failed_or_skipped")
                BashOperator(task_id="y", bash_command="x", trigger_rule="dummy")
                BashOperator(task_id="z", bash_command="x", trigger_rule=TriggerRule.DUMMY)
        """)
        self.assertEqual(dag["trigger_rules"], {"always": 2, "none_failed_min_one_success": 1})
        self.assertEqual(dag["reasons"], [])

    def test_a_dag_of_an_imported_file_is_counted_once(self):
        data, _ = outputs(
            a="""
                from airflow.sdk import DAG
                BUCKET = "b"
                with DAG("producer"): pass
            """,
            b="""
                from airflow.sdk import DAG
                from a import BUCKET
                with DAG("consumer"): pass
            """,
        )
        self.assertEqual(sorted(d["dag_id"] for d in data["dags"]), ["consumer", "producer"])

    def test_pulling_from_the_dag_itself_is_not_another_dag(self):
        data, _ = outputs(
            main="""
                from airflow.sdk import DAG
                from airflow.providers.standard.operators.bash import BashOperator
                from airflow.providers.standard.operators.python import PythonOperator
                NAME = "me"

                def pull(ti, dag):
                    ti.xcom_pull(task_ids="x", dag_id=dag.dag_id)
                    ti.xcom_pull(task_ids="x", dag_id=NAME)
                    ti.xcom_pull("x", "me")

                with DAG(NAME):
                    PythonOperator(task_id="x", python_callable=pull)
                    BashOperator(
                        task_id="y", bash_command="{{ ti.xcom_pull('x', dag_id=dag.dag_id) }}"
                    )
                    BashOperator(task_id="z", bash_command="{{ ti.xcom_pull(dag_id='me') }}")

                with DAG("reader"):
                    PythonOperator(task_id="x", python_callable=pull)
            """
        )
        self.assertEqual(
            {d["dag_id"]: d["blocked_by"] for d in data["dags"]},
            {"me": [], "reader": ["reading another DAG's values"]},
        )

    def test_a_subdag_under_its_oldest_name_starts_another_dag(self):
        dag = one("""
            from airflow.operators.subdag_operator import SubDagOperator
            with DAG("a"):
                SubDagOperator(task_id="x", subdag=None)
        """)
        self.assertEqual(dag["blocked_by"], ["starting another DAG"])

    def test_a_reason_counts_a_dag_once(self):
        _, summary = outputs(
            main="""
                from airflow.sdk import DAG, Variable
                A = Variable.get("a")
                B = Variable.get("b")
                with DAG("a"): pass
            """
        )
        self.assertIn("while the file is parsed | 1 |", summary)

    def test_one_file_never_costs_the_report(self):
        files = {
            "odd": """
                from airflow.sdk import DAG
                from airflow.providers.standard.operators.python import PythonOperator
                class Op(PythonOperator):
                    def __init__(*args, **kwargs): pass
                class Helper:
                    def __init__(*args): pass
                    def run(*args): pass
                with DAG("odd"):
                    Op(task_id="a", python_callable=print)
                    Helper().run()
            """,
            "fine": "from airflow.sdk import DAG\nwith DAG('fine'): pass",
        }
        data, _ = outputs(**files)
        self.assertEqual(sorted(d["dag_id"] for d in data["dags"]), ["fine", "odd"])

        def fails(project, path):
            if path.name == "odd.py":
                raise KeyError("a defect of the analyzer")
            return scan_file(project, path)

        with mock.patch("analyzer.discover.scan_file", fails):
            data, _ = outputs(**files)
        self.assertEqual([d["dag_id"] for d in data["dags"]], ["fine"])
        self.assertEqual(data["totals"]["files_not_determined"], 1)

    def test_only_a_closed_block_gives_template_names(self):
        data, summary = outputs(
            main=r"""
                from airflow.sdk import DAG
                from airflow.providers.standard.operators.bash import BashOperator
                with DAG("a"):
                    BashOperator(task_id="a", bash_command="{{ } X=SENTINEL1 SENTINEL2")
                    BashOperator(task_id="b", bash_command='{{ "a\\"SENTINEL3" }}')
                    BashOperator(task_id="c", bash_command='{{ x ~ "it\\"s SENTINEL4" }}')
                    BashOperator(task_id="d", bash_command="{# {{ SENTINEL5 }} #}")
                    BashOperator(task_id="e", bash_command="{{ 'SENTINEL6 }}")
                    BashOperator(task_id="f", bash_command="{{ {{ SENTINEL7 {{ ds }}")
            """
        )
        self.assertEqual(data["dags"][0]["templates"], {"ds": 1, "x": 1})
        self.assertNotIn("SENTINEL", json.dumps(data) + summary)
        self.assertIn("textual match", summary)

    def test_old_import_paths_are_not_provider_packages(self):
        dag = one("""
            from airflow.operators.dummy import DummyOperator
            from airflow.operators.dummy_operator import DummyOperator as Older
            from airflow.hooks.postgres_hook import PostgresHook
            with DAG("a"):
                DummyOperator(task_id="x")
                Older(task_id="y")
                @task
                def t(): PostgresHook(postgres_conn_id="dwh")
                t()
        """)
        self.assertNotIn("airflow.operators", str(dag["providers"]) + str(dag["provider_classes"]))
        self.assertIn("(old import paths) PostgresHook", dag["provider_classes"])
        self.assertEqual(
            dag["partly"], ["connections", "operators and hooks under old import paths"]
        )

    def test_a_calendar_interval_is_not_a_fixed_one(self):
        data, _ = outputs(
            main="""
                from datetime import timedelta
                from dateutil.relativedelta import relativedelta
                from airflow.sdk import DAG
                HOURLY = timedelta(hours=1)
                MONTHLY = relativedelta(months=1)
                with DAG("named", schedule=HOURLY): pass
                with DAG("monthly", schedule=MONTHLY): pass
                with DAG("daily", schedule=relativedelta(days=1)): pass
            """
        )
        self.assertEqual(
            {d["dag_id"]: (d["timetables"], d["partly"]) for d in data["dags"]},
            {
                "named": ({"timedelta": 1}, []),
                "monthly": ({"calendar interval": 1}, ["calendar intervals"]),
                "daily": ({"timedelta": 1}, []),
            },
        )

    def test_a_subclass_of_the_external_sensor_is_counted_as_it_is(self):
        dag = one("""
            from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
            class Wait(ExternalTaskSensor): pass
            with DAG("a"): Wait(task_id="x", external_dag_id="y")
        """)
        self.assertEqual(dag["blocked_by"], ["waiting for another DAG"])

    def test_mapping_over_a_template_is_over_a_value_of_the_run(self):
        dag = one("""
            with DAG("a", params={"ids": [1]}):
                @task
                def one(x): ...
                one.expand(x="{{ params.ids }}")
        """)
        self.assertEqual(dag["blocked_by"], ["mapping over a value of the run"])

    def test_positional_arguments_of_hooks_and_pulls(self):
        dag = one("""
            from airflow.providers.postgres.hooks.postgres import PostgresHook
            from airflow.providers.http.hooks.http import HttpHook
            with DAG("a"):
                @task
                def t(ti):
                    PostgresHook("positional")
                    HttpHook("GET")
                    ti.xcom_pull("x", "other_dag")
                t()
        """)
        self.assertEqual(dag["connections"], {"not named": 1, "positional": 1})
        self.assertEqual(dag["xcom"], {"xcom_pull from another DAG": 1})

    def test_a_token_is_never_printed_as_an_id(self):
        # Made up, and built from parts so that no secret scanner takes this file for a leak.
        slack = "xo" + "xb-1111111111-made-up"
        github = "gh" + "p_madeup0000000000000000"
        aws = "AK" + "IA0000000000MADEUP"
        other = "s" + "k-made-up-0000"
        plain = "not" + "-a-known-shape-0000"
        data, summary = outputs(
            main=HEAD
            + textwrap.dedent(f"""
                from airflow.providers.slack.hooks.slack import SlackHook
                from airflow.providers.postgres.hooks.postgres import PostgresHook
                with DAG("a"):
                    @task
                    def t():
                        SlackHook("{slack}")
                        SlackHook("{plain}")
                        PostgresHook("{github}")
                        PostgresHook(postgres_conn_id="{aws}")
                        PostgresHook(postgres_conn_id="task-db")
                        Variable.get("{other}")
                    t()
                    BashOperator(task_id="x", bash_command="{{{{ var.value.{github} }}}}")
                    BashOperator(task_id="y", bash_command="{{{{ conn.{aws} }}}}")
            """)
        )
        printed = json.dumps(data) + summary
        for token in (slack, github, aws, other, plain):
            self.assertNotIn(token, printed)
        dag = data["dags"][0]
        self.assertEqual(sorted(dag["connections"]), ["not an id", "not named", "task-db"])
        self.assertEqual(sorted(dag["variables_in_tasks"]), ["not an id"])

    def test_the_summary_says_what_a_shared_helper_does_to_the_provider_counts(self):
        _, summary = outputs(
            main="""
                from airflow.sdk import DAG
                from airflow.providers.slack.notifications import slack
                with DAG("a"): pass
            """
        )
        self.assertIn("counts for every DAG that imports the helper", summary)

    def test_the_json_says_where_each_use_is(self):
        dag = one("""
            from airflow.providers.postgres.hooks.postgres import PostgresHook
            with DAG("a"):
                @task
                def t(): PostgresHook(postgres_conn_id="dwh")
                t()
        """)
        self.assertIn({"feature": "connections", "value": "dwh", "at": "main.py:7"}, dag["places"])

    def test_sla_the_marker_and_times_read_from_the_context(self):
        data, _ = outputs(
            main="""
                from datetime import timedelta
                from airflow.sdk import DAG, task, get_current_context
                from airflow.sensors.external_task import ExternalTaskMarker
                from airflow.providers.standard.operators.python import PythonOperator

                def windows(data_interval_start, **kwargs):
                    kwargs["ds"]

                with DAG("late", default_args={"sla": timedelta(hours=1)}): pass
                with DAG("marked"):
                    ExternalTaskMarker(task_id="m", external_dag_id="x", external_task_id="y")
                with DAG("windowed"):
                    PythonOperator(task_id="w", python_callable=windows)
                    @task
                    def t(**context):
                        ctx = get_current_context()
                        print(ctx["run_id"])
                        return context["logical_date"], get_current_context().get("dag_run")
                    t()
            """
        )
        by_id = {d["dag_id"]: d for d in data["dags"]}
        self.assertEqual(by_id["late"]["blocked_by"], ["deadlines and SLA callbacks"])
        self.assertEqual(by_id["marked"]["blocked_by"], ["waiting for another DAG"])
        self.assertEqual(by_id["marked"]["operators"], {"ExternalTaskMarker": 1})
        self.assertEqual(
            by_id["windowed"]["context"],
            {"dag_run": 1, "data_interval_start": 1, "ds": 1, "logical_date": 1, "run_id": 1},
        )
        self.assertEqual(by_id["windowed"]["partly"], ["other run context", "the run's time"])


KWARGS_UNREAD = "arguments passed through ** cannot be read statically"


def kwargs_dags(**files):
    """The DAGs by id, each with the messages of its reasons."""
    data, _ = outputs(**files)
    for dag in data["dags"]:
        dag["said"] = [reason["message"] for reason in dag["reasons"]]
    return {dag["dag_id"]: dag for dag in data["dags"]}


class HandedToTheBaseClass(unittest.TestCase):
    """What a class of the tree passes on through `**kwargs` is known where the class is called."""

    def test_one_level_and_two_levels(self):
        dags = kwargs_dags(
            ops="""
                from airflow.providers.standard.operators.python import PythonOperator

                class Step(PythonOperator):
                    def __init__(self, team="core", **kwargs):
                        super().__init__(**kwargs)

                class Child(Step):
                    def __init__(self, table, *args, **kwargs):
                        super(Child, self).__init__(*args, **kwargs)
            """,
            main="""
                from airflow.sdk import DAG
                from ops import Child, Step
                with DAG("one"):
                    Step(task_id="x", python_callable=print)
                with DAG("two"):
                    Child(
                        task_id="x", table="t", python_callable=print,
                        trigger_rule="all_failed", pool="etl",
                    )
            """,
        )
        self.assertEqual((dags["one"]["classification"], dags["one"]["said"]), ("convertible", []))
        self.assertEqual(dags["two"]["said"], [])
        self.assertEqual(dags["two"]["trigger_rules"], {"all_failed": 1})
        self.assertEqual(dags["two"]["pools"], {"etl": 1})

    def test_connection_ids_from_the_class_and_renamed_on_the_way(self):
        dags = kwargs_dags(
            ops="""
                from airflow.providers.postgres.operators.postgres import PostgresOperator

                class Warehouse(PostgresOperator):
                    def __init__(self, conn_id="warehouse", **kwargs):
                        super().__init__(postgres_conn_id=conn_id, **kwargs)

                class Source(Warehouse):
                    def __init__(self, source="erp", **kwargs):
                        super().__init__(conn_id=source, **kwargs)

                class Third(Source):
                    def __init__(self, **kwargs):
                        super().__init__(**kwargs)

                class Named:
                    def __init__(self):
                        self.named = True

                class Mixed(PostgresOperator, Named):
                    def __init__(self, conn_id="mixed", **kwargs):
                        super().__init__(postgres_conn_id=conn_id, **kwargs)

                class Keeps(PostgresOperator):
                    def __init__(self, log_conn_id=None, **kwargs):
                        self.log_conn_id = log_conn_id
                        super().__init__(**kwargs)

                class Notes(Keeps):
                    def __init__(self, **kwargs):
                        super().__init__(log_conn_id="log_store", **kwargs)

                class Required(PostgresOperator):
                    def __init__(self, conn_id=None, **kwargs):
                        super().__init__(postgres_conn_id=conn_id, **kwargs)
            """,
            main="""
                from airflow.sdk import DAG
                from ops import Mixed, Notes, Required, Source, Third, Warehouse
                with DAG("own_default"):
                    Warehouse(task_id="x", sql="select 1")
                with DAG("renamed"):
                    Warehouse(task_id="x", sql="select 1", conn_id="mart")
                with DAG("two_levels_default"):
                    Source(task_id="x", sql="select 1")
                with DAG("two_levels"):
                    Source(task_id="x", sql="select 1", source="crm")
                with DAG("from_default_args", default_args={"conn_id": "shared"}):
                    Required(task_id="x", sql="select 1")
                with DAG("none_given"):
                    Required(task_id="x", sql="select 1")
                with DAG("three_levels"):
                    Third(task_id="x", sql="select 1")
                with DAG("two_bases"):
                    Mixed(task_id="x", sql="select 1")
                with DAG("kept_on_the_way"):
                    Notes(task_id="x", sql="select 1", postgres_conn_id="dwh")
            """,
        )
        # One place each: an id is not counted again for each class it goes through.
        self.assertEqual(
            {dag_id: dag["connections"] for dag_id, dag in dags.items()},
            {
                "own_default": {"warehouse": 1},
                "renamed": {"mart": 1},
                "two_levels_default": {"erp": 1},
                "two_levels": {"crm": 1},
                "from_default_args": {"shared": 1},
                "none_given": {"not named": 1},
                "three_levels": {"erp": 1},
                "two_bases": {"mixed": 1},
                "kept_on_the_way": {"dwh": 1, "log_store": 1},
            },
        )
        self.assertEqual(
            {dag_id: dag["said"] for dag_id, dag in dags.items()}, {dag_id: [] for dag_id in dags}
        )

    def test_what_the_class_puts_into_kwargs_or_takes_out(self):
        dags = kwargs_dags(
            ops="""
                from airflow.providers.postgres.operators.postgres import PostgresOperator
                from airflow.providers.standard.operators.python import PythonOperator

                class Set(PythonOperator):
                    def __init__(self, **kwargs):
                        kwargs.setdefault("trigger_rule", "all_failed")
                        kwargs["pool"] = "heavy"
                        if "depends_on_past" not in kwargs:
                            kwargs["depends_on_past"] = True
                        super().__init__(**kwargs)

                class Popped(PostgresOperator):
                    def __init__(self, **kwargs):
                        self.attempts = kwargs.pop("attempts", 3)
                        source = kwargs.pop("conn_id", "mart")
                        super().__init__(postgres_conn_id=source, **kwargs)
                        print(kwargs)

                class Drops(PythonOperator):
                    def __init__(self, **kwargs):
                        kwargs.pop("pool", None)
                        super().__init__(**kwargs)

                class Deletes(PythonOperator):
                    def __init__(self, **kwargs):
                        del kwargs["pool"]
                        super().__init__(**kwargs)

                class GivesToDeletes(Deletes):
                    def __init__(self, **kwargs):
                        super().__init__(pool="gone", **kwargs)

                class Gives(Drops):
                    def __init__(self, **kwargs):
                        super().__init__(pool="gone", **kwargs)
            """,
            main="""
                from airflow.sdk import DAG
                from ops import Gives, GivesToDeletes, Popped, Set
                with DAG("set"):
                    Set(task_id="x", python_callable=print)
                with DAG("call_wins"):
                    Set(task_id="x", python_callable=print, trigger_rule="all_done")
                with DAG("popped"):
                    Popped(task_id="x", sql="select 1", conn_id="crm", attempts=5)
                with DAG("popped_default"):
                    Popped(task_id="x", sql="select 1")
                with DAG("dropped"):
                    Gives(task_id="x", python_callable=print)
                with DAG("deleted"):
                    GivesToDeletes(task_id="x", python_callable=print)
            """,
        )
        self.assertEqual(
            dags["set"]["blocked_by"], ["trigger rule all_failed", "waiting for the previous run"]
        )
        self.assertEqual(dags["set"]["pools"], {"heavy": 1})
        self.assertEqual(dags["call_wins"]["trigger_rules"], {"all_done": 1})
        self.assertEqual(sorted(dags["popped"]["connections"]), ["crm"])
        self.assertEqual(sorted(dags["popped_default"]["connections"]), ["mart"])
        self.assertEqual(dags["dropped"]["pools"], {})
        self.assertEqual(dags["deleted"]["pools"], {})
        for dag in dags.values():
            self.assertNotIn(KWARGS_UNREAD, dag["said"])

    def test_what_the_class_names_itself_is_read(self):
        dags = kwargs_dags(
            ops="""
                from airflow.providers.standard.operators.bash import BashOperator
                from airflow.providers.standard.operators.python import PythonOperator
                from airflow.sdk import Variable

                def _load():
                    Variable.get("inside_the_class")

                class Echo(BashOperator):
                    def __init__(self, **kwargs):
                        super().__init__(bash_command="echo {{ ds }}", **kwargs)

                class Load(PythonOperator):
                    def __init__(self, **kwargs):
                        super().__init__(python_callable=_load, **kwargs)

                class Base(PythonOperator):
                    def __init__(self, suffix="a", **kwargs):
                        Variable.get("in_the_parent")
                        super().__init__(python_callable=print, **kwargs)

                class Child(Base):
                    def __init__(self, **kwargs):
                        Base.__init__(self, **kwargs)

                class Grandchild(Child):
                    def __init__(self, **kwargs):
                        super().__init__(**kwargs)
            """,
            main="""
                from airflow.sdk import DAG
                from ops import Echo, Grandchild, Load
                with DAG("echo"):
                    Echo(task_id="x")
                with DAG("load"):
                    Load(task_id="x")
                with DAG("parent"):
                    Grandchild(task_id="x")
            """,
        )
        self.assertEqual(dags["echo"]["templates"], {"ds": 1})
        self.assertEqual(dags["load"]["variables_in_tasks"], {"inside_the_class": 1})
        self.assertEqual(dags["parent"]["variables_at_parse"], {"in_the_parent": 1})
        self.assertNotIn(KWARGS_UNREAD, dags["parent"]["said"])

    def test_old_decorators_and_hooks(self):
        dags = kwargs_dags(
            ops="""
                from airflow.providers.postgres.hooks.postgres import PostgresHook
                from airflow.providers.standard.operators.python import PythonOperator
                from airflow.utils.decorators import apply_defaults

                class Old(PythonOperator):
                    @apply_defaults
                    def __init__(self, *args, **kwargs):
                        PythonOperator.__init__(self, *args, **kwargs)

                class Older(Old):
                    @apply_defaults
                    def __init__(self, **kwargs):
                        super(Older, self).__init__(**kwargs)

                class Hook(PostgresHook):
                    def __init__(self, **kwargs):
                        super().__init__(**kwargs)
            """,
            main="""
                from airflow.sdk import DAG
                from ops import Hook, Old, Older
                with DAG("old"):
                    Old(task_id="x", python_callable=print)
                    Older(task_id="y", python_callable=print)
                with DAG("hook"):
                    Hook(postgres_conn_id="dwh").get_uri()
            """,
        )
        for dag in dags.values():
            self.assertNotIn(KWARGS_UNREAD, dag["said"])
        # Airflow 3 has no `apply_defaults`: the file does not load until the import is gone.
        self.assertEqual(dags["old"]["classification"], "manual")

    def test_the_connection_of_a_hook_class_of_the_tree(self):
        dags = kwargs_dags(
            ops="""
                from airflow.providers.postgres.hooks.postgres import PostgresHook

                class Hook(PostgresHook):
                    def __init__(self, postgres_conn_id="warehouse", **kwargs):
                        super().__init__(postgres_conn_id=postgres_conn_id, **kwargs)

                def load():
                    Hook().get_records("select 1")
            """,
            main="""
                from airflow.sdk import DAG
                from airflow.providers.standard.operators.python import PythonOperator
                from ops import Hook, load
                with DAG("at_parse"):
                    Hook().get_records("select 1")
                with DAG("in_task"):
                    PythonOperator(task_id="x", python_callable=load)
            """,
        )
        self.assertEqual(sorted(dags["at_parse"]["connections"]), ["warehouse"])
        # Inside a task the class is also read with its parameters unknown, so "computed" stays.
        self.assertIn("warehouse", dags["in_task"]["connections"])
        self.assertNotIn("not named", dags["in_task"]["connections"])

    def test_what_cannot_be_followed_stays_unread(self):
        dags = kwargs_dags(
            ops="""
                from airflow.providers.standard.operators.python import PythonOperator
                from company import patched

                def fill(options):
                    pass

                class Elsewhere(PythonOperator):
                    def __init__(self, **kwargs):
                        fill(kwargs)
                        super().__init__(**kwargs)

                class Updated(PythonOperator):
                    def __init__(self, **kwargs):
                        kwargs.update(pool="a")
                        super().__init__(**kwargs)

                class Sometimes(PythonOperator):
                    def __init__(self, heavy=False, **kwargs):
                        if heavy:
                            kwargs["pool"] = "a"
                        super().__init__(**kwargs)

                class Above(Updated):
                    def __init__(self, **kwargs):
                        super().__init__(**kwargs)

                class Wrapped(PythonOperator):
                    @patched
                    def __init__(self, **kwargs):
                        super().__init__(**kwargs)

                class Plain(PythonOperator):
                    def __init__(self, first=None, **kwargs):
                        super().__init__(**kwargs)
            """,
            main="""
                from airflow.sdk import DAG
                from ops import Above, Elsewhere, Plain, Sometimes, Updated, Wrapped

                with DAG("elsewhere"):
                    Elsewhere(task_id="x", python_callable=print)
                with DAG("updated"):
                    Updated(task_id="x", python_callable=print)
                with DAG("sometimes"):
                    Sometimes(task_id="x", python_callable=print)
                with DAG("above"):
                    Above(task_id="x", python_callable=print)
                with DAG("wrapped"):
                    Wrapped(task_id="x", python_callable=print)
                with DAG("at_the_call"):
                    Plain(task_id="x", python_callable=print, **SETTINGS)
                with DAG("call_in_the_call"):
                    Plain(task_id="x", python_callable=print, **build())
                with DAG("starred"):
                    Plain(*VALUES, task_id="x", python_callable=print)
                with DAG("for_the_dag", **settings()):
                    pass
            """,
        )
        self.assertEqual(
            {dag_id: KWARGS_UNREAD in dag["said"] for dag_id, dag in dags.items()},
            dict.fromkeys(dags, True),
        )
        self.assertNotIn("convertible", {dag["classification"] for dag in dags.values()})


def settled(dag):
    """All that is said of a DAG, but not which one it is or where it stands."""
    place = ("dag_id", "file", "defined_at", "reasons", "said")
    place += ("places", "providers", "provider_classes")  # these go by the lines of the source
    return {key: value for key, value in dag.items() if key not in place}


class HandedThroughAFunction(unittest.TestCase):
    """A function that passes its `**kwargs` on is read at each place that calls it."""

    def test_a_factory_of_another_file_called_directly_in_turn_and_in_a_loop(self):
        dags = kwargs_dags(
            make="""
                from airflow.providers.postgres.hooks.postgres import PostgresHook
                from airflow.providers.postgres.operators.postgres import PostgresOperator

                def query(name, **kwargs):
                    return PostgresOperator(task_id=name, sql="select 1", **kwargs)

                def twice(name, **kwargs):
                    query(name, **kwargs)

                def hook(**kwargs):
                    return PostgresHook(**kwargs)

                CONN = "of_the_factory_file"
            """,
            main="""
                from airflow.sdk import DAG
                from make import hook, query, twice
                with DAG("one"):
                    query("a", postgres_conn_id="dwh", pool="etl", trigger_rule="all_failed")
                with DAG("two"):
                    twice("a", postgres_conn_id="mart", pool="etl")
                with DAG("loop"):
                    for name in ["a", "b"]:
                        query(name, postgres_conn_id="dwh", pool="etl")
                with DAG("none_given"):
                    query("a")
                with DAG("hook"):
                    hook(postgres_conn_id="dwh")
                CONN = "dwh"
                with DAG("by_name"):
                    query("a", postgres_conn_id=CONN, pool=CONN)
            """,
        )
        self.assertEqual({d: dag["said"] for d, dag in dags.items() if dag["said"]}, {})
        self.assertEqual(
            {d: dag["connections"] for d, dag in dags.items()},
            {
                "one": {"dwh": 1},
                "two": {"mart": 1},
                "loop": {"dwh": 1},
                "none_given": {"not named": 1},
                "hook": {"dwh": 1},
                "by_name": {"dwh": 1},
            },
        )
        self.assertEqual([dags[d]["pools"] for d in ("one", "two", "loop")], [{"etl": 1}] * 3)
        self.assertEqual(dags["one"]["trigger_rules"], {"all_failed": 1})
        self.assertEqual(dags["by_name"]["pools"], {"dwh": 1})

    def test_what_the_call_gives_is_read_where_it_is_written(self):
        dags = kwargs_dags(
            make="""
                from airflow.providers.standard.operators.python import PythonOperator
                from airflow.sdk import Variable

                def step(name, **kwargs):
                    kwargs.setdefault("trigger_rule", "all_done")
                    kwargs["pool"] = "heavy"
                    chosen = kwargs.pop("deferred", True)
                    return PythonOperator(task_id=name, deferrable=chosen, **kwargs)

                def outer(name, **kwargs):
                    return step(name, **kwargs)

                def load():
                    Variable.get("of_the_factory_file")
            """,
            main="""
                from airflow.sdk import DAG, Variable
                from airflow.providers.standard.operators.python import PythonOperator
                from make import outer

                def load():
                    Variable.get("from_the_callable")

                def notify(context):
                    pass

                with DAG("d"):
                    first = PythonOperator(task_id="z", python_callable=print)
                    outer("a", python_callable=load, on_failure_callback=notify, deferred=False)
                    outer("b", python_callable=print, op_args=[first.output, "{{ ds }}"])
                with DAG("written"):
                    first = PythonOperator(task_id="z", python_callable=print)
                    PythonOperator(
                        task_id="a", python_callable=load, on_failure_callback=notify,
                        deferrable=False, trigger_rule="all_done", pool="heavy",
                    )
                    PythonOperator(
                        task_id="b", python_callable=print, op_args=[first.output, "{{ ds }}"],
                        deferrable=True, trigger_rule="all_done", pool="heavy",
                    )
            """,
        )
        dag = dags["d"]
        self.assertEqual(settled(dag), settled(dags["written"]))
        self.assertEqual(dag["said"], [])
        self.assertEqual(dag["variables_in_tasks"], {"from_the_callable": 1})
        self.assertEqual(dag["callbacks"], {"on_failure_callback": 1})
        self.assertEqual(dag["trigger_rules"], {"all_done": 2})
        self.assertEqual(dag["pools"], {"heavy": 2})
        self.assertEqual(dag["templates"], {"ds": 1})
        self.assertEqual(dag["xcom"], {"return value": 1})

    def test_a_parameter_filled_through_kwargs_is_not_its_default(self):
        dags = kwargs_dags(
            make="""
                from airflow.providers.standard.operators.python import PythonOperator

                def sized(name, pool="small", **kwargs):
                    PythonOperator(task_id=name, pool=pool, python_callable=print, **kwargs)

                def forward(name, **kwargs):
                    sized(name, **kwargs)

                def shadowing(name, **kwargs):
                    (lambda **kwargs: sized(name, **kwargs))()
            """,
            main="""
                from airflow.sdk import DAG
                from make import forward, shadowing
                with DAG("given"):
                    forward("a", pool="big")
                with DAG("left_out"):
                    forward("a")
                with DAG("shadowed"):
                    shadowing("a", pool="big")
            """,
        )
        self.assertEqual(dags["given"]["pools"], {"big": 1})
        self.assertEqual(dags["left_out"]["pools"], {"small": 1})
        self.assertIn(KWARGS_UNREAD, dags["shadowed"]["said"])

    def test_a_parameter_that_is_passed_on_is_read_as_it_was_given(self):
        dags = kwargs_dags(
            make="""
                from airflow.sdk import DAG
                from airflow.providers.postgres.hooks.postgres import PostgresHook
                from airflow.providers.standard.operators.python import PythonOperator

                def step(name, function, pool=None, **kwargs):
                    PythonOperator(task_id=name, python_callable=function, pool=pool, **kwargs)

                def forward(name, function, **kwargs):
                    step(name, function, **kwargs)

                def popped(**kwargs):
                    chosen = kwargs.pop("function")
                    PythonOperator(task_id="x", python_callable=chosen, **kwargs)

                def dagged(name, default_args, when=None):
                    with DAG(name, default_args=default_args, schedule=when):
                        PythonOperator(task_id="x", python_callable=print)

                def hook(conn_id):
                    PostgresHook(postgres_conn_id=conn_id)

                def assigned(function, **kwargs):
                    kwargs["python_callable"] = function
                    PythonOperator(task_id="x", **kwargs)
            """,
            main="""
                from airflow.sdk import DAG, Variable
                from make import assigned, dagged, forward, hook, popped, step

                def load():
                    Variable.get("in_the_callable")

                with DAG("named"):
                    step("a", load)
                with DAG("forwarded"):
                    forward("a", load)
                with DAG("popped"):
                    popped(function=load)
                with DAG("assigned"):
                    assigned(load)
                with DAG("hook"):
                    hook("dwh")
                dagged("of_a_function", {"pool": "etl"})
            """,
        )
        self.assertEqual({d: dag["said"] for d, dag in dags.items() if dag["said"]}, {})
        for dag_id in ("named", "forwarded", "popped", "assigned"):
            self.assertEqual(dags[dag_id]["variables_in_tasks"], {"in_the_callable": 1}, dag_id)
            self.assertEqual(dags[dag_id]["pools"], {}, dag_id)
        self.assertEqual(dags["hook"]["connections"], {"dwh": 1})
        self.assertEqual(dags["of_a_function"]["pools"], {"etl": 1})

    def test_a_parameter_that_is_changed_in_place_is_not_what_was_given(self):
        dags = kwargs_dags(
            make="""
                from airflow.sdk import DAG

                def notify(context):
                    pass

                def keyed(name, default_args):
                    default_args["pool"] = "inside"
                    DAG(name, default_args=default_args)

                def updated(name, default_args):
                    default_args.update(on_failure_callback=notify)
                    DAG(name, default_args=default_args)

                def nested(**kwargs):
                    kwargs["default_args"]["pool"] = "inside"
                    DAG("nested", **kwargs)
            """,
            main="""
                from make import keyed, nested, updated
                keyed("keyed", {"retries": 1})
                updated("updated", {"retries": 1})
                nested(default_args={"retries": 1})
            """,
        )
        for dag_id in ("keyed", "updated"):
            self.assertIn("default_args cannot be read statically", dags[dag_id]["said"], dag_id)
        self.assertIn(KWARGS_UNREAD, dags["nested"]["said"])

    def test_a_factory_of_the_dag_reads_like_the_dag(self):
        dags = kwargs_dags(
            make="""
                from airflow.sdk import DAG
                from airflow.providers.standard.operators.python import PythonOperator

                def pipeline(name, **kwargs):
                    with DAG(name, **kwargs):
                        PythonOperator(task_id="x", python_callable=print)
            """,
            main="""
                from datetime import timedelta
                from airflow.sdk import DAG
                from airflow.providers.standard.operators.python import PythonOperator
                from make import pipeline

                DEFAULTS = {"pool": "etl", "postgres_conn_id": "dwh"}

                def report(context):
                    pass

                pipeline(
                    "made", schedule=timedelta(hours=1), catchup=True,
                    default_args=DEFAULTS, on_success_callback=report,
                )
                with DAG(
                    "written", schedule=timedelta(hours=1), catchup=True,
                    default_args=DEFAULTS, on_success_callback=report,
                ):
                    PythonOperator(task_id="x", python_callable=print)
            """,
        )
        self.assertEqual(dags["made"]["pools"], {"etl": 1})
        self.assertEqual(dags["made"]["connections"], {"dwh": 1})
        self.assertEqual(settled(dags["made"]), settled(dags["written"]))
        self.assertNotIn(KWARGS_UNREAD, dags["made"]["said"])

    def test_a_class_made_by_a_factory(self):
        dags = kwargs_dags(
            make="""
                from airflow.providers.postgres.operators.postgres import PostgresOperator

                class Warehouse(PostgresOperator):
                    def __init__(self, conn_id="warehouse", **kwargs):
                        super().__init__(postgres_conn_id=conn_id, **kwargs)

                def load(**kwargs):
                    return Warehouse(sql="select 1", **kwargs)
            """,
            main="""
                from airflow.sdk import DAG
                from make import load
                with DAG("default"):
                    load(task_id="x")
                with DAG("given"):
                    load(task_id="x", conn_id="mart", pool="etl")
            """,
        )
        self.assertEqual(
            {d: (dag["connections"], dag["said"]) for d, dag in dags.items()},
            {"default": ({"warehouse": 1}, []), "given": ({"mart": 1}, [])},
        )
        self.assertEqual(dags["given"]["pools"], {"etl": 1})

    def test_what_cannot_be_followed_stays_unread(self):
        chain = "".join(f"def step{i}(**kwargs):\n    step{i + 1}(**kwargs)\n" for i in range(40))
        dags = kwargs_dags(
            make="""
                from airflow.providers.standard.operators.python import PythonOperator

                def step(name, **kwargs):
                    return PythonOperator(task_id=name, python_callable=print, **kwargs)
            """,
            chain=chain + "def step40(**kwargs):\n    pass\n",
            main="""
                from functools import partial
                from airflow.sdk import DAG
                from chain import step0
                from make import step

                def fill(options):
                    pass

                def updated(**kwargs):
                    kwargs.update(pool="a")
                    step("x", **kwargs)

                def elsewhere(**kwargs):
                    fill(kwargs)
                    step("x", **kwargs)

                def sometimes(heavy=False, **kwargs):
                    if heavy:
                        kwargs["pool"] = "a"
                    step("x", **kwargs)

                def itself(depth, **kwargs):
                    if depth:
                        itself(depth - 1, **kwargs)
                    step("x", **kwargs)

                with DAG("updated"):
                    updated()
                with DAG("elsewhere"):
                    elsewhere()
                with DAG("sometimes"):
                    sometimes()
                with DAG("at_the_call"):
                    step("x", **build())
                with DAG("itself"):
                    itself(3)
                with DAG("too_deep"):
                    step0()
                with DAG("as_a_value"):
                    made = partial(step, pool="a")
                    made("x")
            """,
        )
        # A function that is kept in a name is followed, with what `partial` gives it.
        self.assertEqual(dags["as_a_value"]["pools"], {"a": 1})
        self.assertEqual(dags.pop("as_a_value")["classification"], "convertible")
        for dag_id in ("updated", "elsewhere", "sometimes", "at_the_call"):
            self.assertIn(KWARGS_UNREAD, dags[dag_id]["said"], dag_id)
        self.assertIn("itself calls itself", dags["itself"]["said"])
        self.assertIn("too many nested calls to follow", dags["too_deep"]["said"])
        self.assertNotIn("convertible", {dag["classification"] for dag in dags.values()})


# One short file for each need: nothing in it is ever run or reached from a DAG.
NAMED = {
    "Python tasks": "from airflow.operators.python import PythonOperator",
    "shell commands": "from airflow.operators.bash import BashOperator as Shell",
    "a Python environment of a task's own": "@task.virtualenv\ndef f(): pass",
    "a container image of a task's own": "class Pod(k8s.KubernetesPodOperator): pass",
    "the @task.pyspark decorator": "@task.pyspark\ndef f(): pass",
    "sensors": "@task.sensor\ndef f(): pass",
    "trigger rules all_success and all_done": "RULES = ['all_done']",
    "trigger rule one_failed": "x = TriggerRule.ONE_FAILED",
    "trigger rule none_failed": "x = {'trigger_rule': 'none_failed'}",
    "pools": "args['pool'] = name",
    "callbacks on success or failure": "x = dict(on_failure_callback=f)",
    "callbacks on retry, start or skip": "x = {'on_retry_callback': f}",
    "deadlines and SLA callbacks": "args['sla'] = y",
    "cron schedules": "WHEN = '0 3 * * 1-5'",
    "interval schedules": "import datetime\nx = datetime.timedelta(days=1)",
    "calendar intervals": "from dateutil.relativedelta import relativedelta",
    "data interval timetables": "from airflow.timetables.interval import CronDataIntervalTimetable",
    "the @once schedule": "x = '@once'",
    "assets": "x = {'outlets': [y]}",
    "custom timetables": "class Holidays(Timetable): pass",
    "the @continuous schedule": "x = '@continuous'",
    "catchup=True": "x = {'catchup': True}",
    "deferrable operators": "f(deferrable=settings.DEFER)",
    "branching": "class Choose(BaseBranchOperator): pass",
    "short circuit and skip conditions": "def f():\n raise exceptions.AirflowSkipException('x')",
    "latest_only": "x = LatestOnlyOperator",
    "setup and teardown tasks": "a.as_teardown(setups=b)",
    "starting another DAG": "from x import TriggerDagRunOperator",
    "waiting for another DAG": "x = sensors.ExternalTaskSensor(task_id='x')",
    "mapping over a value of the run": "f.partial(a=1).expand(b=c)",
    "mapping over a task's output": "f.expand_kwargs(c)",
    "mapping over values in the file": "f.expand(b=[1])",
    "explicit xcom_pull": "def f(ti): ti.xcom_pull(task_ids='a')",
    "explicit xcom_push": "def f(ti): ti.xcom_push('a', 1)",
    "reading another DAG's values": "x = \"{{ ti.xcom_pull(dag_id='b', task_ids='a') }}\"",
    "connections": "args['postgres_conn_id'] = 'x'",
    "Variables read while the file is parsed": "from airflow.models import Variable as V",
    "Variables read by tasks": "x = '{{ var.value.y }}'",
    "params in templates": "x = '{{ params.y }}'",
    "the run's time": "x = '{{ ds_nodash }}'",
    "other run context": "def f(**kw): return kw['run_id']",
    "template names the analyzer does not know": "x = '{{ our_macro() }}'",
    "a time limit for a run": "x = {'dagrun_timeout': y}",
    "fail_fast": "f(fail_fast=True)",
    "pausing after failed runs": "f(max_consecutive_failed_dag_runs=3)",
    "a DAG that starts paused": "f(is_paused_upon_creation=True)",
    "waiting for the previous run": "x = {'wait_for_downstream': True}",
    "a cap on one task across runs": "f(max_active_tis_per_dag=1)",
    "a cap on one task within a run": "f(max_active_tis_per_dagrun=1)",
    "executor_config": "f(executor_config=x)",
    "run_as_user": "f(run_as_user='x')",
    "task loops": "f.loop(until=x, max_iterations=3)",
    "human-in-the-loop tasks": "from airflow.providers.standard.operators.hitl import HITLOperator",
    "operators and hooks under old import paths": (
        "from airflow.contrib.operators.ssh_operator import SSHOperator"
    ),
    "operators and hooks of airflow.providers.ssh": (
        "from airflow.providers.ssh.operators.ssh import SSHOperator"
    ),
}
EXAMPLES = {
    "trigger rule {}": "trigger rule none_failed",
    "the {} schedule": "the @continuous schedule",
    "the {} decorator": "the @task.pyspark decorator",
    "operators and hooks of {}": "operators and hooks of airflow.providers.ssh",
}


class NamedInTheFiles(unittest.TestCase):
    """The count of files, which follows nothing."""

    def test_every_need_has_a_mark_or_is_said_to_have_none(self):
        data, summary = outputs(**{f"f{i}": source for i, source in enumerate(NAMED.values())})
        self.assertEqual(data["dags"], [])
        for i, need in enumerate(NAMED):
            self.assertIn(f"f{i}.py", data["mentions"].get(need, []), need)
            self.assertIn(f"| {need} |", summary)
        needs = {EXAMPLES.get(need, need) for _, _, need, *_ in SUPPORT if need}
        self.assertEqual(needs, {*NAMED, *WITHOUT_MARK})
        for need in WITHOUT_MARK:
            self.assertIn(need, summary)

    def test_ways_to_write_a_setting(self):
        ways = {
            "keyword": "f(pool='a')",
            "key": "x = {'pool': 'a'}",
            "stored": "x['pool'] = 'a'",
            "attribute": "op.pool = 'a'",
            "default": "x.setdefault('pool', 'a')",
            "updated": "x.update({'pool': 'a'})",
            "updated_by_name": "x.update(pool='a')",
            "annotated": "x: dict = {'pool': 'a'}",
            "in_a_list": "JOBS = [{'name': 'a', 'args': {'pool': 'b'}}]",
            "in_a_class": "class A:\n args = {'pool': 'a'}",
            "in_dead_code": "def never():\n if False:\n  f(pool='a')",
        }
        data, _ = outputs(**ways)
        self.assertEqual(data["mentions"]["pools"], sorted(f"{name}.py" for name in ways))

    def test_what_is_written_as_off_is_no_mark(self):
        data, _ = outputs(
            main="""
                f(depends_on_past=False, catchup=False, pool=None, on_failure_callback=None)
                x = {"deferrable": False, "outlets": [], "sla": None, "executor_config": {}}
                text = "${{ params.x }, no template"
            """
        )
        self.assertEqual(data["mentions"], {})

    def test_the_table_is_ordered_by_files_and_holds_both_counts(self):
        data, summary = outputs(
            main="""
                from airflow.sdk import DAG, task
                with DAG("a", catchup=True):
                    @task.branch
                    def pick(): pass
                    pick()
                with DAG("b", catchup=True):
                    @task.branch
                    def pick(): pass
                    pick()
                    @task.sensor
                    def wait(): pass
                    wait()
            """,
            helper="def never(): f(on_retry_callback=g, catchup=True)",
        )
        rows = [line.split(" | ")[:5] for line in summary.splitlines() if line.startswith("| ")]
        table = {row[0].removeprefix("| "): row[1:] for row in rows if len(row) == 5}
        self.assertEqual(table["catchup=True"], ["partly", "2", "2", "-"])
        self.assertEqual(table["branching"], ["missing", "1", "2", "1"])
        self.assertEqual(table["sensors"], ["missing", "1", "1", "0"])
        self.assertEqual(table["callbacks on retry, start or skip"], ["missing", "1", "0", "0"])
        self.assertEqual(table["no schedule"], ["built", "-", "2", "-"])
        needs = [name for name in table if name not in ("Needs", "---")]
        self.assertEqual(needs[:2], ["catchup=True", "branching"])
        self.assertEqual(next(iter(data["mentions"])), "catchup=True")
        gaps = {gap["needs"]: gap["only_this_missing"] for gap in data["totals"]["gaps"]}
        self.assertEqual(gaps, {"branching": 1, "catchup=True": 0, "sensors": 0})

    def test_files_that_do_not_parse_stand_under_the_table(self):
        data, summary = outputs(old="print 'pool'", main="f(pool='a')")
        self.assertEqual(data["mentions"], {"pools": ["main.py"]})
        table = summary.index("| pools |")
        self.assertLess(table, summary.index("- old.py: cannot be parsed"))
        self.assertLess(
            summary.index("- old.py: cannot be parsed"), summary.index("could not be s")
        )

    def test_an_ignored_file_is_counted_and_gives_no_dag(self):
        with tempfile.TemporaryDirectory() as root:
            for folder in ("old", "latest", "kept"):
                Path(root, folder).mkdir()
                source = f"from airflow.sdk import DAG\nwith DAG('{folder}', fail_fast=True): pass"
                Path(root, folder, "a.py").write_text(source)
            Path(root, ".airflowignore").write_text("# gone\nold/\n.*est/a\\.py\n")
            result = report(Path(root))
        data = result.to_json()
        self.assertEqual([dag["dag_id"] for dag in data["dags"]], ["kept"])
        self.assertEqual(data["mentions"]["fail_fast"], ["kept/a.py", "latest/a.py", "old/a.py"])
        self.assertIn("in which no DAG was looked for: 2", result.to_markdown(0))

    def test_linked_folders_are_entered_once(self):
        with tempfile.TemporaryDirectory() as root, tempfile.TemporaryDirectory() as other:
            Path(other, "a.py").write_text("from airflow.sdk import DAG\nwith DAG('far'): pass")
            Path(root, "near").mkdir()
            Path(root, "near", "b.py").write_text(
                "from airflow.sdk import DAG\nwith DAG('near'): pass"
            )
            Path(root, "x1").symlink_to(other)
            Path(root, "x2").symlink_to(other)
            Path(root, "again").symlink_to(Path(root, "near"))
            Path(root, "near", "up").symlink_to(root)
            data = report(Path(root)).to_json()
        self.assertEqual(
            sorted((dag["dag_id"], dag["file"]) for dag in data["dags"]),
            [("far", "x1/a.py"), ("near", "near/b.py")],
        )


# Ways to give a DAG something that cannot be read. None may pass as read.
UNFOLLOWED = {
    "callable from a package": (
        "from acme import load\n{dag} PythonOperator(task_id='x', python_callable=load)"
    ),
    "callable of a module": (
        "import acme.jobs\n{dag} PythonOperator(task_id='x', python_callable=acme.jobs.load)"
    ),
    "callable made by a package": (
        "import acme\n{dag} PythonOperator(task_id='x', python_callable=acme.make('a'))"
    ),
    "callable by a computed name": (
        "import jobs\n{dag} PythonOperator(task_id='x', python_callable=getattr(jobs, 'load'))"
    ),
    "callable from globals": "{dag} PythonOperator(task_id='x', python_callable=globals()['load'])",
    "callable from a registry": (
        "JOBS = {{}}\ndef register(f):\n JOBS[f.__name__] = f\n return f\n"
        "{dag} PythonOperator(task_id='x', python_callable=JOBS['a'])"
    ),
    "callable that a loop over a package gives": (
        "import acme\n{dag}\n for f in acme.jobs():\n"
        "  PythonOperator(task_id='x', python_callable=f)"
    ),
    "callable in a partial": (
        "from functools import partial\nfrom acme import load\n"
        "{dag} PythonOperator(task_id='x', python_callable=partial(load, 1))"
    ),
    "callable from a parameter with no value": (
        "def make(f=None, **kw):\n PythonOperator(task_id='x', python_callable=kw['g'])\n"
        "{dag} make()"
    ),
    "callable as a string": "{dag} PythonOperator(task_id='x', python_callable='acme.load')",
    "callable with a decorator of a package": (
        "from acme import traced\n@traced\ndef load(): pass\n"
        "{dag} PythonOperator(task_id='x', python_callable=load)"
    ),
    "callable with a computed decorator": (
        "import acme\n@acme.make()['a']\ndef load(): pass\n"
        "{dag} PythonOperator(task_id='x', python_callable=load)"
    ),
    "task with a decorator of a package": (
        "from acme import traced\n{dag}\n @task\n @traced\n def load(): pass\n load()"
    ),
    "callback from a package": (
        "from acme import tell\n{dag} EmptyOperator(task_id='x', on_failure_callback=tell)"
    ),
    "callback in a list": (
        "from acme import tell\n{dag} EmptyOperator(task_id='x', on_failure_callback=[tell])"
    ),
    "callback in default_args": (
        "from acme import tell\n"
        "with DAG('a', default_args={{'on_failure_callback': tell}}): EmptyOperator(task_id='x')"
    ),
    "callback of the DAG": ("from acme import tell\nwith DAG('a', on_failure_callback=tell): pass"),
    "operator of a package": "from acme import Load\n{dag} Load(task_id='x')",
    "operator of a package without the word": "from acme import load\n{dag} load('x')",
    "operator made from a class of a package": (
        "from acme import Base\nclass Load(Base): pass\n{dag} Load(task_id='x')"
    ),
    "operator made from two classes, one of a package": (
        "from acme import Traced\nclass Load(Traced, EmptyOperator): pass\n{dag} Load(task_id='x')"
    ),
    "operator made from a computed class": (
        "import acme\nclass Load(acme.base('a')): pass\n{dag} Load(task_id='x')"
    ),
    "operator by a computed name": "import jobs\n{dag} getattr(jobs, 'K')(task_id='x')",
    "operator from a dict that is filled later": (
        "import jobs\nKINDS = {{}}\nKINDS.update(jobs.KINDS)\n{dag} KINDS['a'](task_id='x')"
    ),
    "operator from a method of something unknown": "import acme\n"
    "{dag} acme.factory.make(task_id='x')",
    "task of a function of a package": "from acme import load\n{dag} task(load)()",
    "tasks made by a package": "import acme\n{dag} acme.add_tasks(dag)",
    "tasks made in a function that a package decorates": (
        "from acme import traced\n@traced\ndef add():\n EmptyOperator(task_id='x')\n{dag} add()"
    ),
    "tasks made in a function that a package calls": (
        "import acme\n{dag}\n def add():\n  EmptyOperator(task_id='x', pool='a')\n acme.run(add)"
    ),
    "arguments of a package": "import acme\n{dag} EmptyOperator(task_id='x', **acme.ARGS)",
    "arguments of a file": (
        "import json\nARGS = json.load(open('x'))\n{dag} EmptyOperator(task_id='x', **ARGS)"
    ),
    "default_args of a file": (
        "import json\nwith DAG('a', default_args=json.load(open('x'))): pass"
    ),
    "default_args with one entry more": (
        "ARGS = {{'retries': 1}}\nother = ARGS\nother['pool'] = 'a'\n"
        "with DAG('a', default_args=ARGS): pass"
    ),
    "default_args that a function changes": (
        "ARGS = {{'retries': 1}}\ndef add(x): x['pool'] = 'a'\nadd(ARGS)\n"
        "with DAG('a', default_args=ARGS): pass"
    ),
    "default_args of a task group": (
        "from acme import ARGS\nfrom airflow.sdk import TaskGroup\n{dag}\n"
        " with TaskGroup('g', default_args=ARGS): pass"
    ),
    "default_args of a task group decorator": (
        "from acme import ARGS\nfrom airflow.sdk import task_group\n{dag}\n"
        " @task_group(default_args=ARGS)\n"
        " def g(): EmptyOperator(task_id='x')\n g()"
    ),
    "a setting given to the task later": (
        "{dag}\n t = EmptyOperator(task_id='x')\n setattr(t, 'pool', 'a')"
    ),
    "a call of a dict of functions": "import acme\n{dag} acme.STEPS['a']()",
    "a method of an object of a package": (
        "import acme\nclass Maker:\n def build(self): EmptyOperator(task_id='x', pool='a')\n"
        "m = acme.get(Maker)\n{dag} m.build()"
    ),
    "a name that is imported and assigned": (
        "try:\n from airflow.sensors.acme import Wait\nexcept ImportError:\n Wait = EmptyOperator\n"
        "{dag} Wait(task_id='x')"
    ),
    "a function that makes tasks, given to map": (
        "def make(name): EmptyOperator(task_id=name, pool='a')\n{dag} list(map(make, ['x']))"
    ),
    "an entry of default_args set after the DAG is made": (
        "{dag} EmptyOperator(task_id='x')\ndag.default_args[__name__] = 1"
    ),
    "a method with a common name": (
        "class Maker:\n def add(self): EmptyOperator(task_id='x', pool='a')\n"
        "makers = {{}}\nmakers['a'] = Maker()\n{dag} makers['a'].add()"
    ),
    "a callable by its path": (
        "from airflow.utils.module_loading import import_string\n"
        "{dag} PythonOperator(task_id='x', python_callable=import_string('acme.load'))"
    ),
    "a star import": "from acme import *\n{dag} load()",
    "exec": "{dag} exec(open('x').read())",
    "a DAG given to a package": "import acme\nd = DAG('a')\nacme.fill(d)",
    "a DAG class of a package": "from acme import BaseFlow\nclass F(BaseFlow): pass\nF('a')",
}


# The reason that each of them has to give, and not one that happens to stand beside it.
WHY_UNFOLLOWED = {
    "runs acme.load": (
        "callable from a package",
        "callable in a partial",
    ),
    "runs acme.jobs.load": ("callable of a module",),
    "runs acme.make": ("callable made by a package",),
    "python_callable cannot be followed to the code it runs": (
        "callable by a computed name",
        "callable from globals",
        "callable from a registry",
        "callable that a loop over a package gives",
        "callable from a parameter with no value",
        "callable as a string",
    ),
    "has the decorator acme.traced": (
        "callable with a decorator of a package",
        "task with a decorator of a package",
        "tasks made in a function that a package decorates",
    ),
    "load has a decorator that cannot be followed": ("callable with a computed decorator",),
    "runs acme.tell": (
        "callback from a package",
        "callback in a list",
        "callback in default_args",
        "callback of the DAG",
    ),
    "makes a task that is not known to be one": (
        "operator of a package",
        "operator by a computed name",
        "operator from a dict that is filled later",
        "operator from a method of something unknown",
    ),
    "calls acme.load": ("operator of a package without the word",),
    "makes Load, a class made from acme.Base": ("operator made from a class of a package",),
    "makes Load, a class made from acme.Traced": (
        "operator made from two classes, one of a package",
    ),
    "Load has a base class that cannot be followed": ("operator made from a computed class",),
    "calls the result of another call": ("task of a function of a package",),
    "calls acme.add_tasks": ("tasks made by a package",),
    "gives add, which makes tasks, to code that is not read": (
        "tasks made in a function that a package calls",
    ),
    "arguments passed through ** cannot be read statically": (
        "arguments of a package",
        "arguments of a file",
    ),
    "default_args cannot be read statically": (
        "default_args of a file",
        "default_args with one entry more",
        "default_args that a function changes",
    ),
    "default_args of a task group cannot be read statically": (
        "default_args of a task group",
        "default_args of a task group decorator",
    ),
    "runs dynamic code (setattr)": ("a setting given to the task later",),
    "calls something, which cannot be resolved statically": ("a call of a dict of functions",),
    "gives Maker, which makes tasks, to code that is not read": (
        "a method of an object of a package",
    ),
    "Wait is imported and also assigned": ("a name that is imported and assigned",),
    "gives make, which makes tasks, to code that is not read": (
        "a function that makes tasks, given to map",
    ),
    "changes default_args after the DAG is made": (
        "an entry of default_args set after the DAG is made",
    ),
    "calls .add() of what cannot be told": ("a method with a common name",),
    "runs dynamic code (airflow.utils.module_loading.import_string)": ("a callable by its path",),
    "star import from acme hides names": ("a star import",),
    "runs dynamic code (exec)": ("exec",),
    "calls acme.fill": ("a DAG given to a package",),
    "makes F, a class made from acme.BaseFlow": ("a DAG class of a package",),
}


class NothingInSilence(unittest.TestCase):
    def test_what_is_not_followed_is_unknown(self):
        imports = (
            "from airflow.sdk import DAG, task\n"
            "from airflow.providers.standard.operators.empty import EmptyOperator\n"
            "from airflow.providers.standard.operators.python import PythonOperator\n"
        )
        why = {style: reason for reason, styles in WHY_UNFOLLOWED.items() for style in styles}
        self.assertEqual(why.keys(), UNFOLLOWED.keys())
        for style, source in UNFOLLOWED.items():
            with self.subTest(style):
                text = imports + source.format(dag="with DAG('a') as dag:")
                data = analyze(main=text, jobs="def load(): pass")
                said = {dag["classification"] for dag in data["dags"]}
                messages = [reason["message"] for dag in data["dags"] for reason in dag["reasons"]]
                if not data["dags"]:
                    said = {other["status"] for other in data["other_files"]} - {"no_dag"}
                    messages = [other["why"] for other in data["other_files"]]
                self.assertEqual(said, {"unknown"}, text)
                self.assertIn(why[style], "\n".join(messages))

    def test_no_word_of_a_text_is_shown_as_a_name(self):
        words = {
            "timetable": "airflow.timetables.MarkerTimetable",
            "package": "airflow.providers.marker.Thing",
            "operator": "MarkerOperator",
            "schedule": "@marker",
            "template": "{{ marker }}",
            "setting": "marker_conn_id",
        }
        data, summary = outputs(main=f"x = {list(words.values())}")
        self.assertIn("custom timetables", data["mentions"])
        self.assertNotIn("marker", (json.dumps(data) + summary).lower())


# Ways to give a DAG something that is read in full, with what it needs.
FOLLOWED = {
    "a loop over functions": (
        "{dag}\n for name, f in {{'a': skip, 'b': load}}.items():\n"
        "  PythonOperator(task_id=name, python_callable=f)",
        "short circuit and skip conditions",
    ),
    "a loop over records": (
        "JOBS = [{{'id': 'a', 'run': skip}}]\n{dag}\n for job in JOBS:\n"
        "  PythonOperator(task_id=job['id'], python_callable=job['run'])",
        "short circuit and skip conditions",
    ),
    "a loop over pairs": (
        "{dag}\n for i, (name, f) in enumerate(zip(['a'], [skip])):\n"
        "  PythonOperator(task_id=name, python_callable=f)",
        "short circuit and skip conditions",
    ),
    "an entry of a dict": (
        "JOBS = {{'a': load, 'b': skip}}\n"
        "{dag} PythonOperator(task_id='x', python_callable=JOBS['b'])",
        "short circuit and skip conditions",
    ),
    "a function that is given on": (
        "def make(f):\n inner(run=f)\n"
        "def inner(run):\n PythonOperator(task_id='x', python_callable=run)\n{dag} make(skip)",
        "short circuit and skip conditions",
    ),
    "a closure": (
        "def bind(f):\n def run():\n  f()\n return run\n"
        "{dag} PythonOperator(task_id='x', python_callable=bind(skip))",
        "short circuit and skip conditions",
    ),
    "a partial in a partial": (
        "from functools import partial\nonce = partial(skip, 1)\n"
        "{dag} PythonOperator(task_id='x', python_callable=partial(once, 2))",
        "short circuit and skip conditions",
    ),
    "a method of an object": (
        "class Job:\n def run(self): self.end()\n def end(self): skip()\njob = Job()\n"
        "{dag} PythonOperator(task_id='x', python_callable=job.run)",
        "short circuit and skip conditions",
    ),
    "an object that can be called": (
        "class Job:\n def __call__(self): skip()\n"
        "{dag} PythonOperator(task_id='x', python_callable=Job())",
        "short circuit and skip conditions",
    ),
    "a function of a dict, called in a task": (
        "JOBS = {{'a': skip}}\ndef run(name): JOBS[name]()\n"
        "{dag} PythonOperator(task_id='x', python_callable=run)",
        "short circuit and skip conditions",
    ),
    "a property, read in a task": (
        "class Job:\n @property\n def rows(self): skip()\ndef run(): return Job().rows\n"
        "{dag} PythonOperator(task_id='x', python_callable=run)",
        "short circuit and skip conditions",
    ),
    "a decorator of the tree": (
        "def wrap(f):\n def run(): skip()\n return run\n@wrap\ndef job(): pass\n"
        "{dag} PythonOperator(task_id='x', python_callable=job)",
        "short circuit and skip conditions",
    ),
    "a class as a decorator": (
        "class Wrap:\n def __init__(self, f): self.f = f\n def __call__(self): skip()\n"
        "@Wrap\ndef job(): pass\n{dag} PythonOperator(task_id='x', python_callable=job)",
        "short circuit and skip conditions",
    ),
    "a function in an attribute of an operator": (
        "from airflow.sdk import BaseOperator\nclass Job(BaseOperator):\n"
        " work = staticmethod(skip)\n def execute(self, context): self.work()\n"
        "{dag} Job(task_id='x')",
        "short circuit and skip conditions",
    ),
    "a function in the default of a parameter": (
        "{dag}\n for f in [load, skip]:\n  def run(job=f): job()\n"
        "  PythonOperator(task_id='x', python_callable=run)",
        "short circuit and skip conditions",
    ),
    "a setting of tasks in a list": (
        "{dag}\n ts = [EmptyOperator(task_id='x')]\n for t in ts: t.depends_on_past = True",
        "waiting for the previous run",
    ),
    "a setting of the DAG after it is made": (
        "{dag} EmptyOperator(task_id='x')\ndag.fail_fast = True",
        "fail_fast",
    ),
    "an entry of default_args after the DAG is made": (
        "{dag} EmptyOperator(task_id='x')\ndag.default_args['sla'] = 1",
        "deadlines and SLA callbacks",
    ),
    "a class made from a task group": (
        "from airflow.sdk import TaskGroup\nclass Group(TaskGroup):\n def __init__(self, name):\n"
        "  super().__init__(name, default_args={{'sla': 1}})\n{dag}\n"
        " with Group('g'): EmptyOperator(task_id='x')",
        "deadlines and SLA callbacks",
    ),
    "an operator of a dict": (
        "KINDS = {{'wait': FileSensor}}\n{dag} KINDS['wait'](task_id='x')",
        "sensors",
    ),
    "an operator under a second name": ("Wait = FileSensor\n{dag} Wait(task_id='x')", "sensors"),
    "default_args of a task group": (
        "from airflow.sdk import TaskGroup\n{dag}\n"
        " with TaskGroup('g', default_args={{'sla': 1}}): pass",
        "deadlines and SLA callbacks",
    ),
    "default_args of a task group decorator": (
        "from airflow.sdk import task_group\n{dag}\n @task_group(default_args={{'sla': 1}})\n"
        " def g(): EmptyOperator(task_id='x')\n g()",
        "deadlines and SLA callbacks",
    ),
    "a DAG that a function gives": (
        "def make():\n return DAG('a', fail_fast=True)\nwith make(): EmptyOperator(task_id='x')",
        "fail_fast",
    ),
    "a task of a DAG that a function gives": (
        "def make():\n d = DAG('a')\n return d\nd = make()\n"
        "EmptyOperator(task_id='x', dag=d, depends_on_past=True)",
        "waiting for the previous run",
    ),
    "a class made from DAG": (
        "class Flow(DAG):\n def __init__(self, name):\n"
        "  super().__init__(name, default_args={{'sla': 1}})\n"
        "with Flow('a'): EmptyOperator(task_id='x')",
        "deadlines and SLA callbacks",
    ),
    "a class whose with gives a DAG": (
        "class Flow:\n def __enter__(self):\n  return DAG('a', fail_fast=True)\n"
        " def __exit__(self, *_): pass\nwith Flow(): EmptyOperator(task_id='x')",
        "fail_fast",
    ),
    "a dag function made in another one": (
        "from airflow.sdk import dag\ndef make(stop):\n @dag(dag_id='a', fail_fast=stop)\n"
        " def flow(): EmptyOperator(task_id='x')\n return flow()\nmake(True)",
        "fail_fast",
    ),
    "a setting of another file": (
        "import jobs\n{dag} EmptyOperator(task_id='x', trigger_rule=jobs.Config.RULE)",
        "trigger rule none_failed",
    ),
    "a schedule of another file": (
        "import jobs\nwith DAG('a', schedule=jobs.WHEN): pass",
        "assets",
    ),
    "a schedule of a package": (
        "from acme import WorkdayTimetable\nwith DAG('a', timetable=WorkdayTimetable()): pass",
        "custom timetables",
    ),
    "a task that a function gives": (
        "def make():\n return PythonOperator(task_id='x', python_callable=load)\n{dag}\n"
        " first = make()\n EmptyOperator.partial(task_id='y').expand(env=first.output)",
        "mapping over a task's output",
    ),
}


class Followed(unittest.TestCase):
    def test_what_is_followed_is_counted(self):
        imports = (
            "from airflow.sdk import DAG, task\n"
            "from airflow.exceptions import AirflowSkipException\n"
            "from airflow.providers.standard.operators.empty import EmptyOperator\n"
            "from airflow.providers.standard.operators.python import PythonOperator\n"
            "from airflow.providers.standard.sensors.filesystem import FileSensor\n"
            "from jobs import load\n"
            "def skip(*_): raise AirflowSkipException\n"
        )
        jobs = """
            from airflow.sdk import Asset
            WHEN = [Asset("x")]
            class Config:
                RULE = "none_failed"
            def load(): pass
        """
        for style, (source, need) in FOLLOWED.items():
            with self.subTest(style):
                text = imports + source.format(dag="with DAG('a') as dag:")
                data = analyze(main=text, jobs=jobs)
                self.assertEqual([dag["dag_id"] for dag in data["dags"]], ["a"])
                self.assertIn(need, data["dags"][0]["blocked_by"])
                unread = {reason["message"] for reason in data["dags"][0]["reasons"]}
                unread = {m for m in unread if "cannot" in m or "is not known" in m}
                self.assertEqual(unread, set())

    def test_a_second_function_of_one_name_does_not_replace_the_first(self):
        data = analyze(
            main="""
                from airflow.sdk import DAG, Variable
                from airflow.providers.standard.operators.python import PythonOperator
                with DAG("a"):
                    def run(): Variable.get("first")
                    PythonOperator(task_id="x", python_callable=run)
                with DAG("b"):
                    def run(): Variable.get("second")
                    PythonOperator(task_id="x", python_callable=run)
            """
        )
        self.assertEqual(
            {dag["dag_id"]: list(dag["variables_in_tasks"]) for dag in data["dags"]},
            {"a": ["first"], "b": ["second"]},
        )

    def test_code_of_a_package_has_one_row_for_each_package(self):
        data, summary = outputs(
            main="""
                from acme.jobs import load, store
                from other import tell
                from airflow.sdk import DAG
                from airflow.providers.standard.operators.python import PythonOperator
                with DAG("a", on_failure_callback=tell):
                    PythonOperator(task_id="x", python_callable=load)
                with DAG("b"):
                    PythonOperator(task_id="x", python_callable=load)
                    PythonOperator(task_id="y", python_callable=store)
            """
        )
        self.assertEqual({d["classification"] for d in data["dags"]}, {"unknown"})
        about = "| unknown: code of {}, which is not in this directory: {} | {} |"
        self.assertIn(about.format("acme", "acme.jobs.load, acme.jobs.store", 2), summary)
        self.assertIn(about.format("other", "other.tell", 1), summary)
        self.assertEqual(summary.count("code of acme"), 1)

    def test_files_that_make_tasks_and_no_dag(self):
        operator = "from airflow.providers.standard.operators.empty import EmptyOperator\n"
        data, summary = outputs(
            never_called=f"{operator}def make(): EmptyOperator(task_id='x')",
            at_the_top=f"{operator}EmptyOperator(task_id='x')",
            helper=f"{operator}def add(): EmptyOperator(task_id='x')",
            main="from airflow.sdk import DAG\nfrom helper import add\nwith DAG('a'): add()",
            plain="def f(): pass",
            # A file that only a file without a DAG imports is nobody's helper.
            tested=f"{operator}def make(): EmptyOperator(task_id='x')",
            test="import tested",
        )
        self.assertEqual(
            {other["file"]: other["status"] for other in data["other_files"]},
            {
                "never_called.py": "unknown",
                "at_the_top.py": "unknown",
                "helper.py": "no_dag",
                "tested.py": "unknown",
                "test.py": "no_dag",
                "plain.py": "no_dag",
            },
        )
        self.assertIn("lists them): 3, of which 3 make tasks.", summary)

    def test_names_of_airflow_that_need_nothing(self):
        dag = one("""
            from typing import TYPE_CHECKING
            from airflow import AirflowException
            from airflow.models import DAG as Flow
            from airflow.models.taskinstance import TaskInstance
            from airflow.utils.context import Context
            from airflow.utils.log.secrets_masker import mask_secret

            def load(ti: TaskInstance, **context: Context): raise AirflowException("x")
            with DAG("a"):
                BashOperator(task_id="x", bash_command="true", on_failure_callback=load)
        """)
        self.assertEqual((dag["classification"], dag["reasons"]), ("convertible", []))

    def test_a_default_in_a_shell_variable_is_not_a_template_name(self):
        data, summary = outputs(
            main="""
                from airflow.sdk import DAG
                from airflow.providers.standard.operators.bash import BashOperator
                with DAG("a"):
                    BashOperator(task_id="x", bash_command="echo ${{TOKEN:-hidden}}".format())
            """
        )
        self.assertNotIn("hidden", json.dumps(data) + summary)
        self.assertEqual(data["dags"][0]["templates"], {})

    def test_an_odd_name_does_not_end_the_run(self):
        with tempfile.TemporaryDirectory() as root:
            tree = Path(root, "dags")
            tree.mkdir()
            tree.joinpath("a.py").write_text(
                "from airflow.sdk import DAG\nwith DAG('a', max_active_runs=1):\n"
                " x = '\\d'\nwith DAG('odd\\ud800'): pass"
            )
            summary = Path(root, "summary.md")
            done = subprocess.run(
                [sys.executable, "-m", "analyzer", str(tree), "--summary", str(summary)],
                capture_output=True,
                check=False,
                cwd=Path(__file__).parents[1],
                env={**os.environ, "PYTHONIOENCODING": "ascii"},
            )
            self.assertEqual((done.returncode, done.stderr), (0, b""))
            self.assertIn("odd\\ud800", summary.read_text())

    def test_deep_code_is_read(self):
        chain = "x = " + "a" + ".b()" * 3000
        done = self.run_on(f"from airflow.sdk import DAG\n{chain}\nwith DAG('a'): pass")
        self.assertEqual([dag["dag_id"] for dag in done["dags"]], ["a"])

    @staticmethod
    def run_on(source):
        """The report of the command, which has limits of its own."""
        with tempfile.TemporaryDirectory() as root:
            Path(root, "a.py").write_text(source)
            subprocess.run(
                [sys.executable, "-m", "analyzer", root, "--json", f"{root}/out.json"],
                capture_output=True,
                check=True,
                cwd=Path(__file__).parents[1],
            )
            return json.loads(Path(root, "out.json").read_text())

    def test_many_dags_in_one_file_take_their_turn(self):
        many = "".join(f"with DAG('d{i}', default_args=ARGS): f()\n" for i in range(600))
        head = "from airflow.sdk import DAG\nARGS = {'retries': 1}\ndef f(): pass\n"
        before = time.process_time()
        data = analyze(main=head + many)
        self.assertEqual({d["classification"] for d in data["dags"]}, {"convertible"})
        self.assertEqual(len(data["dags"]), 600)
        self.assertLess(time.process_time() - before, 5)


# Fifteen DAGs written the way a repository in production writes them.
PRODUCTION = {
    "common/__init__": "",
    "common/callbacks": """
        from airflow.models import Variable
        from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook

        def report_failure(context):
            channel = Variable.get("failure_channel")
            SlackWebhookHook(slack_webhook_conn_id="chat").send(text=f"{context['ds']} {channel}")
    """,
    "common/defaults": """
        from datetime import timedelta
        from common.callbacks import report_failure

        DEFAULTS = {
            "retries": 3,
            "retry_delay": timedelta(minutes=5),
            "postgres_conn_id": "main_db",
            "on_failure_callback": report_failure,
            "depends_on_past": False,
        }
    """,
    "common/factory": """
        from airflow import DAG
        from airflow.operators.python import PythonOperator
        from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
        from common.defaults import DEFAULTS

        def _check(source, **context):
            pass

        def build(source, schedule):
            dag = DAG(f"load_{source}", default_args=DEFAULTS, schedule=schedule)
            with dag:
                check = PythonOperator(
                    task_id="check", python_callable=_check, op_kwargs={"source": source}
                )
                load = SQLExecuteQueryOperator(
                    task_id="load", conn_id=f"{source}_db", sql="select 1"
                )
                check >> load
            return dag
    """,
    "common/logged": """
        from airflow.operators.python import PythonOperator

        class LoggedOperator(PythonOperator):
            def __init__(self, *, log_level="INFO", **kwargs):
                kwargs.setdefault("retries", 1)
                super().__init__(**kwargs)
    """,
    "common/steps": """
        from airflow.operators.python import PythonOperator

        def python_step(name, **kwargs):
            kwargs.setdefault("retries", 2)
            return PythonOperator(task_id=name, **kwargs)
    """,
    "common/operators": """
        from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
        from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

        class CleanOperator(SQLExecuteQueryOperator):
            def __init__(self, *, table, **kwargs):
                super().__init__(sql=f"delete from {table}", **kwargs)

        class JobOperator(KubernetesPodOperator):
            def __init__(self, **kwargs):
                super().__init__(namespace="jobs", **kwargs)
    """,
    "old_paths_and_shared_defaults": """
        from airflow import DAG
        from airflow.operators.bash_operator import BashOperator
        from airflow.operators.python_operator import PythonOperator
        from common.defaults import DEFAULTS

        def _report(**context):
            print(context["execution_date"])

        with DAG("nightly", default_args=DEFAULTS, schedule_interval="0 3 * * *", catchup=True):
            extract = BashOperator(task_id="extract", bash_command="extract.sh {{ ds }}")
            report = PythonOperator(
                task_id="report", python_callable=_report, provide_context=True
            )
            extract >> report
    """,
    "factory_called_in_a_loop": """
        from common.factory import build

        SOURCES = {"first": "@daily", "second": "@hourly"}

        for source, schedule in SOURCES.items():
            globals()[f"load_{source}"] = build(source, schedule)
    """,
    "custom_sql": """
        from airflow import DAG
        from common.operators import CleanOperator

        with DAG("clean", schedule="@daily", catchup=False):
            CleanOperator(task_id="clean", table="staging", conn_id="dwh")
    """,
    "custom_pod": """
        from airflow import DAG
        from common.operators import JobOperator

        with DAG("job", schedule="@daily", catchup=False):
            JobOperator(task_id="run", image="registry.example/job:1")
    """,
    "hooks_in_tasks": """
        from airflow.decorators import dag, task
        from airflow.hooks.base import BaseHook
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        @task
        def export():
            partner = BaseHook.get_connection("partner")
            rows = PostgresHook(postgres_conn_id="warehouse").get_records("select 1")
            S3Hook().load_string(partner.host + str(rows), key="k", bucket_name="b")

        @dag(schedule="@daily", catchup=False)
        def exports():
            export()

        exports()
    """,
    "variables": """
        from airflow import DAG
        from airflow.models import Variable
        from airflow.operators.bash import BashOperator

        STAGE = Variable.get("stage", default_var="test")
        CONFIG = Variable.get("tables", deserialize_json=True)

        with DAG("by_variables", schedule=None):
            BashOperator(
                task_id="run",
                bash_command="run {{ var.value.mode }} {{ var.json.store.bucket }}",
                env={"STAGE": STAGE},
            )
            for table in CONFIG["tables"]:
                BashOperator(task_id=f"t_{table}", bash_command=f"echo {table}")
    """,
    "sql_in_files": """
        from airflow import DAG
        from airflow.providers.postgres.operators.postgres import PostgresOperator

        with DAG("from_files", schedule="@daily", template_searchpath="sql", catchup=False):
            PostgresOperator(task_id="load", sql="load.sql")
    """,
    "explicit_xcom": """
        from airflow import DAG
        from airflow.operators.bash import BashOperator
        from common.steps import python_step

        def _push(ti):
            ti.xcom_push(key="count", value=1)

        def _pull(**context):
            context["ti"].xcom_pull(task_ids="push", key="count")

        with DAG("by_xcom", schedule="@daily", catchup=False):
            push = python_step("push", python_callable=_push)
            pull = python_step("pull", python_callable=_pull)
            echo = BashOperator(
                task_id="echo", bash_command="echo {{ ti.xcom_pull(task_ids='push') }}"
            )
            push >> pull >> echo
    """,
    "other_dags": """
        from datetime import timedelta
        from airflow import DAG
        from airflow.operators.trigger_dagrun import TriggerDagRunOperator
        from airflow.sensors.external_task import ExternalTaskMarker, ExternalTaskSensor

        with DAG("across", schedule="@daily", catchup=False):
            wait = ExternalTaskSensor(
                task_id="wait", external_dag_id="nightly", execution_delta=timedelta(hours=1)
            )
            kick = TriggerDagRunOperator(
                task_id="kick", trigger_dag_id="by_variables", conf={"day": "{{ ds }}"}
            )
            mark = ExternalTaskMarker(task_id="mark", external_dag_id="o", external_task_id="x")
            wait >> kick >> mark
    """,
    "branches": """
        from airflow import DAG
        from airflow.operators.dummy import DummyOperator
        from airflow.operators.python import BranchPythonOperator
        from airflow.utils.trigger_rule import TriggerRule

        def _pick(**context):
            return "a" if context["logical_date"].weekday() else "b"

        with DAG("either", schedule="@daily", catchup=False):
            pick = BranchPythonOperator(task_id="pick", python_callable=_pick)
            a = DummyOperator(task_id="a")
            b = DummyOperator(task_id="b")
            join = DummyOperator(
                task_id="join", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
            )
            pick >> [a, b] >> join
    """,
    "mapped": """
        from airflow.decorators import dag, task
        from airflow.providers.amazon.aws.operators.s3 import S3CopyObjectOperator

        @dag(schedule="@daily", catchup=False)
        def fan_out():
            @task
            def list_files():
                return ["a", "b"]

            @task
            def process(path):
                return path

            files = list_files()
            process.expand(path=files)
            S3CopyObjectOperator.partial(task_id="copy", source_bucket_name="a").expand(
                source_bucket_key=files
            )

        fan_out()
    """,
    "task_groups": """
        from airflow import DAG
        from airflow.models.baseoperator import chain
        from airflow.operators.empty import EmptyOperator
        from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
        from airflow.utils.task_group import TaskGroup

        with DAG("grouped", schedule="@daily", catchup=False, max_active_tasks=4):
            start = EmptyOperator(task_id="start")
            with TaskGroup("load") as load:
                for table in ["a", "b"]:
                    BigQueryInsertJobOperator(
                        task_id=f"load_{table}", configuration={}, pool="bq", queue="heavy"
                    )
            end = EmptyOperator(task_id="end", trigger_rule="all_done")
            chain(start, load, end)
    """,
    "oldest_style": """
        from airflow import DAG
        from airflow.contrib.operators.kubernetes_pod_operator import KubernetesPodOperator
        from airflow.operators.dummy_operator import DummyOperator
        from airflow.sensors.s3_key_sensor import S3KeySensor

        dag = DAG(dag_id="oldest", schedule_interval="@daily")

        wait = S3KeySensor(task_id="wait", bucket_key="s3://b/k", aws_conn_id="aws", dag=dag)
        pod = KubernetesPodOperator(task_id="pod", image="img", name="pod", dag=dag)
        done = DummyOperator(task_id="done", trigger_rule="none_failed_or_skipped", dag=dag)
        wait >> pod >> done
    """,
    "russian": """
        \"\"\"Ежедневная загрузка. Владелец: команда данных.\"\"\"
        from airflow import DAG
        from airflow.models import Variable
        from common.logged import LoggedOperator

        def _load():
            предел = Variable.get("предел_строк")
            имя = Variable.get("имя с пробелом")
            print("загрузка", предел, имя)

        with DAG("daily_ru", schedule="@daily", catchup=False, doc_md="## Отчёт {{ ds }}"):
            LoggedOperator(task_id="load", python_callable=_load)
    """,  # noqa: RUF001 -- the DAG is written in Russian, as some are
    "implicit_connections": """
        from airflow import DAG
        from airflow.providers.http.sensors.http import HttpSensor
        from airflow.providers.postgres.operators.postgres import PostgresOperator

        with DAG("by_default", schedule="@daily", catchup=False):
            HttpSensor(task_id="wait", endpoint="/health")
            PostgresOperator(task_id="vacuum", sql="vacuum")
    """,
}


class ProductionStyles(unittest.TestCase):
    """The whole need table of fifteen DAGs, against what reading them by hand gives."""

    def test_the_need_table_is_what_is_known_by_hand(self):
        data, summary = outputs(**PRODUCTION)
        provider = "operators and hooks of airflow.providers."
        missing = {
            "a container image of a task's own": 2,
            "sensors": 2,
            "trigger rule none_failed_min_one_success": 2,
            "branching": 1,
            "mapping over a task's output": 1,
            "starting another DAG": 1,
            "waiting for another DAG": 1,
        }
        partly = {
            "connections": 9,
            "Variables read by tasks": 4,
            "the run's time": 4,
            "shell commands": 3,
            f"{provider}postgres": 3,
            "callbacks on success or failure": 2,
            f"{provider}amazon": 2,
            f"{provider}common.sql": 2,
            f"{provider}slack": 2,
            "Variables read while the file is parsed": 1,
            "catchup=True": 1,
            "explicit xcom_pull": 1,
            "explicit xcom_push": 1,
            f"{provider}google": 1,
            f"{provider}http": 1,
            "other run context": 1,
        }
        self.assertEqual(
            {gap["needs"]: (gap["status"], gap["dags"]) for gap in data["totals"]["gaps"]},
            {
                **{need: ("missing", dags) for need, dags in missing.items()},
                **{need: ("partly", dags) for need, dags in partly.items()},
            },
        )
        self.assertEqual(len(data["dags"]), 15)
        self.assertEqual(data["totals"]["files_not_determined"], 0)
        # The factory's computed id, and an import of a module that Airflow 3 does not have.
        self.assertIn("2 DAGs have parts that could not be read", summary)
        self.assertEqual(
            {d["dag_id"]: d["classification"] for d in data["dags"] if not d["blocked_by"]},
            {
                "by_variables": "needs_inputs",
                "by_xcom": "convertible",
                "clean": "convertible",
                "daily_ru": "convertible",
                "exports": "convertible",
                "from_files": "convertible",
                "grouped": "convertible",
                "(computed)": "unknown",  # the factory
                "nightly": "manual",  # `schedule_interval`
            },
        )
        self.assertIn(
            "\n7 of 15 DAGs were read in full and need nothing that is missing; "
            "2 more could not be settled.\nOf the 7: 6 convertible, 1 need inputs. "
            "Of the 2: 1 unknown, 1 manual.",
            summary,
        )
        # What is found by following the code is also found by the names alone.
        needs = {need for dag in data["dags"] for need in [*dag["blocked_by"], *dag["partly"]]}
        self.assertLessEqual(needs - set(WITHOUT_MARK), data["mentions"].keys())


if __name__ == "__main__":
    unittest.main()
