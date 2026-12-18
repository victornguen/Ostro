import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

from analyzer.__main__ import report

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
    # unchanged
    "plain": (
        "unchanged",
        "with DAG('a', schedule='0 3 * * *'):\n BashOperator(task_id='x', bash_command='true')",
    ),
    "input read inside a task": (
        "unchanged",
        "@dag\ndef a():\n @task\n def t(): return Variable.get('k')\n t()\na()",
    ),
    "literal loop": (
        "unchanged",
        "with DAG('a'):\n for n in range(3):\n  BashOperator(task_id=f'x{n}', bash_command='true')",
    ),
    "helper never called": ("unchanged", "def f(): return Variable.get('k')\nwith DAG('a'): pass"),
    "lambda stored": ("unchanged", "f = lambda: Variable.get('k')\nwith DAG('a'): pass"),
    "lambda kept by a task": (
        "unchanged",
        "with DAG('a'):\n BashOperator(task_id='x', bash_command='true',\n"
        "  on_failure_callback=lambda c: Variable.get('k'))",
    ),
    "main guard": (
        "unchanged",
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
    # unknown, never unchanged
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
    "asset schedule": ("unknown", "with DAG('a', schedule=[Asset('s3://a')]): pass"),
    "DAG feature that is not built": ("unknown", "with DAG('a', fail_fast=True): pass"),
    "DAG feature switched off": (
        "unchanged",
        "with DAG('a', fail_fast=False, on_failure_callback=None): pass",
    ),
    "task feature that is not built": (
        "unknown",
        "with DAG('a', default_args={'depends_on_past': True}): pass",
    ),
    "sensor for a task group": (
        "unknown",
        "from airflow.providers.standard.sensors.external_task import ExternalTaskSensor\n"
        "with DAG('a'): ExternalTaskSensor(task_id='b', external_task_group_id='c')",
    ),
    "callback of tasks": (
        "unchanged",
        "with DAG('a', default_args={'on_failure_callback': print}): pass",
    ),
    "mapped task group": (
        "unknown",
        "from airflow.sdk import task_group\n@task_group\ndef g(x): pass\n"
        "with DAG('a'):\n g.expand(x=[1])",
    ),
    "task loop": (
        "unknown",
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
        self.assertEqual(dag["classification"], "unchanged")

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
                    self.assertEqual(dag["classification"], "unchanged")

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
                self.assertEqual(self.task(argument, before), "unchanged")

    def test_values_that_turn_the_feature_on_or_are_not_known_are_a_use_of_it(self):
        for argument, before in (
            ("depends_on_past=True", ""),
            ("outlets=[Asset('x')]", ""),
            ("executor_config={'k': 1}", ""),
            ("run_as_user='u'", ""),
            ("depends_on_past=flag", "flag = int('1')"),
        ):
            with self.subTest(argument):
                self.assertEqual(self.task(argument, before), "unknown")

    def test_zero_is_a_limit_not_the_absence_of_one(self):
        for argument in ("max_active_tis_per_dag=0", "max_active_tis_per_dagrun=0"):
            with self.subTest(argument):
                self.assertEqual(self.task(argument), "unknown")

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
                self.assertEqual(self.verdict(call), "unchanged")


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
        self.assertTrue(loops and all(d["classification"] == "unknown" for d in loops))
        found = {(d["file"], d["dag_id"]): d["classification"] for d in data["dags"]}
        for key, verdict in {
            ("example_branch_labels.py", "example_branch_labels"): "unchanged",
            ("example_complex.py", "example_complex"): "unchanged",
            ("example_asset_alias.py", "asset_s3_bucket_producer"): "unknown",
            ("example_asset_alias.py", "asset_s3_bucket_consumer"): "unknown",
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


if __name__ == "__main__":
    unittest.main()
