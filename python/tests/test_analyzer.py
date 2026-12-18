import importlib.util
import os
import shutil
import subprocess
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
            report(Path(root))
            self.assertFalse(marker.exists())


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


if __name__ == "__main__":
    unittest.main()
