"""The compiler imports DAG files, so these tests need the Task SDK and a system where a sandbox is
possible."""

import os
import tempfile
import textwrap
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import mock

from compiler.build import Dag, Result, compile_file

NOW = datetime(2026, 1, 10, tzinfo=UTC)
HEADER = """
from datetime import datetime, timedelta
from airflow.sdk import (
    DAG, Asset, BaseOperator, Connection, Variable, setup, task, task_group, teardown
)
START = datetime(2026, 1, 1)
"""


class Compiler(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.bundle = Path(directory.name)

    def compile(self, source: str, file: str = "d.py", **options: Any) -> Result:
        (self.bundle / file).write_text(HEADER + textwrap.dedent(source))
        return compile_file(self.bundle, file, NOW, **options)

    def dag(self, source: str, **options: Any) -> Dag:
        result = self.compile(source, **options)
        self.assertEqual(result.problems, [])
        self.assertEqual(result.dags[0].problems, [])
        return result.dags[0]

    def problems(self, source: str, **options: Any) -> str:
        """Every problem that the compiler found in the file, one to a line."""
        result = self.compile(source, **options)
        problems = list(result.problems)
        for dag in result.dags:
            problems += dag.problems
        return "\n".join(problems)

    def test_a_graph_has_what_the_scheduler_needs(self):
        dag = self.dag("""
            def callback(context): pass
            with DAG("d", schedule="@daily", start_date=START, catchup=True, max_active_runs=2,
                     default_args={"retries": 2, "pool": "crm", "queue": "big",
                                   "on_failure_callback": callback}):
                a = BaseOperator(task_id="a", priority_weight=3, retry_delay=timedelta(seconds=1.5),
                                 pool_slots=2, retry_exponential_backoff=True,
                                 max_retry_delay=timedelta(minutes=1))
                b = BaseOperator(task_id="b", trigger_rule="all_done", priority_weight=10,
                                 weight_rule="absolute",
                                 executor_config={"ostro": {"mode": "process"}})
                @task
                def items(): return [1, 2]
                @task
                def each(x, y): pass
                each.partial().expand(x=items().map(str), y=[1, 2, 3]) << a
                a >> b
        """)
        base = {
            "trigger_rule": "all_success",
            "pool": "crm",
            "pool_slots": 1,
            "priority": 1,
            "retries": 2,
            "retry_delay_ms": 300_000,
            "retry_backoff": 1.0,
            "max_retry_delay_ms": None,
            "mode": "warm",
        }
        self.assertEqual(
            dag.graph,
            {
                "format": 1,
                "dag_id": "d",
                "file": "d.py",
                "worker_group": "big",
                "catchup": True,
                "schedule": {
                    "kind": "cron",
                    "expression": "0 0 * * *",
                    "tz": "UTC",
                    "interval": False,
                },
                "start_ms": 1_767_225_600_000,
                "end_ms": None,
                "max_active_runs": 2,
                "max_active_tasks": 16,
                "tasks": [
                    {
                        **base,
                        "id": "a",
                        "after": [],
                        "pool_slots": 2,
                        "priority": 3 + 10 + 1,
                        "retry_delay_ms": 1500,
                        "retry_backoff": 2.0,
                        "max_retry_delay_ms": 60_000,
                    },
                    {
                        **base,
                        "id": "b",
                        "after": ["a"],
                        "trigger_rule": "all_done",
                        "priority": 10,
                        "mode": "process",
                    },
                    {
                        **base,
                        "id": "each",
                        "after": ["a", "items"],
                        "expand": [{"task": "items"}, {"literal": 3}],
                    },
                    {**base, "id": "items", "after": [], "priority": 2},
                ],
            },
        )

    def test_setups_and_teardowns_know_their_scope(self):
        graph = self.dag("""
            with DAG("d", schedule=None):
                create = BaseOperator(task_id="create").as_setup()
                delete = BaseOperator(task_id="delete").as_teardown(
                    setups=create, on_failure_fail_dagrun=True)
                work = [BaseOperator(task_id=f"work_{n}") for n in range(3)]
                create >> work[0] >> work[1] >> work[2] >> delete
        """).graph
        tasks = {task["id"]: task for task in graph["tasks"]}
        self.assertTrue(tasks["create"]["setup"])
        self.assertNotIn("setups", tasks["work_0"], "a direct dependency says it already")
        self.assertEqual(tasks["work_1"]["setups"], ["create"])
        self.assertEqual(tasks["delete"]["after"], ["create", "work_2"])
        self.assertEqual(tasks["delete"]["scope"], ["work_0", "work_1"])
        self.assertTrue(tasks["delete"]["teardown"] and tasks["delete"]["fail_run"])
        self.assertEqual(tasks["delete"]["trigger_rule"], "all_done_setup_success")

    def test_the_version_depends_on_the_source_and_the_inputs_and_nothing_else(self):
        source = """
            import helper
            for name in {"c", "a", "b"} | set(Variable.get("more").split()):
                with DAG(name, schedule=None):
                    for task_id in {"x", "y", "z"}:
                        BaseOperator(task_id=task_id)
        """
        (self.bundle / "helper.py").write_text("VALUE = 1")
        (self.bundle / "unrelated.py").write_text("VALUE = 1")

        def versions(**variables):
            result = self.compile(source, variables={"more": "d", **variables})
            self.assertEqual(result.problems, [])
            return {dag.dag_id: dag.version for dag in result.dags}

        first = versions()
        self.assertEqual(sorted(first), ["a", "b", "c", "d"])
        self.assertEqual(len(set(first.values())), 4)
        (self.bundle / "unrelated.py").write_text("VALUE = 2")
        with mock.patch.dict(os.environ, {"SOMETHING": "else", "PYTHONHASHSEED": "7"}):
            self.assertEqual(versions(), first)
        with (
            tempfile.TemporaryDirectory() as other,
            mock.patch.object(self, "bundle", Path(other)),
        ):
            (self.bundle / "helper.py").write_text("VALUE = 1")
            self.assertEqual(versions(), first, "the place of the bundle does not matter")
        self.assertEqual(sorted(versions(more="d e")), ["a", "b", "c", "d", "e"])
        (self.bundle / "helper.py").write_text("VALUE = 2")
        self.assertTrue(
            set(versions().values()).isdisjoint(first.values()),
            "imported code is a part of the version",
        )

    def test_undeclared_inputs_are_an_error(self):
        source = """
            from airflow.models import Variable as OldVariable
            names = Variable.get("new", default="x") + OldVariable.get("old", "y")
            try:
                Connection.get("crm")
            except Exception:
                pass
            with DAG(names, schedule=None): pass
        """
        self.assertIn("connection crm, variable new, variable old", self.problems(source))
        source = source.replace('Connection.get("crm")', "pass")
        self.assertEqual(self.dag(source, variables={"new": None, "old": "z"}).dag_id, "xz")

    def test_the_sandbox_has_no_network_and_no_secrets(self):
        with mock.patch.dict(
            os.environ, {"SECRET": "abc", "AIRFLOW_VAR_SECRET": "abc", "AIRFLOW_HOME": "/home/me"}
        ):
            dag = self.dag("""
                import os, socket
                found = [name for name in ("SECRET", "AIRFLOW_VAR_SECRET") if name in os.environ]
                with socket.socket() as listener:
                    reachable = []
                    for address in ("192.0.2.1", 53), ("127.0.0.1", 22):
                        try:
                            socket.create_connection(address, 1).close()
                            reachable.append("yes")
                        except OSError as error:
                            reachable.append("timeout" if isinstance(error, TimeoutError) else "no")
                with DAG("-".join(["found", *found, *reachable]), schedule=None): pass
            """)
        self.assertEqual(dag.dag_id, "found-no-no")

    def test_what_changes_between_imports_is_an_error(self):
        self.assertIn(
            "graph.start_ms",
            self.problems('dag = DAG("d", schedule=None, start_date=datetime.now())'),
        )
        self.assertIn(
            "different DAGs",
            self.problems('import uuid\ndag = DAG(f"d{uuid.uuid4()}", schedule=None)'),
        )

    def test_a_broken_or_hanging_file_is_an_error(self):
        self.assertIn("ZeroDivisionError", self.problems("1 / 0"))
        self.assertIn("without an answer", self.problems("import os; os._exit(0)"))
        self.assertIn("no DAG", self.problems("pass"))
        self.assertIn("longer than 4 s", self.problems("import time; time.sleep(60)", timeout=4))
        self.assertIn(
            "cycle",
            self.problems("""
            with DAG("d", schedule=None):
                a, b = BaseOperator(task_id="a"), BaseOperator(task_id="b")
                a >> b >> a
        """).lower(),
        )

    def test_timetables_in_python_are_asked_in_advance(self):
        (self.bundle / "tables.py").write_text(
            textwrap.dedent("""
            from airflow.timetables.base import DagRunInfo, DataInterval, Timetable
            from pendulum import duration
            class EveryThirdDay(Timetable):
                def infer_manual_data_interval(self, *, run_after):
                    return DataInterval.exact(run_after)
                def next_dagrun_info(self, *, last_automated_data_interval, restriction):
                    last = last_automated_data_interval
                    start = last.end if last else restriction.earliest
                    return DagRunInfo.interval(start, start + duration(days=3))
        """)
        )
        source = """
            from tables import EveryThirdDay
            dag = DAG("d", schedule=EveryThirdDay(), start_date=START, catchup=True)
        """
        day, start = 86_400_000, 1_767_225_600_000
        runs = self.dag(source).graph["schedule"]["runs"]
        self.assertEqual(len(runs), 103, "100 after January 10, and January 4, 7 and 10")
        self.assertEqual(
            runs[0],
            {
                "at": start + 3 * day,
                "logical": start,
                "interval_start": start,
                "interval_end": start + 3 * day,
            },
        )
        runs = self.dag(source.replace("catchup=True", "catchup=False")).graph["schedule"]["runs"]
        self.assertEqual([runs[0]["at"], len(runs)], [start + 9 * day, 101])
        once = self.dag('dag = DAG("d", schedule="@once", start_date=START)').graph["schedule"]
        self.assertEqual([run["at"] for run in once["runs"]], [start])

    def test_what_is_not_supported_is_refused_by_name(self):
        cases = [
            ('dag = DAG("d", schedule=[Asset("s3://a")])', "assets"),
            (
                'dag = DAG("d", schedule="@continuous", start_date=START, max_active_runs=1)',
                "@continuous",
            ),
            (
                'dag = DAG("d", schedule=None, dagrun_timeout=timedelta(1))',
                "--allow dagrun-timeout",
            ),
            ('dag = DAG("d", schedule=None, fail_fast=True)', "--allow fail-fast"),
            ('dag = DAG("d", schedule=None, on_failure_callback=print)', "--allow dag-callbacks"),
            (
                'dag = DAG("d", schedule=None, is_paused_upon_creation=True)',
                "--allow paused-upon-creation",
            ),
            (
                'dag = DAG("d", schedule=None, max_consecutive_failed_dag_runs=3)',
                "--allow pause-after-failures",
            ),
            (
                'with DAG("d", schedule=None): BaseOperator(task_id="a", depends_on_past=True)',
                "--allow depends-on-past",
            ),
            (
                'with DAG("d", schedule=None): BaseOperator(task_id="a", max_active_tis_per_dag=1)',
                "max-active-tis",
            ),
            (
                'with DAG("d", schedule=None): BaseOperator(task_id="a", outlets=[Asset("s3://a")])',
                "asset-events",
            ),
            (
                'with DAG("d", schedule=None):'
                ' BaseOperator(task_id="a", executor_config={"KubernetesExecutor": {}})',
                "executor-config",
            ),
            (
                'with DAG("d", schedule=None):'
                ' BaseOperator(task_id="a"); BaseOperator(task_id="b", queue="q")',
                "different queues",
            ),
            (
                """
             with DAG("d", schedule=None):
                 @task_group
                 def group(x): BaseOperator(task_id="a")
                 group.expand(x=[1, 2])
             """,
                "mapped task groups (group)",
            ),
            (
                """
             with DAG("d", schedule=None):
                 @task
                 def items(): return [1]
                 @task
                 def each(x): pass
                 each.expand(x=items().zip(items()))
             """,
                "zipped",
            ),
        ]

        def refusals(index: int, source: str) -> str:
            return self.problems(source, file=f"case{index}.py")

        sources = [source for source, _ in cases]
        with ThreadPoolExecutor() as pool:
            found = list(pool.map(refusals, range(len(cases)), sources))
        for (source, expected), problems in zip(cases, found, strict=True):
            with self.subTest(source):
                self.assertIn(expected, problems)
        dag = self.dag('dag = DAG("d", schedule=None, fail_fast=True)', allow=["fail-fast"])
        self.assertEqual(len(dag.warnings), 1)


if __name__ == "__main__":
    unittest.main()
