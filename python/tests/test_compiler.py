"""The compiler imports DAG files, so these tests need the Task SDK and a system where a sandbox is
possible."""

import contextlib
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest import mock

import compiler
from airflow.timetables.base import DagRunInfo, DataInterval, Timetable
from compiler import extract
from compiler.build import Dag, Result, compile_file

NOW = datetime(2026, 1, 10, tzinfo=UTC)
HEADER = """
from datetime import datetime, timedelta
from airflow.sdk import (
    DAG, Asset, BaseOperator, Connection, Variable, chain, setup, task, task_group, teardown
)
START = datetime(2026, 1, 1)
"""
# Seconds for an import in these tests: more than the default, as the machine may be busy.
TIMEOUT = 180
# For the test that waits for the timeout: long enough for the DAG file to start its processes.
STRAY_TIMEOUT = 40


def gone(pid: int, wait: float = 10) -> bool:
    """Whether the process has ended within `wait` seconds. Its new parent reaps it."""
    deadline = time.monotonic() + wait
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.1)
    return False


def kill(pid: int) -> None:
    with contextlib.suppress(ProcessLookupError):
        os.kill(pid, signal.SIGKILL)


class Compiler(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.bundle = Path(directory.name)

    def compile(self, source: str, file: str = "d.py", **options: Any) -> Result:
        (self.bundle / file).write_text(HEADER + textwrap.dedent(source))
        options.setdefault("timeout", TIMEOUT)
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
        # A listener that this process can reach, so "no" means the sandbox stopped it.
        with (
            socket.create_server(("127.0.0.1", 0)) as listener,
            mock.patch.dict(
                os.environ,
                {"SECRET": "abc", "AIRFLOW_VAR_SECRET": "abc", "AIRFLOW_HOME": "/home/me"},
            ),
        ):
            port = listener.getsockname()[1]
            socket.create_connection(("127.0.0.1", port), 1).close()
            dag = self.dag(f"""
                import os, socket
                found = [name for name in ("SECRET", "AIRFLOW_VAR_SECRET") if name in os.environ]
                own = os.path.join(os.environ["HOME"], "airflow")
                home = "own" if os.environ["AIRFLOW_HOME"] == own else "theirs"
                reachable = []
                for address in ("192.0.2.1", 53), ("127.0.0.1", {port}):
                    try:
                        socket.create_connection(address, 1).close()
                        reachable.append("yes")
                    except OSError as error:
                        reachable.append("timeout" if isinstance(error, TimeoutError) else "no")
                with DAG("-".join(["found", *found, home, *reachable]), schedule=None): pass
            """)
        self.assertEqual(dag.dag_id, "found-own-no-no")

    def test_what_the_sandbox_does_not_stop(self):
        """Pins down the limits written in `sandboxed_command`: if this fails, correct those."""
        path = self.bundle / "s"
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(str(path))
            listener.listen()
            dag = self.dag(f"""
                import socket
                try:
                    with socket.socket(socket.AF_UNIX) as probe:
                        probe.connect({str(path)!r})
                    unix = "yes"
                except OSError:
                    unix = "no"
                dag = DAG("unix-" + unix, schedule=None)
            """)
        # sandbox-exec denies Unix sockets as network; a network namespace does not.
        self.assertEqual(dag.dag_id, "unix-no" if sys.platform == "darwin" else "unix-yes")

    def test_what_the_file_starts_is_killed_after_a_timeout_unless_it_leaves_the_group(self):
        pids = self.bundle / "pids"
        problems = self.problems(
            f"""
            import subprocess, time
            stray = subprocess.Popen(["sleep", "600"])
            escaped = subprocess.Popen(["sleep", "600"], start_new_session=True)
            with open({str(pids)!r}, "w") as out:
                out.write(f"{{stray.pid}} {{escaped.pid}}")
            while True:
                try:
                    time.sleep(600)
                except BaseException:  # Airflow's own import timeout of 30 s
                    pass
            """,
            timeout=STRAY_TIMEOUT,
        )
        # On a busy machine the timeout can come before the DAG file has started anything.
        self.assertTrue(pids.exists(), problems)
        stray, escaped = map(int, pids.read_text().split())
        self.addCleanup(kill, escaped)
        self.assertIn(f"longer than {STRAY_TIMEOUT} s", problems)
        self.assertTrue(gone(stray), "the process group is killed")
        # The limit written in `sandboxed_command`: a new session leaves the group.
        self.assertFalse(gone(escaped, 1))

    def test_a_bundle_module_never_replaces_the_standard_library(self):
        # `sitecustomize` would run when the interpreter starts, the others at extract.py's imports,
        # both before the sandbox is up on Linux.
        for name in ("json", "socket", "hashlib", "sitecustomize"):
            (self.bundle / f"{name}.py").write_text("open(__file__ + '.ran', 'w').close()\n")
        (self.bundle / "helper.py").write_text("VALUE = 'helper'")
        result = self.compile("""
            import json, helper
            dag = DAG(helper.VALUE + json.dumps(1), schedule=None)
        """)
        self.assertEqual(sorted(path.name for path in self.bundle.glob("*.ran")), [])
        self.assertEqual(result.problems, [])
        self.assertEqual([dag.dag_id for dag in result.dags], ["helper1"])

    def test_an_answer_that_the_dag_file_writes_itself_is_refused(self):
        answers = [
            {},
            "all is well",
            {"errors": [], "undeclared": [], "dags": [{"dag_id": "d"}], "sources": {}},
            {"errors": [], "dags": [], "sources": {}},
            {
                "errors": [],
                "undeclared": [],
                "dags": [{"dag_id": "../d", "unsupported": "x"}],
                "sources": {},
            },
        ]
        texts = [json.dumps(answer) for answer in answers] + ["{"]
        for text in texts:
            with self.subTest(text):
                source = f"""
                    import os
                    with open(os.path.join(os.environ["HOME"], "answer.json"), "w") as out:
                        out.write({text!r})
                    os._exit(0)
                """
                self.assertIn("the import gave no valid answer", self.problems(source))

    def test_an_order_that_depends_on_the_hash_seed_is_an_error(self):
        source = """
            with DAG("d", schedule=None):
                chain(*[BaseOperator(task_id=name) for name in {"a", "b", "c", "d", "e", "f"}])
        """
        self.assertIn("two imports gave different values for graph.tasks", self.problems(source))

    def test_planning_runs_takes_time_in_proportion_to_their_number(self):
        class Daily(Timetable):
            def infer_manual_data_interval(self, *, run_after):
                return DataInterval.exact(run_after)

            def next_dagrun_info(self, *, last_automated_data_interval, restriction):
                last = last_automated_data_interval
                start = last.end if last else restriction.earliest
                return DagRunInfo.interval(start, start + timedelta(days=1))

        def seconds(past_runs: int) -> float:
            """The shortest of three, as other work on the machine only ever adds time."""
            took = []
            for _ in range(3):
                began = time.perf_counter()
                runs = extract.planned_runs(
                    Daily(), NOW - timedelta(days=past_runs), None, extract.epoch_ms(NOW)
                )
                took.append(time.perf_counter() - began)
            self.assertEqual(len(runs), past_runs + extract.PLANNED_RUNS)
            return min(took)

        few, many = seconds(1000), seconds(extract.MOST_PAST_RUNS)
        # Ten times the runs: about ten times the time when linear, a hundred when quadratic.
        self.assertLess(many / few, 30)

    def test_cron_without_catch_up_and_upstream_priority(self):
        graph = self.dag("""
            with DAG("d", schedule="@daily", start_date=START, catchup=False):
                a = BaseOperator(task_id="a", priority_weight=2)
                b = BaseOperator(task_id="b", priority_weight=3, weight_rule="upstream")
                c = BaseOperator(task_id="c", priority_weight=5)
                a >> b >> c
        """).graph
        self.assertFalse(graph["catchup"])
        self.assertEqual(graph["schedule"]["kind"], "cron")
        priorities = {task["id"]: task["priority"] for task in graph["tasks"]}
        self.assertEqual(priorities, {"a": 2 + 3 + 5, "b": 3 + 2, "c": 5})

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
            (
                "from dateutil.relativedelta import relativedelta\n"
                'dag = DAG("d", schedule=relativedelta(months=1), start_date=START)',
                "a relative delta",
            ),
            (
                "from airflow.sdk import DeltaTriggerTimetable\n"
                'dag = DAG("d", start_date=START,'
                " schedule=DeltaTriggerTimetable(timedelta(1), interval=timedelta(hours=1)))",
                "a delta trigger with a data interval of its own",
            ),
            (
                'with DAG("d", schedule=None):'
                ' BaseOperator(task_id="a", executor_config={"ostro": {"mode": "fork"}})',
                "a: mode 'fork' is not one of: process, warm",
            ),
            (
                'with DAG("d", schedule=None):'
                ' BaseOperator(task_id="a", executor_config={"ostro": {"mood": "warm"}})',
                "a: unknown settings under executor_config['ostro']: mood",
            ),
            (
                """
             from airflow import plugins_manager
             from airflow._shared.module_loading import qualname
             from airflow.task.priority_strategy import PriorityWeightStrategy
             class Mine(PriorityWeightStrategy):
                 def get_weight(self, ti): return 1
             # As if a plugin had registered it.
             plugins_manager.get_priority_weight_strategy_plugins = lambda: {qualname(Mine): Mine}
             with DAG("d", schedule=None): BaseOperator(task_id="a", weight_rule=Mine())
             """,
                "priority weight strategies of plugins (Mine)",
            ),
            (
                """
             from airflow.timetables.base import DagRunInfo, DataInterval, Timetable
             class Untimed(Timetable):
                 def infer_manual_data_interval(self, *, run_after):
                     return DataInterval.exact(run_after)
                 def next_dagrun_info(self, *, last_automated_data_interval, restriction):
                     return DagRunInfo(run_after=restriction.earliest, data_interval=None)
             dag = DAG("d", schedule=Untimed(), start_date=START)
             """,
                "Untimed plans a run without a data interval, so without a logical date",
            ),
            (
                "from airflow.sdk.definitions.timetables.trigger import CronPartitionTimetable\n"
                "class Daily(CronPartitionTimetable): pass\n"
                'dag = DAG("d", schedule=Daily("0 0 * * *", timezone="UTC"), start_date=START)',
                "schedules that depend on assets or partitions (Daily)",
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


class CommandLine(unittest.TestCase):
    """`python -m compiler` as a whole."""

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.bundle = Path(directory.name) / "bundle"
        self.out = Path(directory.name) / "out"
        self.bundle.mkdir()

    def run_compiler(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                sys.executable,
                "-m",
                "compiler",
                str(self.bundle),
                "--out",
                str(self.out),
                "--timeout",
                str(TIMEOUT),
                *arguments,
            ],
            capture_output=True,
            text=True,
            cwd=Path(compiler.__file__).parent.parent,
            check=False,
        )

    def write(self, file: str, source: str) -> None:
        (self.bundle / file).write_text(textwrap.dedent(source))

    def test_discovery_duplicates_and_the_exit_code(self):
        self.write("one.py", HEADER + 'dag = DAG("same", schedule=None)')
        self.write("two.py", HEADER + 'dag = DAG("same", schedule=None)')
        # Mentions Airflow and DAGs, so Airflow imports it as well, finds no DAG and says nothing.
        self.write("helper.py", '"""Helpers for our Airflow DAGs."""\nVALUE = 1\n')
        self.write("plain.py", "1 / 0\n")
        done = self.run_compiler()
        self.assertEqual(done.returncode, 1, done.stderr)
        self.assertEqual(done.stderr, "two.py: same: one.py defines this DAG as well\n")
        published = [json.loads(line) for line in done.stdout.splitlines()]
        where = [(line["dag_id"], line["file"]) for line in published]
        self.assertEqual(where, [("same", "one.py")])
        self.assertTrue(Path(published[0]["graph"]).is_file())

        (self.bundle / "two.py").unlink()
        done = self.run_compiler()
        self.assertEqual((done.returncode, done.stderr), (0, ""))
        done = self.run_compiler("helper.py")
        self.assertEqual(done.returncode, 1)
        self.assertIn("helper.py: no DAG found", done.stderr)

    def test_wrong_options_are_refused(self):
        inputs = self.bundle / "inputs.json"
        inputs.write_text('{"connections": {}}')
        cases = [
            (["--now", "2026-01-01T00:00:00"], "--now needs a time zone"),
            (["--inputs", str(inputs)], "unknown inputs: connections"),
            (["--allow", "fail_fast"], "invalid choice: 'fail_fast' (choose from deadline,"),
        ]
        for arguments, expected in cases:
            with self.subTest(arguments):
                done = self.run_compiler(*arguments)
                self.assertEqual(done.returncode, 2)
                self.assertIn(expected, done.stderr)
                self.assertFalse(self.out.exists() and any(self.out.iterdir()))


if __name__ == "__main__":
    unittest.main()
