"""Step 1: the unmodified Task SDK runs tasks with no Airflow server and no metadata database.

Set RECORD=1 to rewrite the fixtures the Rust facade is tested against.
"""

import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

from tests.sdk.execution_api import ExecutionApi

ROOT = Path(__file__).parents[2]
FIXTURES = ROOT / "crates/agent/tests/fixtures"
LAUNCH = ROOT / "crates/agent/python/launch.py"
DAGS = Path(__file__).parent / "sdk/dags"
# Fields whose value differs from run to run, and what a fixture says instead.
VOLATILE = {
    "hostname": "worker",
    "unixname": "user",
    "pid": 1,
    "start_date": "2026-01-01T00:00:01Z",
    "end_date": "2026-01-01T00:00:02Z",
}
# What the fake Execution API answers to a call that it does not know.
NOT_ANSWERED = 501
LAUNCH_TIMEOUT_SECONDS = 120


class TaskSdk(unittest.TestCase):
    def setUp(self):
        self.api = ExecutionApi()
        self.addCleanup(self.api.close)
        self.home = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.log = ""  # the log of the task that ran last, for the message of a failed assertion

    def task_spec(self, ti_id, task_id, try_number, map_index):
        """What `launch.py` reads on stdin."""
        return {
            "ti": {
                "id": ti_id,
                "task_id": task_id,
                "dag_id": "probe",
                "run_id": "manual__1",
                "try_number": try_number,
                "map_index": map_index,
                "dag_version_id": str(uuid.uuid4()),
            },
            "bundle": "dags",
            "file": "probe.py",
            "token": "test-token",
            "server": self.api.url,
            "log": str(self.home / f"{ti_id}.log"),
        }

    def launch_environment(self):
        bundle = [
            {
                "name": "dags",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(DAGS)},
            }
        ]
        return {
            "PATH": os.environ["PATH"],
            "HOME": str(self.home),
            "AIRFLOW_HOME": str(self.home),
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(bundle),
            "AIRFLOW__WORKERS__MIN_HEARTBEAT_INTERVAL": "1",
            # Any attempt to reach the metadata database must fail.
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:////nonexistent/airflow.db",
        }

    def run_task(self, task_id, *, max_tries=0, try_number=1, map_index=-1):
        """Runs one attempt of a task of `probe.py`. Returns the body of the request that set the
        task's final state, and all the calls that the task made."""
        self.api.max_tries = max_tries
        exchanges_before = len(self.api.exchanges)
        ti_id = str(uuid.uuid4())
        spec = self.task_spec(ti_id, task_id, try_number, map_index)
        completed = subprocess.run(
            [sys.executable, str(LAUNCH)],
            input=json.dumps(spec),
            capture_output=True,
            text=True,
            env=self.launch_environment(),
            timeout=LAUNCH_TIMEOUT_SECONDS,
            check=False,
        )
        log_path = Path(spec["log"])
        task_log = log_path.read_text() if log_path.exists() else ""
        self.log = task_log + completed.stdout + completed.stderr
        # The id of the task instance differs from run to run: a fixture says `TI`.
        new_exchanges = json.dumps(self.api.exchanges[exchanges_before:])
        exchanges = json.loads(new_exchanges.replace(ti_id, "TI"))
        unanswered = [e for e in exchanges if e["response"]["status"] == NOT_ANSWERED]
        self.assertEqual(unanswered, [], self.log)
        name = task_id if map_index < 0 else f"{task_id}-{map_index}"
        self.record(name, exchanges)
        states = [
            e["request"]["body"] for e in exchanges if e["request"]["path"].endswith("/TI/state")
        ]
        self.assertEqual(len(states), 1, self.log)
        return states[0], exchanges

    def final_state(self, task_id, **options):
        """The state that one attempt of the task reported: `success`, `failed`, ..."""
        state_request, _ = self.run_task(task_id, **options)
        return state_request["state"]

    def record(self, name, exchanges):
        if not os.environ.get("RECORD"):
            return
        kept = []
        seen_heartbeat = False
        for exchange in exchanges:
            is_heartbeat = exchange["request"]["path"].endswith("/heartbeat")
            # How many heartbeats a task sends depends on how long it takes: the fixture has one.
            if not (is_heartbeat and seen_heartbeat):
                kept.append(exchange)
            seen_heartbeat |= is_heartbeat
            body = exchange["request"]["body"]
            if isinstance(body, dict):
                body.update({k: v for k, v in VOLATILE.items() if k in body})
        text = re.sub(re.escape(str(self.home)), "/home", json.dumps(kept, indent=1))
        (FIXTURES / f"{name}.json").write_text(text + "\n")

    def test_task_decorator_with_connection_variable_and_xcom(self):
        state, exchanges = self.run_task("produce")
        self.assertEqual(state["state"], "success", self.log)
        paths = [e["request"]["path"] for e in exchanges]
        self.assertEqual(paths[0], "/execution/task-instances/TI/run")
        self.assertIn("/execution/connections/crm", paths)
        self.assertIn("/execution/variables/region", paths)
        self.assertEqual(
            self.api.xcoms["probe", "manual__1", "produce", "return_value", -1], {"rows": [1, 2, 3]}
        )
        self.assertEqual(self.final_state("consume"), "success", self.log)
        self.assertEqual(
            self.api.xcoms["probe", "manual__1", "consume", "extra", -1], "pushed by hand"
        )

    def test_provider_operator(self):
        self.assertEqual(self.final_state("bash"), "success", self.log)
        self.assertIn("run=manual__1 try=1", self.log)

    def test_failure_and_retry(self):
        self.assertEqual(self.final_state("fails"), "failed", self.log)
        self.assertEqual(self.final_state("retries", max_tries=2), "up_for_retry", self.log)

    def test_heartbeat(self):
        state, exchanges = self.run_task("slow")
        self.assertEqual(state["state"], "success", self.log)
        self.assertTrue(any(e["request"]["path"].endswith("/heartbeat") for e in exchanges))

    def test_skip_branch_reschedule_defer_and_trigger(self):
        self.assertEqual(self.final_state("skips"), "skipped", self.log)
        _, exchanges = self.run_task("branch")
        skipped = [
            e["request"]["body"]
            for e in exchanges
            if e["request"]["path"].endswith("/skip-downstream")
        ]
        self.assertEqual(skipped, [{"tasks": [["right", -1]]}], self.log)
        self.assertEqual(self.final_state("reschedules"), "up_for_reschedule", self.log)
        self.assertEqual(self.final_state("defers"), "deferred", self.log)
        self.assertEqual(self.final_state("triggers"), "success", self.log)

    def test_mapped_tasks(self):
        self.assertEqual(self.final_state("items"), "success", self.log)
        self.assertEqual(self.api.lengths, {"items": 2})
        for index in (0, 1):
            self.assertEqual(self.final_state("each", map_index=index), "success", self.log)
        self.assertEqual(self.final_state("total"), "success", self.log)


if __name__ == "__main__":
    unittest.main()
