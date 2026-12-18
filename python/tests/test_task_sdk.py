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
VOLATILE = {
    "hostname": "worker",
    "unixname": "user",
    "pid": 1,
    "start_date": "2026-01-01T00:00:01Z",
    "end_date": "2026-01-01T00:00:02Z",
}


class TaskSdk(unittest.TestCase):
    def setUp(self):
        self.api = ExecutionApi()
        self.addCleanup(self.api.close)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)

    def run_task(self, task_id, *, max_tries=0, try_number=1, map_index=-1):
        self.api.max_tries = max_tries
        start = len(self.api.exchanges)
        ti_id = str(uuid.uuid4())
        spec = {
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
        bundle = [
            {
                "name": "dags",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(Path(__file__).parent / "sdk/dags")},
            }
        ]
        env = {
            "PATH": os.environ["PATH"],
            "HOME": str(self.home),
            "AIRFLOW_HOME": str(self.home),
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(bundle),
            "AIRFLOW__WORKERS__MIN_HEARTBEAT_INTERVAL": "1",
            # Any attempt to reach the metadata database must fail.
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:////nonexistent/airflow.db",
        }
        done = subprocess.run(
            [sys.executable, str(ROOT / "crates/agent/python/launch.py")],
            input=json.dumps(spec),
            capture_output=True,
            text=True,
            env=env,
            timeout=120,
        )
        log = Path(spec["log"])
        self.log = (log.read_text() if log.exists() else "") + done.stdout + done.stderr
        exchanges = json.loads(json.dumps(self.api.exchanges[start:]).replace(ti_id, "TI"))
        unanswered = [e for e in exchanges if e["response"]["status"] == 501]
        self.assertEqual(unanswered, [], self.log)
        self.record(task_id + (f"-{map_index}" if map_index >= 0 else ""), exchanges)
        states = [
            e["request"]["body"] for e in exchanges if e["request"]["path"].endswith("/TI/state")
        ]
        self.assertEqual(len(states), 1, self.log)
        return states[0], exchanges

    def record(self, name, exchanges):
        if not os.environ.get("RECORD"):
            return
        seen_heartbeat, kept = False, []
        for exchange in exchanges:
            heartbeat = exchange["request"]["path"].endswith("/heartbeat")
            if not (heartbeat and seen_heartbeat):
                kept.append(exchange)
            seen_heartbeat |= heartbeat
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
        state, _ = self.run_task("consume")
        self.assertEqual(state["state"], "success", self.log)
        self.assertEqual(
            self.api.xcoms["probe", "manual__1", "consume", "extra", -1], "pushed by hand"
        )

    def test_provider_operator(self):
        state, _ = self.run_task("bash")
        self.assertEqual(state["state"], "success", self.log)
        self.assertIn("run=manual__1 try=1", self.log)

    def test_failure_and_retry(self):
        self.assertEqual(self.run_task("fails")[0]["state"], "failed", self.log)
        self.assertEqual(
            self.run_task("retries", max_tries=2)[0]["state"], "up_for_retry", self.log
        )

    def test_heartbeat(self):
        state, exchanges = self.run_task("slow")
        self.assertEqual(state["state"], "success", self.log)
        self.assertTrue(any(e["request"]["path"].endswith("/heartbeat") for e in exchanges))

    def test_skip_branch_reschedule_defer_and_trigger(self):
        self.assertEqual(self.run_task("skips")[0]["state"], "skipped", self.log)
        _, exchanges = self.run_task("branch")
        skipped = [
            e["request"]["body"]
            for e in exchanges
            if e["request"]["path"].endswith("/skip-downstream")
        ]
        self.assertEqual(skipped, [{"tasks": [["right", -1]]}], self.log)
        self.assertEqual(self.run_task("reschedules")[0]["state"], "up_for_reschedule", self.log)
        self.assertEqual(self.run_task("defers")[0]["state"], "deferred", self.log)
        self.assertEqual(self.run_task("triggers")[0]["state"], "success", self.log)

    def test_mapped_tasks(self):
        self.assertEqual(self.run_task("items")[0]["state"], "success", self.log)
        self.assertEqual(self.api.lengths, {"items": 2})
        for index in (0, 1):
            self.assertEqual(
                self.run_task("each", map_index=index)[0]["state"], "success", self.log
            )
        self.assertEqual(self.run_task("total")[0]["state"], "success", self.log)


if __name__ == "__main__":
    unittest.main()
