"""Airflow's side: triggers through its REST API from one long-lived client, never through the
`airflow` command, whose start-up would be charged to Airflow. Runs in a container on the stack's
network."""

import http.client
import json
import random
import sys
import time
import urllib.parse
from pathlib import Path

import common

DAGS = Path("/dags")
ENDS = {"success", "failed"}
OK = 200
# The server closes a connection that has been idle for a few seconds; open a new one before that.
IDLE = 2.0
E_REPS = 3

FRESH = """import time

from airflow.sdk import dag, get_current_context, task
from stamp import write


@task
def only(n: int) -> int:
    now = time.time()
    context = get_current_context()
    write(context["ti"].dag_id, context["run_id"], context["ti"].task_id, "begin", now)
    write(context["ti"].dag_id, context["run_id"], context["ti"].task_id, "end", time.time())
    return n + 1


@dag(schedule=None)
def {name}() -> None:
    only(0)


{name}()
"""


class Airflow:
    success = "success"

    def __init__(self) -> None:
        self.connection: http.client.HTTPConnection | None = None
        self.used = 0.0
        self.token = ""
        self.token = self.call("GET", "/auth/token")[1]["access_token"]

    def call(self, method: str, path: str, body: object = None) -> tuple[int, dict]:
        if self.connection is None or time.monotonic() - self.used > IDLE:
            if self.connection is not None:
                self.connection.close()
            self.connection = http.client.HTTPConnection("api-server", 8080, timeout=60)
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        data = None if body is None else json.dumps(body)
        self.connection.request(method, path, body=data, headers=headers)
        response = self.connection.getresponse()
        answer = response.read()
        self.used = time.monotonic()
        is_json = response.headers.get_content_type() == "application/json"
        return response.status, json.loads(answer) if is_json else {}

    def ask(self, method: str, path: str, body: object = None) -> dict:
        status, answer = self.call(method, path, body)
        if status // 100 != OK // 100:
            raise RuntimeError(f"{method} {path}: {status} {answer}")
        return answer

    def trigger(self, flow: str, run: str) -> str:
        body = {"dag_run_id": run, "logical_date": None}
        self.ask("POST", f"/api/v2/dags/{flow}/dagRuns", body)
        return run

    def ended(self, handle: str, flow: str) -> str | None:
        run = urllib.parse.quote(handle, safe="")
        state = self.ask("GET", f"/api/v2/dags/{flow}/dagRuns/{run}")["state"]
        return state if state in ENDS else None

    def schedule(self, on: bool) -> None:
        self.ask("PATCH", "/api/v2/dags/tick", {"is_paused": not on})


def ready() -> None:
    """Waits until the scheduler and the dag-processor are healthy and the DAGs are known."""

    def get() -> bool | None:
        try:
            airflow = Airflow()
            health = airflow.ask("GET", "/api/v2/monitor/health")
            alive = all(health[c]["status"] == "healthy" for c in ("scheduler", "dag_processor"))
            names = ("chain", "burst", "probe", "tick")
            known = all(airflow.call("GET", f"/api/v2/dags/{n}")[0] == OK for n in names)
        except (OSError, KeyError, RuntimeError, http.client.HTTPException):
            return None
        return True if alive and known else None

    common.wait_for("Airflow to be ready", get, 600, 2)


def appear(prefix: str, spread: float) -> None:
    """E: writes a DAG file nobody has seen and triggers it as soon as the API takes it."""
    airflow = Airflow()
    results = []
    for rep in range(1, E_REPS + 1):
        name = f"{prefix}{rep}"
        # A random moment within the interval at which new files are looked for: one repetition
        # straight after another would always meet the start of that interval.
        pause = random.uniform(0, spread)
        time.sleep(pause)
        sent = time.time()
        (DAGS / f"{name}.tmp").write_text(FRESH.format(name=name))
        (DAGS / f"{name}.tmp").rename(DAGS / f"{name}.py")
        body = {"dag_run_id": name, "logical_date": None}
        refused = 0
        while airflow.call("POST", f"/api/v2/dags/{name}/dagRuns", body)[0] != OK:
            refused += 1
            if time.time() - sent > spread + 600:
                raise TimeoutError(f"{name} was not accepted")
            time.sleep(0.25)
        accepted = time.time()
        rows = common.wait_for(name, common.Stamps().when_ended(name, [name], 1), 600)
        state = common.wait_for(f"end of {name}", lambda n=name: airflow.ended(n, n), 120, 0.2)
        begin = next(r["t"] for r in rows if r["event"] == "begin")
        results.append((accepted - sent, begin - sent))
        print(
            f"E {name} state={state} waited_before={pause:.1f} to_accepted={accepted - sent:.4f} "
            f"to_first_begin={begin - sent:.4f} triggers_refused={refused} (one each 0.25 s)",
            flush=True,
        )
    common.summary("E to_accepted", [accepted for accepted, _ in results])
    common.summary("E to_first_begin", [begin for _, begin in results])


def main(argv: list[str]) -> None:
    match argv:
        case ["ready"]:
            ready()
        case ["e", prefix, spread]:
            appear(prefix, float(spread))
        case _:
            if not common.run(Airflow, argv):
                raise SystemExit(f"unknown command: {argv}")


if __name__ == "__main__":
    main(sys.argv[1:])
