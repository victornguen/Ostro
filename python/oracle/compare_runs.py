"""Runs the example DAGs that Airflow ships, once in Airflow and once here, and compares the state of every task.

    OSTRO_DATABASE_URL=postgres://… python -m oracle.compare_runs BINARIES OUT

BINARIES is the directory with ostro-server and ostro-agent, OUT gets the results. The database must be empty. Run it
where there is no internet: the examples download packages and call web services, which then fails here and there alike.
"""

import contextlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import airflow

EXAMPLES = {"core": "example_dags", "standard": "providers/standard/example_dags"}
# Features that make no difference for a single run in which nothing fails to start.
ALLOW = ["asset-events", "dagrun-timeout", "depends-on-past", "deadline"]
LONGEST_RUN = 240
# Airflow wants them registered.
PLUGINS = """
from airflow.example_dags.plugins.decreasing_priority_weight_strategy import DecreasingPriorityWeightStrategyPlugin
from airflow.example_dags.plugins.workday import WorkdayTimetablePlugin
"""
# In a database that Airflow was stopped over, so its own models are no help. No loops, so no regions.
STATES = "select task_id, region_index, state from task_instance where archived_reason is null and dag_id = ?"
PYTHON = Path(__file__).parents[1]


def reference(bundle, template, dag):
    with tempfile.TemporaryDirectory() as home:
        shutil.copytree(template, home, dirs_exist_ok=True)
        env = {**os.environ, **airflow_settings(home, bundle)}
        command = [
            sys.executable,
            "-P",
            "-m",
            "oracle.airflow_run",
            bundle,
            dag["file"],
            dag["dag_id"],
            dag["date"],
        ]
        try:
            done = subprocess.run(
                command, env=env, capture_output=True, text=True, timeout=LONGEST_RUN
            )
        except subprocess.TimeoutExpired:
            with contextlib.closing(sqlite3.connect(f"{home}/airflow.db")) as db:
                return final("running", db.execute(STATES, [dag["dag_id"]]))
        try:
            return json.loads(done.stdout)
        except json.JSONDecodeError:
            return {
                "state": "no answer",
                "tasks": {},
                "log": done.stdout[-500:] + done.stderr[-2000:],
            }


def final(run, tasks):
    """Both systems have their own names for what is not over."""
    ended = {"success", "failed", "skipped", "upstream_failed"}
    return {
        "state": run,
        "tasks": {
            f"{task}[{index}]": state if state in ended else "not ended"
            for task, index, state in tasks
        },
    }


def airflow_settings(home, bundle):
    return {
        "PYTHONPATH": f"{PYTHON}:{bundle}",
        "AIRFLOW_HOME": str(home),
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{home}/airflow.db",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
    }


def report(out):
    """A DAG that asked for something that is not built does not count as the same, even if it failed in Airflow too."""
    unbuilt = {}
    for log in (out / "agent" / "logs").glob("*.log"):
        for line in log.read_text(errors="replace").splitlines():
            if reason := re.search(r"'message': '([^']+)', 'reason': 'not_implemented'", line):
                with contextlib.suppress(json.JSONDecodeError):
                    unbuilt[json.loads(line).get("dag_id")] = re.sub(
                        r"/[0-9a-f]{8}-[0-9a-f-]{27}", "/…", reason[1]
                    )
    verdicts = Counter()
    for result in json.loads((out / "runs.json").read_text()):
        theirs, mine = result["airflow"], result["ostro"]
        same = theirs["tasks"] == mine["tasks"] and theirs["state"] == mine["state"]
        verdict = "not built" if result["dag_id"] in unbuilt else "same" if same else "different"
        verdicts[verdict] += 1
        print(
            f"{verdict:9}",
            result["dag_id"],
            theirs["state"],
            mine["state"],
            unbuilt.get(result["dag_id"], ""),
        )
        for task in sorted(theirs["tasks"].keys() | mine["tasks"].keys()):
            if theirs["tasks"].get(task) != mine["tasks"].get(task):
                print("          ", task, theirs["tasks"].get(task), mine["tasks"].get(task))
    print(dict(verdicts))


def main():
    binaries, out = Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()
    out.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="ostro-compare-"))
    bundle = work / "bundle"
    for name, directory in EXAMPLES.items():
        shutil.copytree(Path(airflow.__file__).parent / directory, bundle / name)
    now = datetime.now(UTC).replace(microsecond=0)

    command = [
        sys.executable,
        "-m",
        "compiler",
        str(bundle),
        "--out",
        str(work / "graphs"),
        "--group",
        "default",
    ]
    for name in ALLOW:
        command += ["--allow", name]
    with open(out / "refused.txt", "w") as refused:
        compiled = subprocess.run(
            command, cwd=PYTHON, stdout=subprocess.PIPE, stderr=refused, text=True
        )
    dags = [json.loads(line) for line in compiled.stdout.splitlines()]
    for number, dag in enumerate(dags):
        # Some wait for or trigger others on their own date. In Airflow each is alone in its database, so let them be
        # alone with their date here.
        dag["date"] = (now - timedelta(minutes=number)).isoformat()
    print(len(dags), "DAGs compile", flush=True)

    template = work / "airflow"
    template.mkdir()
    (template / "plugins").mkdir()
    (template / "plugins" / "examples.py").write_text(PLUGINS)
    for module in (["airflow", "db", "migrate"], ["oracle.airflow_run", str(bundle)]):
        with open(out / "airflow.log", "a") as log:
            subprocess.run(
                [sys.executable, "-m", *module],
                env={**os.environ, **airflow_settings(template, bundle)},
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=log,
            )
    logs = {name: open(out / f"{name}.log", "w") for name in ("server", "agent")}
    server = subprocess.Popen([binaries / "ostro-server", "serve"], stderr=logs["server"])
    agent_env = {
        **os.environ,
        "OSTRO_DAGS": str(bundle),
        "OSTRO_PYTHON": sys.executable,
        "OSTRO_CAPACITY": "16",
        "OSTRO_AGENT_DIR": str(out / "agent"),
        "OSTRO_WORKER": "compare",
    }
    agent = subprocess.Popen([binaries / "ostro-agent"], env=agent_env, stderr=logs["agent"])

    def control(*arguments):
        command = [binaries / "ostro-server", *arguments]
        return subprocess.run(command, check=True, capture_output=True, text=True).stdout

    def ours(dag):
        control("trigger", dag["dag_id"], "compare", "", dag["date"])
        deadline = time.monotonic() + LONGEST_RUN
        while True:
            state, *rows = control("status", dag["dag_id"], "compare").splitlines()
            if state in ("success", "failed") or time.monotonic() > deadline:
                break
            time.sleep(1)
        rows = [row.split("\t") for row in rows]
        return final(state, (row[:3] for row in rows if row[2] != "expanded"))

    try:
        time.sleep(15)  # until the server has the lease
        for dag in dags:
            # Only the runs that are triggered here.
            path = Path(dag["graph"])
            path.write_text(json.dumps({**json.loads(path.read_text()), "schedule": None}))
            control("put-dag", str(path), dag["version"])
        with ThreadPoolExecutor(8) as pool:
            here = list(pool.map(ours, dags))
        with ThreadPoolExecutor(6) as pool:
            there = list(pool.map(lambda dag: reference(str(bundle), template, dag), dags))
    finally:
        agent.terminate()
        server.terminate()
    results = [
        {"dag_id": dag["dag_id"], "file": dag["file"], "airflow": theirs, "ostro": mine}
        for dag, theirs, mine in zip(dags, there, here, strict=True)
    ]
    (out / "runs.json").write_text(json.dumps(results, indent=1))
    report(out)
    shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
