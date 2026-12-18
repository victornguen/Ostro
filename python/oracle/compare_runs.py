"""Runs the example DAGs that Airflow ships, once in Airflow and once here, and compares the
state of every task.

    OSTRO_DATABASE_URL=postgres://… python -m oracle.compare_runs BINARIES OUT

BINARIES is the directory with ostro-server and ostro-agent, OUT gets the results. The database must
be empty. Run it where there is no internet: the examples download packages and call web services,
which then fails here and there alike.
"""

import argparse
import contextlib
import enum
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
from collections.abc import Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NotRequired, TypedDict

import airflow

# Directories of Airflow's package that hold the examples, by the name they get in the bundle.
EXAMPLES = {"core": "example_dags", "standard": "providers/standard/example_dags"}
# Features that make no difference for a single run in which nothing fails to start.
ALLOW = ["asset-events", "dagrun-timeout", "depends-on-past", "deadline"]
# Seconds a run may take, in Airflow and here. Anything longer is cut off and compared as it stands.
LONGEST_RUN = 240
# Seconds until the server has taken the lease, and so accepts DAGs.
SERVER_STARTUP = 15
# Seconds between two questions about a run that has not ended.
POLL_INTERVAL = 1
# Seconds a stopped process has to exit before it is killed.
STOP_GRACE = 30
# Runs in flight at once. Each reference run is a whole Airflow process with its own database, so
# fewer of them run together than of the runs here.
OSTRO_PARALLEL = 8
AIRFLOW_PARALLEL = 6
# Tasks the agent runs at once.
AGENT_CAPACITY = "16"
# How much of what Airflow printed is kept when it gave no answer: from its output, from its errors.
KEPT_STDOUT = 500
KEPT_STDERR = 2000
# Airflow wants them registered.
PLUGINS = """
from airflow.example_dags.plugins.decreasing_priority_weight_strategy import (
    DecreasingPriorityWeightStrategyPlugin,
)
from airflow.example_dags.plugins.workday import WorkdayTimetablePlugin
"""
# In a database that Airflow was stopped over, so its own models are no help.
# No loops, so no regions.
STATES = (
    "select task_id, region_index, state from task_instance "
    "where archived_reason is null and dag_id = ?"
)
# What both systems call a task that is over. Everything else (queued, running, ...) is named
# differently by each, so it is compared as "not ended".
ENDED_STATES = {"success", "failed", "skipped", "upstream_failed"}
# The states in which a run here is over.
ENDED_RUN_STATES = {"success", "failed"}
# The `python/` directory: where `compiler` and `oracle` are importable from.
PYTHON_DIR = Path(__file__).parents[1]
# The agent logs the refusal of a feature as a Python dict repr with the DAG's JSON line around it.
# A line that does not parse as JSON is skipped, and its DAG then shows as "different".
NOT_BUILT_LINE = re.compile(r"'message': '([^']+)', 'reason': 'not_implemented'")
# Ids of runs and tasks differ every time and would make the same message look different.
GENERATED_ID = re.compile(r"/[0-9a-f]{8}-[0-9a-f-]{27}")
# Task lines of the report are indented to sit under the verdict column.
VERDICT_WIDTH = 9
TASK_INDENT = " " * 10


class Verdict(enum.StrEnum):
    SAME = "same"
    NOT_BUILT = "not built"
    DIFFERENT = "different"


class RunStates(TypedDict):
    state: str
    tasks: dict[str, str]  # "task_id[map_index]" -> state
    log: NotRequired[str]  # only when Airflow gave no answer


class CompiledDag(TypedDict):
    dag_id: str
    file: str
    graph: str
    version: str
    date: NotRequired[str]  # logical date of the run, set after compiling


class RunResult(TypedDict):
    dag_id: str
    file: str
    airflow: RunStates
    ostro: RunStates


def final(run: str, tasks: Iterable[tuple[str, str, str]]) -> RunStates:
    """The run state and the state of every task, with all that is not over named alike."""
    return {
        "state": run,
        "tasks": {
            f"{task}[{index}]": state if state in ENDED_STATES else "not ended"
            for task, index, state in tasks
        },
    }


def airflow_settings(home: Path, bundle: Path | str) -> dict[str, str]:
    return {
        "PYTHONPATH": f"{PYTHON_DIR}:{bundle}",
        "AIRFLOW_HOME": str(home),
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{home}/airflow.db",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
    }


def parse_not_built(lines: Iterable[str]) -> dict[str | None, str]:
    """DAG id -> why, for every log line in which the agent refused something that is not built."""
    unbuilt: dict[str | None, str] = {}
    for line in lines:
        if reason := NOT_BUILT_LINE.search(line):
            with contextlib.suppress(json.JSONDecodeError):
                unbuilt[json.loads(line).get("dag_id")] = GENERATED_ID.sub("/…", reason[1])
    return unbuilt


def read_not_built(agent_logs: Path) -> dict[str | None, str]:
    lines: list[str] = []
    for log in agent_logs.glob("*.log"):
        lines += log.read_text(errors="replace").splitlines()
    return parse_not_built(lines)


def decide_verdict(result: RunResult, unbuilt: Mapping[str | None, str]) -> Verdict:
    """A DAG that asked for something that is not built does not count as the same, even if it
    failed in Airflow too."""
    if result["dag_id"] in unbuilt:
        return Verdict.NOT_BUILT
    theirs, mine = result["airflow"], result["ostro"]
    if theirs["tasks"] == mine["tasks"] and theirs["state"] == mine["state"]:
        return Verdict.SAME
    return Verdict.DIFFERENT


def describe_result(
    result: RunResult, verdict: Verdict, unbuilt: Mapping[str | None, str]
) -> list[str]:
    """The lines to print for one DAG: the verdict, then each task on which the systems disagree."""
    theirs, mine = result["airflow"], result["ostro"]
    dag_id = result["dag_id"]
    verdict_line = f"{verdict.value:{VERDICT_WIDTH}} {dag_id} {theirs['state']} {mine['state']} "
    lines = [verdict_line + unbuilt.get(dag_id, "")]
    for task in sorted(theirs["tasks"].keys() | mine["tasks"].keys()):
        their_state, my_state = theirs["tasks"].get(task), mine["tasks"].get(task)
        if their_state != my_state:
            lines.append(f"{TASK_INDENT} {task} {their_state} {my_state}")
    return lines


def report(out: Path) -> None:
    unbuilt = read_not_built(out / "agent" / "logs")
    verdicts: Counter[str] = Counter()
    for result in json.loads((out / "runs.json").read_text(encoding="utf-8")):
        verdict = decide_verdict(result, unbuilt)
        verdicts[verdict.value] += 1
        print("\n".join(describe_result(result, verdict, unbuilt)))
    print(dict(verdicts))


def reference(bundle: str, template: Path, dag: CompiledDag) -> RunStates:
    """Runs one DAG in Airflow, in a copy of the migrated home so that runs do not meet."""
    with tempfile.TemporaryDirectory() as home:
        shutil.copytree(template, home, dirs_exist_ok=True)
        env = {**os.environ, **airflow_settings(Path(home), bundle)}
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
                command, env=env, capture_output=True, text=True, timeout=LONGEST_RUN, check=False
            )
        except subprocess.TimeoutExpired:
            with contextlib.closing(sqlite3.connect(f"{home}/airflow.db")) as db:
                return final("running", db.execute(STATES, [dag["dag_id"]]))
        try:
            answer: RunStates = json.loads(done.stdout)  # written by oracle.airflow_run
        except json.JSONDecodeError:
            return {
                "state": "no answer",
                "tasks": {},
                "log": done.stdout[-KEPT_STDOUT:] + done.stderr[-KEPT_STDERR:],
            }
        return answer


def copy_examples(work: Path) -> Path:
    bundle = work / "bundle"
    for name, directory in EXAMPLES.items():
        shutil.copytree(Path(airflow.__file__).parent / directory, bundle / name)
    return bundle


def compile_dags(bundle: Path, work: Path, out: Path) -> list[CompiledDag]:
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
    with (out / "refused.txt").open("w", encoding="utf-8") as refused:
        # Known gap: the exit code is not looked at, so a compiler crash reads
        # as "0 DAGs compile".
        compiled = subprocess.run(
            command,
            cwd=PYTHON_DIR,
            stdout=subprocess.PIPE,
            stderr=refused,
            text=True,
            check=False,
        )
    return [json.loads(line) for line in compiled.stdout.splitlines()]


def stagger_dates(dags: list[CompiledDag], now: datetime) -> None:
    for number, dag in enumerate(dags):
        # Some wait for or trigger others on their own date. In Airflow each is alone in its
        # database, so let them be alone with their date here.
        dag["date"] = (now - timedelta(minutes=number)).isoformat()


def prepare_airflow_home(work: Path, bundle: Path, out: Path) -> Path:
    """A migrated Airflow database that already knows the DAGs; each reference run copies it."""
    template = work / "airflow"
    template.mkdir()
    (template / "plugins").mkdir()
    (template / "plugins" / "examples.py").write_text(PLUGINS, encoding="utf-8")
    for module in (["airflow", "db", "migrate"], ["oracle.airflow_run", str(bundle)]):
        with (out / "airflow.log").open("a", encoding="utf-8") as log:
            subprocess.run(
                [sys.executable, "-m", *module],
                env={**os.environ, **airflow_settings(template, bundle)},
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=log,
            )
    return template


@contextlib.contextmanager
def running(
    command: list[str | Path], log_path: Path, env: dict[str, str] | None = None
) -> Iterator[subprocess.Popen[bytes]]:
    """Runs a process with its stderr in a log; on the way out it is stopped and waited for."""
    with log_path.open("w", encoding="utf-8") as log:
        process = subprocess.Popen(command, env=env, stderr=log)
        try:
            yield process
        finally:
            process.terminate()
            try:
                process.wait(STOP_GRACE)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


@contextlib.contextmanager
def ostro_processes(binaries: Path, bundle: Path, out: Path) -> Iterator[None]:
    agent_env = {
        **os.environ,
        "OSTRO_DAGS": str(bundle),
        "OSTRO_PYTHON": sys.executable,
        "OSTRO_CAPACITY": AGENT_CAPACITY,
        "OSTRO_AGENT_DIR": str(out / "agent"),
        "OSTRO_WORKER": "compare",
    }
    # Leaving the block stops the agent, then the server: the reverse of starting them.
    with (
        running([binaries / "ostro-server", "serve"], out / "server.log"),
        running([binaries / "ostro-agent"], out / "agent.log", agent_env),
    ):
        yield


def control(binaries: Path, *arguments: str) -> str:
    command: list[str | Path] = [binaries / "ostro-server", *arguments]
    done = subprocess.run(command, check=True, capture_output=True, text=True)
    output: str = done.stdout
    return output


def parse_status(state: str, rows: Iterable[str]) -> RunStates:
    """The rows are tab separated `task_id, region_index, state`. Rows of a loop that has not
    expanded yet are placeholders, not tasks."""
    split = [row.split("\t") for row in rows]
    return final(state, ((row[0], row[1], row[2]) for row in split if row[2] != "expanded"))


def run_ostro(binaries: Path, dag: CompiledDag) -> RunStates:
    control(binaries, "trigger", dag["dag_id"], "compare", "", dag["date"])
    deadline = time.monotonic() + LONGEST_RUN
    while True:
        state, *rows = control(binaries, "status", dag["dag_id"], "compare").splitlines()
        if state in ENDED_RUN_STATES or time.monotonic() > deadline:
            break
        time.sleep(POLL_INTERVAL)
    return parse_status(state, rows)


def put_dags(binaries: Path, dags: list[CompiledDag]) -> None:
    for dag in dags:
        # Only the runs that are triggered here.
        path = Path(dag["graph"])
        graph = json.loads(path.read_text(encoding="utf-8"))
        path.write_text(json.dumps({**graph, "schedule": None}), encoding="utf-8")
        control(binaries, "put-dag", str(path), dag["version"])


def run_both(
    binaries: Path, bundle: Path, template: Path, dags: list[CompiledDag]
) -> tuple[list[RunStates], list[RunStates]]:
    """Every DAG here and then every DAG in Airflow, each batch with its runs side by side."""
    with ThreadPoolExecutor(OSTRO_PARALLEL) as pool:
        here = list(pool.map(lambda dag: run_ostro(binaries, dag), dags))
    with ThreadPoolExecutor(AIRFLOW_PARALLEL) as pool:
        there = list(pool.map(lambda dag: reference(str(bundle), template, dag), dags))
    return here, there


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Compares the example DAGs in Airflow and here.")
    parser.add_argument("binaries", type=Path, help="directory with ostro-server and ostro-agent")
    parser.add_argument("out", type=Path, help="directory that gets the results")
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
    binaries, out = args.binaries.resolve(), args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="ostro-compare-"))
    try:
        bundle = copy_examples(work)
        now = datetime.now(UTC).replace(microsecond=0)
        dags = compile_dags(bundle, work, out)
        stagger_dates(dags, now)
        print(len(dags), "DAGs compile", flush=True)

        template = prepare_airflow_home(work, bundle, out)
        with ostro_processes(binaries, bundle, out):
            time.sleep(SERVER_STARTUP)
            put_dags(binaries, dags)
            here, there = run_both(binaries, bundle, template, dags)
        results: list[RunResult] = [
            {"dag_id": dag["dag_id"], "file": dag["file"], "airflow": theirs, "ostro": mine}
            for dag, theirs, mine in zip(dags, there, here, strict=True)
        ]
        (out / "runs.json").write_text(json.dumps(results, indent=1), encoding="utf-8")
        report(out)
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
