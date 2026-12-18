"""Turns DAG files into graphs that the control plane can run without Python."""

import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from importlib.metadata import version
from pathlib import Path

EXTRACT = Path(__file__).with_name("extract.py")
LONGEST_LOG = 4000


@dataclass
class Dag:
    dag_id: str
    version: str = ""
    graph: dict = field(default_factory=dict)
    problems: list = field(default_factory=list)
    warnings: list = field(default_factory=list)


@dataclass
class Result:
    file: str
    problems: list = field(default_factory=list)  # with any of these there is no DAG
    dags: list = field(default_factory=list)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def difference(one, other, path="graph"):
    """Where two graphs differ first."""
    if isinstance(one, dict) and isinstance(other, dict) and one.keys() == other.keys():
        return next(
            (found for key in one if (found := difference(one[key], other[key], f"{path}.{key}"))),
            None,
        )
    if isinstance(one, list) and isinstance(other, list) and len(one) == len(other):
        pairs = enumerate(zip(one, other, strict=True))
        return next(
            (found for i, pair in pairs if (found := difference(*pair, f"{path}[{i}]"))), None
        )
    return None if one == other else path


def start(request, env, directory):
    """Starts an import of the DAG file without network, without this process's environment and with a home directory of
    its own. It does run as the same user: what that user may read and write, the DAG file can."""
    directory.mkdir()
    command = [sys.executable, "-P", str(EXTRACT)]
    if sys.platform == "darwin":
        command = [
            "/usr/bin/sandbox-exec",
            "-p",
            "(version 1)(allow default)(deny network*)",
            *command,
        ]
    elif sys.platform != "linux":
        raise SystemExit(f"there is no sandbox for {sys.platform}")
    clean = {
        "PATH": os.defpath,
        "HOME": str(directory),
        "TMPDIR": str(directory),
        "AIRFLOW_HOME": str(directory / "airflow"),
        "LANG": "C.UTF-8",
        "TZ": "UTC",
        "PYTHONHASHSEED": "0",
        "PYTHONDONTWRITEBYTECODE": "1",
        # As on a worker, see `crates/agent/src/host.rs`.
        "PYTHONPATH": request["bundle"],
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:////nonexistent/airflow.db",
    }
    request = {**request, "answer": str(directory / "answer.json")}
    with open(directory / "log", "wb") as log, open(directory / "request.json", "w+") as stdin:
        json.dump(request, stdin)
        stdin.seek(0)
        return subprocess.Popen(
            command,
            stdin=stdin,
            stdout=log,
            stderr=log,
            env={**clean, **env},
            cwd=directory,
            start_new_session=True,
        )


def finish(process, directory, timeout):
    """The answer, or text that says what went wrong."""
    try:
        code = process.wait(timeout)
    except subprocess.TimeoutExpired:
        return f"the import takes longer than {timeout} s"
    finally:
        # Also what the DAG file may have started.
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except (
            ProcessLookupError,
            PermissionError,
        ):  # macOS says the latter about a group of zombies
            pass
        process.wait()
    if code:
        log = (directory / "log").read_text(errors="replace").strip()
        return f"the import ended with code {code}: {log[-LONGEST_LOG:]}"
    answer = directory / "answer.json"
    return (
        json.loads(answer.read_text()) if answer.exists() else "the import ended without an answer"
    )


def compile_file(bundle, file, now, *, group=None, variables=None, env=None, allow=(), timeout=60):
    """`now` is an input: only timetables written by users depend on it. `variables` are the Airflow Variables that the
    file reads while it is imported; None says that one does not exist."""
    result = Result(file)
    request = {
        "bundle": str(Path(bundle).resolve()),
        "file": file,
        "now": now.isoformat(),
        "group": group,
        "variables": variables or {},
    }
    root = Path(tempfile.mkdtemp(prefix="ostro-compile-")).resolve()
    try:
        answers = []
        # Twice, because a graph that changes from one import to the next is not what the workers will see. Not at the
        # same time: the two would read the clock in the same millisecond.
        for directory in (root / "first", root / "second"):
            answers.append(finish(start(request, env or {}, directory), directory, timeout))
            if isinstance(answers[-1], str):
                result.problems.append(answers[-1])
                return result
    finally:
        shutil.rmtree(root, ignore_errors=True)
    answer, again = answers
    if answer["undeclared"]:
        result.problems.append(
            "reads something while it is imported that is not declared as an input: "
            + ", ".join(answer["undeclared"])
        )
    result.problems += answer["errors"]
    if not result.problems and [dag["dag_id"] for dag in answer["dags"]] != [
        dag["dag_id"] for dag in again["dags"]
    ]:
        result.problems.append(
            "two imports gave different DAGs: something in the file is random or depends on the time"
        )
    if not result.problems and not answer["dags"]:
        result.problems.append(
            "no DAG found: Airflow sees those that are assigned to a name of the module or used as"
            " `with DAG(...)`"
        )
    if result.problems:
        return result
    for entry, other in zip(answer["dags"], again["dags"], strict=True):
        dag = Dag(entry["dag_id"])
        result.dags.append(dag)
        if "unsupported" in entry:
            dag.problems.append(f"not supported: {entry['unsupported']}")
            continue
        if place := difference(entry["graph"], other.get("graph")):
            dag.problems.append(
                f"two imports gave different values for {place}: it is random or depends on the time"
            )
        for gap in entry["gaps"]:
            if gap["name"] in allow:
                dag.warnings.append(gap["what"])
            else:
                dag.problems.append(
                    f"not supported: {gap['what']} (accept with --allow {gap['name']})"
                )
        dag.graph = entry["graph"]
        content = {
            "graph": dag.graph,
            "sources": answer["sources"],
            "sdk": version("apache-airflow-task-sdk"),
        }
        dag.version = hashlib.sha256(canonical(content).encode()).hexdigest()
    return result
