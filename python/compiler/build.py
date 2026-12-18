"""Turns DAG files into graphs that the control plane can run without Python."""

import contextlib
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from importlib import metadata
from pathlib import Path
from typing import TypeGuard

from .extract import Answer, ChildRequest, DagAnswer, DescribedDag, Gap, Graph, RefusedDag, Request

EXTRACT = Path(__file__).with_name("extract.py")
# Seconds that one import of a DAG file may take.
DEFAULT_TIMEOUT = 60
# Characters of the child's log that go into a message: the end, where a traceback is.
LONGEST_LOG = 4000
# Hash seeds of the two imports. Workers run with a random one, so a graph that depends on the
# order of a set must differ between the imports. Two fixed seeds keep the check repeatable; the
# order of a small set can still agree under both by chance.
FIRST_SEED = "0"
SECOND_SEED = "1"
# Airflow's rule for a key such as a dag_id (`KEY_REGEX` and `validate_key` in the Task SDK). A
# dag_id is also a file name in `__main__.publish`.
DAG_ID = re.compile(r"[\w.-]{1,250}")
NO_DAG_FOUND = (
    "no DAG found: Airflow sees those that are assigned to a name of the module or used as"
    " `with DAG(...)`"
)


@dataclass
class Dag:
    dag_id: str
    version: str = ""
    graph: Graph | None = None
    problems: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


@dataclass
class Result:
    file: str
    problems: list[str] = field(default_factory=list)  # with any of these there is no DAG
    dags: list[Dag] = field(default_factory=list)


class ImportFailedError(Exception):
    """The import gave no answer. The message says why."""


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def difference(one: object, other: object, path: str = "graph") -> str | None:
    """Where two graphs differ first."""
    if isinstance(one, dict) and isinstance(other, dict) and one.keys() == other.keys():
        for key in one:
            if found := difference(one[key], other[key], f"{path}.{key}"):
                return found
        return None
    if isinstance(one, list) and isinstance(other, list) and len(one) == len(other):
        for index, (left, right) in enumerate(zip(one, other, strict=True)):
            if found := difference(left, right, f"{path}[{index}]"):
                return found
        return None
    return None if one == other else path


def sandboxed_command() -> list[str]:
    """Runs `extract.py` without network. On Linux the child cuts itself off, see `isolate()`.

    What it stops: on macOS `sandbox-exec` denies every network operation, connections to Unix
    sockets included; on Linux a new network namespace has only a loopback of its own, which is
    down, so no connection by address leaves the process. Together with `clean_environment` and
    `start_import` the child gets no environment, home or working directory of this process.

    What it does not stop:
    - The child runs as the same user: it can read and write all that user's files, and can write
      its own answer (see `is_answer`).
    - On Linux, Unix sockets addressed by a path, such as `/var/run/docker.sock` or Postgres's
      socket: a network namespace only separates abstract ones.
    - Without a PID namespace (no platform here has one), a process that the DAG file starts in a
      new session (`setsid`) leaves the process group and outlives `kill_group`.
    - Reading the file system, and using CPU and memory until the timeout.
    Where that matters, run the compiler in a container or under a tool such as bwrap.
    """
    # -P keeps the directory of the script off sys.path.
    command = [sys.executable, "-P", str(EXTRACT)]
    if sys.platform == "darwin":
        profile = "(version 1)(allow default)(deny network*)"
        return ["/usr/bin/sandbox-exec", "-p", profile, *command]
    if sys.platform != "linux":
        raise SystemExit(f"there is no sandbox for {sys.platform}")
    return command


def clean_environment(directory: Path) -> dict[str, str]:
    """All that the child gets of an environment: nothing of the one of this process.

    The bundle is not on `PYTHONPATH`: that would put it ahead of the standard library before
    `isolate()`, so a bundle file named `json.py` would run before the sandbox is up. Airflow's
    `BundleDagBag` appends the bundle to `sys.path` when the DAG file is imported, after
    `isolate()`, so nothing of the bundle runs before it, and a bundle module never shadows one of
    the standard library or of the installed packages. The worker puts the bundle first instead,
    see `crates/agent/src/host.rs`.
    """
    return {
        "PATH": os.defpath,
        "HOME": str(directory),
        "TMPDIR": str(directory),
        "AIRFLOW_HOME": str(directory / "airflow"),
        "LANG": "C.UTF-8",
        "TZ": "UTC",
        "PYTHONDONTWRITEBYTECODE": "1",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:////nonexistent/airflow.db",
    }


def start_import(
    request: Request, env: Mapping[str, str], directory: Path, seed: str
) -> subprocess.Popen[bytes]:
    """Starts an import of the DAG file without network, without this process's environment and with
    a home directory of its own. It does run as the same user: what that user may read and write,
    the DAG file can."""
    directory.mkdir()
    command = sandboxed_command()
    child_request: ChildRequest = {**request, "answer": str(directory / "answer.json")}
    with (
        (directory / "log").open("wb") as log,
        (directory / "request.json").open("w+") as stdin,
    ):
        json.dump(child_request, stdin)
        stdin.seek(0)
        return subprocess.Popen(
            command,
            stdin=stdin,
            stdout=log,
            stderr=log,
            # The seed last: the inputs must not make the two imports alike.
            env={**clean_environment(directory), **env, "PYTHONHASHSEED": seed},
            cwd=directory,
            start_new_session=True,
        )


def kill_group(process: subprocess.Popen[bytes]) -> None:
    """Also what the DAG file may have started."""
    # macOS says PermissionError about a group of zombies.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(process.pid, signal.SIGKILL)
    process.wait()


def run_import(
    request: Request, env: Mapping[str, str], directory: Path, timeout: float, seed: str
) -> Answer:
    """What the child says about the DAG file. Raises `ImportFailedError` when it says nothing."""
    process = start_import(request, env, directory, seed)
    try:
        code = process.wait(timeout)
    except subprocess.TimeoutExpired as error:
        raise ImportFailedError(f"the import takes longer than {timeout} s") from error
    finally:
        kill_group(process)
    if code:
        log = (directory / "log").read_text(errors="replace").strip()
        raise ImportFailedError(f"the import ended with code {code}: {log[-LONGEST_LOG:]}")
    answer_file = directory / "answer.json"
    if not answer_file.exists():
        raise ImportFailedError("the import ended without an answer")
    try:
        answer = json.loads(answer_file.read_text())
    except ValueError:
        answer = None
    if not is_answer(answer):
        raise ImportFailedError("the import gave no valid answer")
    return answer


def is_strings(value: object) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def is_gap(gap: object) -> bool:
    return (
        isinstance(gap, dict)
        and gap.keys() == Gap.__required_keys__
        and all(isinstance(text, str) for text in gap.values())
    )


def is_dag_answer(entry: object) -> bool:
    if not isinstance(entry, dict):
        return False
    dag_id = entry.get("dag_id")
    if not isinstance(dag_id, str) or not DAG_ID.fullmatch(dag_id):
        return False
    if entry.keys() == RefusedDag.__required_keys__:
        return isinstance(entry["unsupported"], str)
    return (
        entry.keys() == DescribedDag.__required_keys__
        and isinstance(entry["graph"], dict)
        and isinstance(entry["gaps"], list)
        and all(is_gap(gap) for gap in entry["gaps"])
    )


def is_answer(answer: object) -> TypeGuard[Answer]:
    """Whether the answer has the shape of `Answer`, so that a DAG file that writes the answer file
    itself and exits gets a problem instead of breaking the whole batch, and cannot leave out the
    undeclared inputs or the gaps.

    This is not a proof that `extract.py` wrote it: the child runs the DAG file as the same user,
    so a DAG file can still write a well-formed answer of its own, with any graph and no gaps, and
    exit. The graph itself is checked no further than being an object: the control plane checks it
    when the DAG is published.
    """
    if not isinstance(answer, dict) or answer.keys() != Answer.__required_keys__:
        return False
    sources = answer["sources"]
    return (
        is_strings(answer["errors"])
        and is_strings(answer["undeclared"])
        and isinstance(answer["dags"], list)
        and all(is_dag_answer(entry) for entry in answer["dags"])
        and isinstance(sources, dict)
        and is_strings([*sources.keys(), *sources.values()])
    )


def dag_ids(answer: Answer) -> list[str]:
    return [dag["dag_id"] for dag in answer["dags"]]


def check_answers(first: Answer, second: Answer) -> list[str]:
    """What is wrong with the imports as a whole, before any DAG is looked at. Empty if all is
    well."""
    problems: list[str] = []
    if first["undeclared"]:
        problems.append(
            "reads something while it is imported that is not declared as an input: "
            + ", ".join(first["undeclared"])
        )
    problems += first["errors"]
    if problems:
        return problems
    if dag_ids(first) != dag_ids(second):
        return [
            "two imports gave different DAGs: something in the file is random or depends on the"
            " time"
        ]
    if not first["dags"]:
        return [NO_DAG_FOUND]
    return []


def build_dag(
    entry: DagAnswer, other: DagAnswer, sources: Mapping[str, str], allow: Sequence[str]
) -> Dag:
    """The DAG of the first import, checked against the second one."""
    if "unsupported" in entry:
        return Dag(entry["dag_id"], problems=[f"not supported: {entry['unsupported']}"])
    problems: list[str] = []
    warnings: list[str] = []
    if place := difference(entry["graph"], other.get("graph")):
        problems.append(
            f"two imports gave different values for {place}: it is random or depends on the time"
        )
    for gap in entry["gaps"]:
        if gap["name"] in allow:
            warnings.append(gap["what"])
        else:
            problems.append(f"not supported: {gap['what']} (accept with --allow {gap['name']})")
    content = {
        "graph": entry["graph"],
        "sources": sources,
        "sdk": metadata.version("apache-airflow-task-sdk"),
    }
    return Dag(
        entry["dag_id"],
        version=hashlib.sha256(canonical(content).encode()).hexdigest(),
        graph=entry["graph"],
        problems=problems,
        warnings=warnings,
    )


def compile_file(  # noqa: PLR0913 - the options are the command line's, one to one
    bundle: Path,
    file: str,
    now: datetime,
    *,
    group: str | None = None,
    variables: Mapping[str, str | None] | None = None,
    env: Mapping[str, str] | None = None,
    allow: Sequence[str] = (),
    timeout: float = DEFAULT_TIMEOUT,
) -> Result:
    """`now` is an input: only timetables written by users depend on it. `variables` are the Airflow
    Variables that the file reads while it is imported; None says that one does not exist."""
    request: Request = {
        "bundle": str(bundle.resolve()),
        "file": file,
        "now": now.isoformat(),
        "group": group,
        "variables": dict(variables or {}),
    }
    root = Path(tempfile.mkdtemp(prefix="ostro-compile-")).resolve()
    try:
        # Twice, because a graph that changes from one import to the next is not what the workers
        # will see. Not at the same time: the two would read the clock in the same millisecond.
        first = run_import(request, env or {}, root / "first", timeout, FIRST_SEED)
        second = run_import(request, env or {}, root / "second", timeout, SECOND_SEED)
    except ImportFailedError as failure:
        return Result(file, problems=[str(failure)])
    finally:
        shutil.rmtree(root, ignore_errors=True)
    problems = check_answers(first, second)
    if problems:
        return Result(file, problems=problems)
    dags = [
        build_dag(entry, other, first["sources"], allow)
        for entry, other in zip(first["dags"], second["dags"], strict=True)
    ]
    return Result(file, dags=dags)
