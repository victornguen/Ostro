"""Runs task attempts with the unmodified Airflow Task SDK. The SDK's own supervisor does the work;
its Execution API calls go to the agent, not to Airflow.

Without arguments: runs the one attempt described in JSON (`TaskSpec`) on stdin and exits with the
supervisor's exit code.

`launch.py LOCK [MODULE ...]` is the host that the agent keeps running. On Linux it imports the SDK
and the modules once and forks for every attempt, so a task does not pay for the imports; elsewhere,
or if a module started threads, every attempt starts a new interpreter. It reads one JSON order per
line on stdin (`RunOrder`, `KillOrder`) and writes one JSON line per answer on stdout
(`ReadyAnswer`, `EndAnswer`).

`ReadyAnswer` comes once, when the host is set up. `EndAnswer` comes when an attempt has ended:
- the attempt's supervisor was reaped. The answer does not wait for the task's other processes;
- or, after a kill order, none of the processes that it stopped is left;
- or the attempt could not be started.
Known gap: an `EndAnswer` says only "the attempt", not which order it answers. A late answer to a
run order can be taken for the answer to a kill order.

When stdin ends, which it does when the agent dies, the host kills the supervisors it knows with all
their children and exits. If this process is killed as well, the SDK's supervisors stop by
themselves, because nobody answers their heartbeats.
Known gap: an order that cannot be read raises out of `Host.run` before that kill. The host ends,
and the supervisors it started keep running.

The host locks LOCK and passes the descriptor on: the supervisors and the processes they fork hold
it until they end, so the next agent can tell when they are gone.
Known gap: a process that a task starts with `subprocess` (the shell of a BashOperator, for
instance) closes inherited descriptors. It does not hold LOCK and can outlive it.
"""

import contextlib
import fcntl
import gc
import importlib
import json
import os
import select
import signal
import sys
import traceback
from typing import TYPE_CHECKING, Any, TypedDict, cast, final
from uuid import UUID

if TYPE_CHECKING:
    import psutil

# The last one parses the DAG file. The SDK only imports it in the task's process, where it costs
# 120 ms.
SDK_MODULES = [
    "airflow.sdk.execution_time.supervisor",
    "airflow.sdk.execution_time.task_runner",
    "airflow.dag_processing.dagbag",
]

STDIN = 0
STDOUT = 1
STDERR = 2

# Makes the SDK start the task's own process in a new interpreter, not as a fork.
NEW_INTERPRETER_VARIABLE = "AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER"

# Seconds between two looks at the processes of a killed attempt. Only the supervisor is a child of
# this process, so the end of the others sends it no SIGCHLD.
KILLED_POLL_SECONDS = 0.02
# Every signal writes one byte to the wake-up pipe. A page takes whatever has piled up.
WAKEUP_READ_SIZE = 4096
# A pipe holds up to 64 KiB on Linux: one read takes everything that is waiting on stdin.
STDIN_READ_SIZE = 1 << 16


class TaskInstanceSpec(TypedDict):
    """The task instance, as the SDK's `TaskInstance` model takes it. The ids are UUID strings."""

    id: str
    task_id: str
    dag_id: str
    run_id: str
    try_number: int
    map_index: int
    dag_version_id: str


class TaskSpec(TypedDict):
    """What the supervisor needs for one attempt. The agent writes it in `Process::phase`."""

    ti: TaskInstanceSpec
    bundle: str  # name of the DAG bundle
    file: str  # path of the DAG file inside the bundle
    token: str
    server: str  # URL of the Execution API: the agent's facade
    log: str  # path of the attempt's log file


@final
class RunOrder(TypedDict):
    """`{"attempt": 1, "fresh": false, "env": {}, "task": {...}}`: starts an attempt."""

    attempt: int
    fresh: bool  # wants a new interpreter for the task's own process
    env: dict[str, str]  # added to the supervisor's environment
    task: TaskSpec


@final
class KillOrder(TypedDict):
    """`{"attempt": 1, "kill": [123]}`: ends an attempt now, with these processes, the supervisors
    that the host started for it and all their children."""

    attempt: int
    kill: list[int]  # pids the agent knows of the attempt: none, or the task's process


Order = RunOrder | KillOrder


@final
class ReadyAnswer(TypedDict):
    """`{"ready": true}`."""

    ready: bool


@final
class EndAnswer(TypedDict):
    """`{"attempt": 1}`."""

    attempt: int


def parse_order(line: bytes) -> Order:
    """Reads one line of stdin. Nothing is checked here: a field that is missing or of the wrong
    kind raises where the host first reads it, as it always did.
    Known gap: that can be far from the line, and in the host's loop it ends the host."""
    return cast("Order", json.loads(line))


def send_answer(answer: ReadyAnswer | EndAnswer) -> None:
    os.write(STDOUT, json.dumps(answer).encode() + b"\n")


def supervise(task: TaskSpec) -> int:
    # The host must not import the SDK before it holds LOCK, and not at all where it does not fork.
    from airflow.sdk.api.datamodels._generated import BundleInfo, TaskInstance  # noqa: PLC0415
    from airflow.sdk.execution_time.supervisor import supervise_task  # noqa: PLC0415

    ti = task["ti"]
    fields: dict[str, Any] = {
        **ti,
        "id": UUID(ti["id"]),
        "dag_version_id": UUID(ti["dag_version_id"]),
    }
    return supervise_task(
        ti=TaskInstance(**fields),
        # The SDK annotates the executors' BundleInfo, which has the same fields.
        bundle_info=BundleInfo(name=task["bundle"]),  # type: ignore[arg-type]
        dag_rel_path=task["file"],
        token=task["token"],
        server=task["server"],
        log_path=task["log"],
    )


class Host:
    """The warm process of one agent: starts attempts, reaps their supervisors, kills on order."""

    def __init__(self, lock_path: str, modules: list[str]) -> None:
        self.lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(self.lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.set_inheritable(self.lock_fd, True)
        self.attempt_by_pid: dict[int, int] = {}  # pid of a supervisor -> its attempt
        # Attempts that a kill order ended -> their processes. The answer waits until none is left.
        self.killed: dict[int, list[psutil.Process]] = {}
        if sys.platform == "linux":  # elsewhere system libraries do not survive a fork
            for name in SDK_MODULES + modules:
                importlib.import_module(name)
            gc.collect()
            gc.freeze()  # keeps the collector from copying the shared memory

    def can_fork(self) -> bool:
        """A lock that another thread holds at the time of the fork would stay locked forever in
        the child."""
        # Only the number of threads matters, so a `Path` would add nothing.
        return sys.platform == "linux" and len(os.listdir("/proc/self/task")) == 1  # noqa: PTH208

    def run(self) -> None:
        wakeup_read, wakeup_write = os.pipe()
        os.set_blocking(wakeup_read, False)
        os.set_blocking(wakeup_write, False)
        signal.set_wakeup_fd(wakeup_write)
        # The handler does nothing: it makes Python write the signal to the wake-up pipe, which
        # wakes `select` when a supervisor ends.
        signal.signal(signal.SIGCHLD, lambda *_: None)
        if sys.platform == "linux" and not self.can_fork():
            print(
                "a preloaded module started threads: every task gets a fresh interpreter",
                file=sys.stderr,
            )
        send_answer({"ready": True})
        partial_line = b""
        while True:
            poll_timeout = KILLED_POLL_SECONDS if self.killed else None
            readable, _, _ = select.select([STDIN, wakeup_read], [], [], poll_timeout)
            if wakeup_read in readable:
                os.read(wakeup_read, WAKEUP_READ_SIZE)
            self.reap()
            if STDIN in readable:
                chunk = os.read(STDIN, STDIN_READ_SIZE)
                if not chunk:
                    break
                *lines, partial_line = (partial_line + chunk).split(b"\n")
                for line in lines:
                    self.handle(parse_order(line))
        kill(list(self.attempt_by_pid))

    def handle(self, order: Order) -> None:
        if "kill" in order:
            self.kill_attempt(order)
        else:
            self.start_attempt(order)

    def kill_attempt(self, order: KillOrder) -> None:
        own_supervisors = [
            pid for pid, attempt in self.attempt_by_pid.items() if attempt == order["attempt"]
        ]
        self.killed[order["attempt"]] = kill(own_supervisors + order["kill"])

    def start_attempt(self, order: RunOrder) -> None:
        start_supervisor = self.fork if self.can_fork() else self.spawn
        if order["fresh"]:
            # The supervisor can still be a fork: only the task's own process matters.
            order["env"][NEW_INTERPRETER_VARIABLE] = "True"
        try:
            self.attempt_by_pid[start_supervisor(order)] = order["attempt"]
        except OSError:  # no memory or no process ids left: the other attempts go on
            traceback.print_exc()
            send_answer({"attempt": order["attempt"]})

    def fork(self, order: RunOrder) -> int:
        if pid := os.fork():
            return pid
        code = 1
        try:
            signal.set_wakeup_fd(-1)
            signal.signal(signal.SIGCHLD, signal.SIG_DFL)
            os.dup2(os.open(os.devnull, os.O_RDONLY), STDIN)
            os.dup2(STDERR, STDOUT)
            os.environ.update(order["env"])
            code = supervise(order["task"])
        except BaseException:  # noqa: BLE001 - the child ends in `os._exit` whatever happens
            traceback.print_exc()
        finally:
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(code)

    def spawn(self, order: RunOrder) -> int:
        # The child reads its task from stdin; this process writes it after the start.
        child_stdin, task_writer = os.pipe()
        with contextlib.suppress(BrokenPipeError), os.fdopen(task_writer, "w") as task_pipe:
            try:
                pid = os.posix_spawn(
                    sys.executable,
                    # -P keeps the directory of this file off sys.path, so nothing next to it can
                    # shadow a module.
                    [sys.executable, "-P", __file__],
                    {**os.environ, **order["env"]},
                    file_actions=[
                        (os.POSIX_SPAWN_DUP2, child_stdin, STDIN),
                        (os.POSIX_SPAWN_DUP2, STDERR, STDOUT),
                    ],
                )
            finally:
                os.close(child_stdin)
            json.dump(order["task"], task_pipe)
        return pid

    def reap(self) -> None:
        for pid in list(self.attempt_by_pid):
            exited_pid, _ = os.waitpid(pid, os.WNOHANG)
            if exited_pid:
                attempt = self.attempt_by_pid.pop(pid)
                if attempt not in self.killed:
                    send_answer({"attempt": attempt})
        for attempt, processes in list(self.killed.items()):
            if not any(alive(process) for process in processes):
                del self.killed[attempt]
                send_answer({"attempt": attempt})


def alive(process: "psutil.Process") -> bool:
    """A zombie has ended: only its parent has not collected it yet."""
    # psutil takes tens of milliseconds to import. Off Linux the host preloads nothing, and one
    # that never has to kill should not wait for it before it is ready.
    import psutil  # noqa: PLC0415 - not before the first kill, as the comment above says

    with contextlib.suppress(psutil.Error):
        return process.is_running() and process.status() != psutil.STATUS_ZOMBIE
    return False


def kill(roots: list[int]) -> list["psutil.Process"]:
    """Stops all processes before it kills them, so none can start another one that gets
    overlooked. Returns the processes it found."""
    import psutil  # noqa: PLC0415 - as in `alive`

    stopped: dict[int, psutil.Process] = {}
    while True:
        tree: dict[int, psutil.Process] = {}
        for root in roots:
            with contextlib.suppress(psutil.Error):
                top = psutil.Process(root)
                for process in [top, *top.children(recursive=True)]:
                    tree[process.pid] = process
        unseen = [process for pid, process in tree.items() if pid not in stopped]
        if not unseen:
            break
        for process in unseen:
            stopped[process.pid] = process
            with contextlib.suppress(psutil.Error):
                process.suspend()
    for pid, process in stopped.items():
        with contextlib.suppress(OSError):
            if os.getpgid(pid) == pid:  # also reaches children whose parent has ended already
                os.killpg(pid, signal.SIGKILL)
        with contextlib.suppress(psutil.Error):
            process.kill()
    return list(stopped.values())


if __name__ == "__main__":
    if len(sys.argv) > 1:
        Host(sys.argv[1], sys.argv[2:]).run()
    else:
        sys.exit(supervise(json.load(sys.stdin)))
