"""Runs task attempts with the unmodified Airflow Task SDK. The SDK's own supervisor does the work;
its Execution API calls go to the agent, not to Airflow.

Without arguments: runs the one attempt described in JSON (`TaskSpec`) on stdin and exits with the
supervisor's exit code.

`launch.py LOCK [MODULE ...]` is the host that the agent keeps running. On Linux it imports the SDK
and the modules once and forks for every attempt, so a task does not pay for the imports; elsewhere,
or if a module started threads, every attempt starts a new interpreter.

The protocol with the agent (`crates/agent/src/host.rs`), described here and nowhere else:
- The agent writes one JSON order per line on stdin (`RunOrder`, `KillOrder`). Each carries `seq`,
  a number that no other order of the same host has.
- The host writes one JSON answer per line on stdout, and nothing else: it keeps a copy of the
  original stdout for its answers and points descriptor 1 at stderr before it imports anything.
- The first line is `ReadyAnswer`, once the host is set up. The agent takes anything else for a
  failed start.
- Then every order gets exactly one `EndAnswer` with its `seq`, so a late answer to a run order
  can never be taken for the answer to a kill order:
  - a run order when its supervisor was reaped, or at once if it could not be started. The answer
    does not wait for the task's other processes;
  - a kill order when none of the processes that it stopped is left.

When stdin ends, which it does when the agent dies, the host kills the supervisors it knows with all
their children and exits. It does the same before it ends on an order that it cannot read or any
other error. If this process is killed as well, the SDK's supervisors stop by themselves, because
nobody answers their heartbeats.

The host locks LOCK and passes the descriptor on: the supervisors and the processes they fork hold
it until they end, so the next agent can tell when they are gone.
Known gap: a process that a task starts with `subprocess` (the shell of a BashOperator, for
instance) closes inherited descriptors and does not hold LOCK. The SDK kills it with the task's
process group. One that has left the group (a session of its own, a daemon) outlives the attempt
and the lock: `crates/server/tests/orphans.rs` shows it.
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
# psutil's start times count from the boot time, which Linux gives in whole seconds.
BIRTH_SLACK_SECONDS = 1.0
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
    """`{"seq": 1, "attempt": 1, "fresh": false, "env": {}, "task": {...}}`: starts an attempt."""

    seq: int
    attempt: int
    fresh: bool  # wants a new interpreter for the task's own process
    env: dict[str, str]  # added to the supervisor's environment
    task: TaskSpec


class TaskProcess(TypedDict):
    """The task's own process, as the agent heard of it. Times are seconds since the epoch."""

    pid: int
    born_after: float
    born_before: float


@final
class KillOrder(TypedDict):
    """`{"seq": 2, "attempt": 1, "kill": [{"pid": 123, "born_after": 1.5, "born_before": 2.5}]}`:
    ends an attempt now, with these processes, the supervisors that the host started for it and
    all their children."""

    seq: int
    attempt: int
    kill: list[TaskProcess]  # what the agent knows of the attempt: nothing, or the task's process


Order = RunOrder | KillOrder


@final
class ReadyAnswer(TypedDict):
    """`{"ready": true}`."""

    ready: bool


@final
class EndAnswer(TypedDict):
    """`{"seq": 1}`: the order with this number is done."""

    seq: int


def parse_order(line: bytes) -> Order:
    """Reads one line of stdin. Nothing is checked here: a field that is missing or of the wrong
    kind raises where the host first reads it, which ends the host after it killed everything."""
    return cast("Order", json.loads(line))


# The original stdout, which only answers go to. `__main__` replaces it with a private copy.
answers_fd = STDOUT


def send_answer(answer: ReadyAnswer | EndAnswer) -> None:
    os.write(answers_fd, json.dumps(answer).encode() + b"\n")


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
        self.order_by_pid: dict[int, RunOrder] = {}  # pid of a supervisor -> the order it runs
        # Kill orders -> the processes they stopped. The answer waits until none is left.
        self.killed: dict[int, list[psutil.Process]] = {}
        self.wakeup_fds: tuple[int, int] | None = None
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
        try:
            self.serve()
        finally:
            kill(list(self.order_by_pid))

    def serve(self) -> None:
        """Returns when stdin ends."""
        wakeup_read, wakeup_write = self.wakeup_fds = os.pipe()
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

    def handle(self, order: Order) -> None:
        if "kill" in order:
            self.kill_attempt(order)
        else:
            self.start_attempt(order)

    def kill_attempt(self, order: KillOrder) -> None:
        own_supervisors = [
            pid for pid, run in self.order_by_pid.items() if run["attempt"] == order["attempt"]
        ]
        self.killed[order["seq"]] = kill(own_supervisors + owned(order["kill"]))

    def start_attempt(self, order: RunOrder) -> None:
        start_supervisor = self.fork if self.can_fork() else self.spawn
        if order["fresh"]:
            # The supervisor can still be a fork: only the task's own process matters.
            order["env"][NEW_INTERPRETER_VARIABLE] = "True"
        try:
            self.order_by_pid[start_supervisor(order)] = order
        except OSError:  # no memory or no process ids left: the other attempts go on
            traceback.print_exc()
            send_answer({"seq": order["seq"]})

    def fork(self, order: RunOrder) -> int:
        sys.stdout.flush()  # or the child would write it a second time
        if pid := os.fork():
            return pid
        code = 1
        try:
            signal.set_wakeup_fd(-1)
            signal.signal(signal.SIGCHLD, signal.SIG_DFL)
            # The child keeps only the lock and the standard descriptors of the host's own.
            for fd in [*(self.wakeup_fds or ()), answers_fd]:
                if fd > STDERR:
                    os.close(fd)
            devnull = os.open(os.devnull, os.O_RDONLY)
            os.dup2(devnull, STDIN)
            os.close(devnull)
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
        for pid in list(self.order_by_pid):
            exited_pid, _ = os.waitpid(pid, os.WNOHANG)
            if exited_pid:
                send_answer({"seq": self.order_by_pid.pop(pid)["seq"]})
        for seq, processes in list(self.killed.items()):
            if not any(alive(process) for process in processes):
                del self.killed[seq]
                send_answer({"seq": seq})


def alive(process: "psutil.Process") -> bool:
    """A zombie has ended: only its parent has not collected it yet."""
    # psutil takes tens of milliseconds to import. Off Linux the host preloads nothing, and one
    # that never has to kill should not wait for it before it is ready.
    import psutil  # noqa: PLC0415 - not before the first kill, as the comment above says

    with contextlib.suppress(psutil.Error):
        return process.is_running() and process.status() != psutil.STATUS_ZOMBIE
    return False


def owned(tasks: list[TaskProcess]) -> list[int]:
    """The pids that still belong to these processes. A process that started outside its window
    only got the pid after the task's process ended."""
    import psutil  # noqa: PLC0415 - as in `alive`

    pids = []
    for task in tasks:
        with contextlib.suppress(psutil.Error):
            born = psutil.Process(task["pid"]).create_time()
            low, high = task["born_after"] - BIRTH_SLACK_SECONDS, task["born_before"]
            if low <= born <= high + BIRTH_SLACK_SECONDS:
                pids.append(task["pid"])
    return pids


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
    # Modules to load ahead may be next to the DAG files. At the end of the path, where Airflow puts
    # the bundle of a task: a file there never replaces an installed module of the same name.
    bundles = json.loads(os.environ.get("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST", "[]"))
    sys.path.extend(bundle["kwargs"]["path"] for bundle in bundles)
    if len(sys.argv) > 1:
        # Before any import can print: stdout carries the answers and nothing else.
        answers_fd = os.dup(STDOUT)
        os.dup2(STDERR, STDOUT)
        Host(sys.argv[1], sys.argv[2:]).run()
    else:
        sys.exit(supervise(json.load(sys.stdin)))
