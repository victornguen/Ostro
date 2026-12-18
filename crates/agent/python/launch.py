"""Runs task attempts with the unmodified Airflow Task SDK. The SDK's own supervisor does the work; its Execution API
calls go to the agent, not to Airflow.

Without arguments: runs the one attempt described in JSON on stdin.

`launch.py LOCK [MODULE ...]` serves the agent. It imports the modules once and forks for every attempt, so a task does
not pay for the imports. It reads JSON lines from stdin:
    {"attempt": 1, "fresh": false, "env": {}, "task": {}}    run an attempt; `fresh` wants a new interpreter
    {"attempt": 1, "kill": [123]}                            end it now, with these processes and all their children
and writes {"ready": true} once and {"attempt": 1} whenever all processes of an attempt are gone.

Nothing outlives the agent: stdin ends when it dies, and then everything is killed. If this process is killed as well,
the SDK's supervisors stop by themselves, because nobody answers their heartbeats. Every process holds LOCK until it
ends, so the next agent knows when all are gone.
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
from uuid import UUID

# The last one parses the DAG file. The SDK only imports it in the task's process, where it costs 120 ms.
SDK = [
    "airflow.sdk.execution_time.supervisor",
    "airflow.sdk.execution_time.task_runner",
    "airflow.dag_processing.dagbag",
]


def supervise(task):
    from airflow.sdk.api.datamodels._generated import BundleInfo, TaskInstance
    from airflow.sdk.execution_time.supervisor import supervise_task

    ti = task["ti"]
    return supervise_task(
        ti=TaskInstance(
            **{**ti, "id": UUID(ti["id"]), "dag_version_id": UUID(ti["dag_version_id"])}
        ),
        bundle_info=BundleInfo(name=task["bundle"]),
        dag_rel_path=task["file"],
        token=task["token"],
        server=task["server"],
        log_path=task["log"],
    )


class Host:
    def __init__(self, lock, modules):
        self.lock = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.set_inheritable(self.lock, True)
        self.supervisors = {}  # pid -> attempt
        self.dying = {}  # attempt -> processes
        if sys.platform == "linux":  # elsewhere system libraries do not survive a fork
            for name in SDK + modules:
                importlib.import_module(name)
            gc.collect()
            gc.freeze()  # keeps the collector from copying the shared memory

    def can_fork(self):
        """A lock that another thread holds at the time of the fork would stay locked forever in the child."""
        return sys.platform == "linux" and len(os.listdir("/proc/self/task")) == 1

    def run(self):
        wake, woken = os.pipe()
        os.set_blocking(wake, False)
        os.set_blocking(woken, False)
        signal.set_wakeup_fd(woken)
        signal.signal(signal.SIGCHLD, lambda *_: None)
        if sys.platform == "linux" and not self.can_fork():
            print(
                "a preloaded module started threads: every task gets a fresh interpreter",
                file=sys.stderr,
            )
        say({"ready": True})
        rest = b""
        while True:
            ready, _, _ = select.select([0, wake], [], [], 0.02 if self.dying else None)
            if wake in ready:
                os.read(wake, 4096)
            self.reap()
            if 0 in ready:
                chunk = os.read(0, 1 << 16)
                if not chunk:
                    break
                *lines, rest = (rest + chunk).split(b"\n")
                for line in lines:
                    self.obey(json.loads(line))
        kill(list(self.supervisors))

    def obey(self, order):
        if "kill" in order:
            own = [pid for pid, attempt in self.supervisors.items() if attempt == order["attempt"]]
            self.dying[order["attempt"]] = kill(own + order["kill"])
        else:
            start = self.fork if self.can_fork() else self.spawn
            if order["fresh"]:
                # The supervisor can still be a fork: only the task's own process matters.
                order["env"]["AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER"] = "True"
            try:
                self.supervisors[start(order)] = order["attempt"]
            except OSError:  # no memory or no process ids left: the other attempts go on
                traceback.print_exc()
                say({"attempt": order["attempt"]})

    def fork(self, order):
        if pid := os.fork():
            return pid
        code = 1
        try:
            signal.set_wakeup_fd(-1)
            signal.signal(signal.SIGCHLD, signal.SIG_DFL)
            os.dup2(os.open(os.devnull, os.O_RDONLY), 0)
            os.dup2(2, 1)
            os.environ.update(order["env"])
            code = supervise(order["task"])
        except BaseException:
            traceback.print_exc()
        finally:
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(code)

    def spawn(self, order):
        ours, theirs = os.pipe()
        with contextlib.suppress(BrokenPipeError), open(theirs, "w") as stdin:
            try:
                pid = os.posix_spawn(
                    sys.executable,
                    [sys.executable, "-P", __file__],
                    {**os.environ, **order["env"]},
                    file_actions=[(os.POSIX_SPAWN_DUP2, ours, 0), (os.POSIX_SPAWN_DUP2, 2, 1)],
                )
            finally:
                os.close(ours)
            json.dump(order["task"], stdin)
        return pid

    def reap(self):
        for pid in list(self.supervisors):
            if os.waitpid(pid, os.WNOHANG)[0]:
                attempt = self.supervisors.pop(pid)
                if attempt not in self.dying:
                    say({"attempt": attempt})
        for attempt, processes in list(self.dying.items()):
            if not any(alive(process) for process in processes):
                del self.dying[attempt]
                say({"attempt": attempt})


def say(message):
    os.write(1, json.dumps(message).encode() + b"\n")


def alive(process):
    import psutil

    with contextlib.suppress(psutil.Error):
        return process.is_running() and process.status() != psutil.STATUS_ZOMBIE
    return False


def kill(roots):
    """Stops all processes before it kills them, so none can start another one that gets overlooked."""
    import psutil

    stopped = {}
    while True:
        found = {}
        for root in roots:
            with contextlib.suppress(psutil.Error):
                process = psutil.Process(root)
                found.update(
                    {child.pid: child for child in [process, *process.children(recursive=True)]}
                )
        new = [process for pid, process in found.items() if pid not in stopped]
        if not new:
            break
        for process in new:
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
