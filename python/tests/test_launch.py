"""The last resort of the agent: killing an attempt whose supervisor does not react."""

import contextlib
import gc
import importlib.util
import io
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import ModuleType
from unittest import mock

import psutil

# Seconds a test waits for the processes of the tree below. Only a failing test waits that long.
DEADLINE_SECONDS = 20
POLL_SECONDS = 0.02

# The process tree of one attempt, as a script that writes down the pids of two of its processes:
#   root: the supervisor, which ignores SIGTERM
#     task: in a process group of its own, as the SDK starts it
#       middle: forks `grandchild` and ends at once, so the grandchild outlives its parent
# The grandchild is no child of anything in the tree any more: only the task's group reaches it.
# `task` and `grandchild` both write their pid and sleep. `root` and `middle` write nothing.
TREE = """
import os, signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
if not os.fork():
    os.setpgid(0, 0)
    if not os.fork():
        if os.fork():
            os._exit(0)
    open(sys.argv[1], "a").write(f"{os.getpid()}\\n")
    time.sleep(60)
time.sleep(60)
"""


def load_launch() -> ModuleType:
    """`launch.py` is a script that the agent starts, not a package: it is loaded by its path."""
    path = Path(__file__).parents[2] / "crates/agent/python/launch.py"
    spec = importlib.util.spec_from_file_location("launch", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


launch = load_launch()


def count_open_descriptors() -> int:
    return len(list(Path("/dev/fd").iterdir()))


class Launch(unittest.TestCase):
    def test_kill_reaches_everything_an_attempt_started(self):
        with tempfile.TemporaryDirectory() as directory:
            pid_file = Path(directory) / "pids"
            root = subprocess.Popen([sys.executable, "-c", TREE, str(pid_file)])
            self.addCleanup(root.kill)
            deadline = time.monotonic() + DEADLINE_SECONDS
            while not pid_file.exists() or len(pid_file.read_text().splitlines()) < 2:
                self.assertLess(time.monotonic(), deadline)
                time.sleep(POLL_SECONDS)
            tree_processes = [psutil.Process(int(pid)) for pid in pid_file.read_text().splitlines()]
            launch.kill([root.pid])
            root.wait(5)
            while any(launch.alive(process) for process in tree_processes):
                self.assertLess(time.monotonic(), deadline, "a process of the attempt survived")
                time.sleep(POLL_SECONDS)

    def test_a_failed_start_ends_one_attempt_and_not_the_host(self):
        with tempfile.TemporaryDirectory() as directory:
            host = launch.Host(str(Path(directory) / "lock"), [])
            self.addCleanup(gc.unfreeze)
            descriptors_before = count_open_descriptors()
            run_order = launch.parse_order(
                b'{"seq": 3, "attempt": 7, "fresh": false, "env": {}, "task": {}}'
            )
            with (
                mock.patch.object(host, "can_fork", lambda: False),
                mock.patch.object(launch, "send_answer") as send_answer,
                mock.patch.object(os, "posix_spawn", side_effect=OSError("out of processes")),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                host.handle(run_order)
            send_answer.assert_called_once_with({"seq": 3})
            self.assertEqual(count_open_descriptors(), descriptors_before)

    @unittest.skipUnless(sys.platform == "linux", "tasks are only forked on Linux")
    def test_no_fork_after_a_preloaded_module_started_a_thread(self):
        with tempfile.TemporaryDirectory() as directory:
            host = launch.Host(str(Path(directory) / "lock"), [])
            self.addCleanup(gc.unfreeze)
            self.assertTrue(host.can_fork(), "the SDK itself starts no threads")
            release = threading.Event()
            thread = threading.Thread(target=release.wait)
            thread.start()
            # Cleanups run last in, first out: the thread is released before it is joined.
            self.addCleanup(thread.join)
            self.addCleanup(release.set)
            self.assertFalse(host.can_fork())


if __name__ == "__main__":
    unittest.main()
