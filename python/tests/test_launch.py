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
from unittest import mock

SPEC = importlib.util.spec_from_file_location(
    "launch", Path(__file__).parents[2] / "crates/agent/python/launch.py"
)
launch = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(launch)

# A supervisor that ignores SIGTERM, its task in a group of its own, and a child of the task that outlives its parent.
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


class Launch(unittest.TestCase):
    def test_kill_reaches_everything_an_attempt_started(self):
        import psutil

        with tempfile.TemporaryDirectory() as directory:
            pids = Path(directory) / "pids"
            supervisor = subprocess.Popen([sys.executable, "-c", TREE, str(pids)])
            self.addCleanup(supervisor.kill)
            deadline = time.monotonic() + 20
            while not pids.exists() or len(pids.read_text().splitlines()) < 2:
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.02)
            others = [psutil.Process(int(pid)) for pid in pids.read_text().splitlines()]
            launch.kill([supervisor.pid])
            supervisor.wait(5)
            while any(launch.alive(process) for process in others):
                self.assertLess(time.monotonic(), deadline, "a process of the attempt survived")
                time.sleep(0.02)

    def test_a_failed_start_ends_one_attempt_and_not_the_host(self):
        with tempfile.TemporaryDirectory() as directory:
            host = launch.Host(str(Path(directory) / "lock"), [])
            self.addCleanup(gc.unfreeze)
            before = len(os.listdir("/dev/fd"))
            with (
                mock.patch.object(host, "can_fork", lambda: False),
                mock.patch.object(launch, "say") as say,
                mock.patch.object(os, "posix_spawn", side_effect=OSError("out of processes")),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                host.obey({"attempt": 7, "fresh": False, "env": {}, "task": {}})
            say.assert_called_once_with({"attempt": 7})
            self.assertEqual(len(os.listdir("/dev/fd")), before)

    @unittest.skipUnless(sys.platform == "linux", "tasks are only forked on Linux")
    def test_no_fork_after_a_preloaded_module_started_a_thread(self):
        with tempfile.TemporaryDirectory() as directory:
            host = launch.Host(str(Path(directory) / "lock"), [])
            self.addCleanup(gc.unfreeze)
            self.assertTrue(host.can_fork(), "the SDK itself starts no threads")
            release = threading.Event()
            thread = threading.Thread(target=release.wait)
            thread.start()
            self.assertFalse(host.can_fork())
            release.set()
            thread.join()


if __name__ == "__main__":
    unittest.main()
