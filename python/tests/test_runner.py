"""The runner, started for real, with the test playing the agent on its Unix socket."""

import contextlib
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

import ostro
from ostro import compile_flow, flow
from ostro.runtime import Context

from tests.flows import runner_tasks

PYTHON = Path(__file__).resolve().parent.parent


@flow(namespace="tests")
def triple_flow() -> None:
    runner_tasks.triple(1)


MODULE = "tests.flows.runner_tasks"
WAIT = 20.0


def entrypoint(name: str) -> str:
    return f"{MODULE}:{name}"


class Line:
    """One connection of the agent's socket, read and written as JSON lines."""

    def __init__(self, sock: socket.socket) -> None:
        sock.settimeout(WAIT)
        self.sock = sock
        self.read = sock.makefile("rb")

    def say(self, message):
        self.sock.sendall(json.dumps(message).encode() + b"\n")

    def hear(self):
        line = self.read.readline()
        if not line:
            raise AssertionError("the connection closed")
        return json.loads(line)

    def closed(self) -> bool:
        """Whether the other side closes without saying more."""
        return self.read.readline() == b""

    def quiet(self, seconds: float) -> bool:
        """Whether the other side neither says anything nor closes for `seconds`."""
        self.sock.settimeout(seconds)
        try:
            self.read.readline()
        except TimeoutError:
            return True
        finally:
            self.sock.settimeout(WAIT)
        return False

    def close(self) -> None:
        self.read.close()
        self.sock.close()


class Attempt:
    def __init__(self, id, pid, task, leads, first):
        self.id, self.pid, self.task, self.leads, self.first = id, pid, task, leads, first


class Agent:
    """Listens where the agent would, and starts the real runner host as the agent does."""

    def __init__(self, test: unittest.TestCase, *modules: str) -> None:
        # A short directory: a socket path is limited to about 104 bytes.
        self.directory = Path(tempfile.mkdtemp(prefix="ostro-", dir="/tmp"))
        test.addCleanup(shutil.rmtree, self.directory, True)
        path = self.directory / "sock"
        self.listener = socket.socket(socket.AF_UNIX)
        self.listener.bind(str(path))
        self.listener.listen()
        self.listener.settimeout(WAIT)
        test.addCleanup(self.listener.close)
        self.output = (self.directory / "output").open("wb")
        test.addCleanup(self.output.close)
        self.process = subprocess.Popen(
            [sys.executable, "-m", "ostro.runner", *modules],
            cwd=PYTHON,
            env={**os.environ, "OSTRO_RUNNER_SOCKET": str(path)},
            stdin=subprocess.DEVNULL,
            stdout=self.output,
            stderr=self.output,
        )
        self.pids: list[int] = []
        self.gone: set[int] = set()  # reported `exited`: the pid may be another process's now
        self.lines: list[Line] = []
        test.addCleanup(self.kill)
        self.host = self.accept()
        self.first = self.host.hear()
        self.pending: list[dict] = []

    def accept(self) -> Line:
        sock, _ = self.listener.accept()
        self.lines.append(Line(sock))
        return self.lines[-1]

    def kill(self) -> None:
        # The host's children, including any whose `forked` the test never read: each leads a group.
        table = subprocess.run(
            ["ps", "-A", "-o", "pid=,ppid="], capture_output=True, text=True, check=True
        ).stdout
        rows = [line.split() for line in table.splitlines()]
        children = [int(pid) for pid, ppid in rows if int(ppid) == self.process.pid]
        for pid in {*children, *self.pids} - self.gone:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(pid, signal.SIGKILL)
        self.process.kill()
        self.process.wait(WAIT)
        for line in self.lines:
            line.close()

    def from_host(self, kind: str) -> dict:
        """The next host message of this kind; others are kept for later."""
        for index, message in enumerate(self.pending):
            if kind in message:
                return self.pending.pop(index)[kind]
        while True:
            message = self.hear_host()
            if kind in message:
                return message[kind]
            self.pending.append(message)

    def hear_host(self) -> dict:
        message = self.host.hear()
        if "exited" in message:
            self.gone.add(message["exited"]["pid"])
        return message

    def forked(self, id: str) -> tuple[int, bool]:
        """The pid of the process forked for `id`, and whether it led its group by then."""
        forked = self.from_host("forked")
        assert forked["id"] == id, forked
        pid = forked["pid"]
        self.pids.append(pid)
        try:
            leads = os.getpgid(pid) == pid
        except ProcessLookupError:
            leads = False
        return pid, leads

    def connected(self, id: str, pid: int, leads: bool) -> Attempt:
        task = self.accept()
        hello = task.hear()
        assert hello == {"hello": {"id": id}}, hello
        return Attempt(id, pid, task, leads, task.hear())

    def fork(self, name: str) -> Attempt:
        """A task process for the task `name` that said hello and then ready or broken."""
        return self.fork_at(entrypoint(name))

    def fork_at(self, target: str) -> Attempt:
        id = secrets.token_hex(16)
        self.host.say({"fork": {"id": id, "entrypoint": target}})
        return self.connected(id, *self.forked(id))

    def begin(self, process: Attempt, inputs=(), **start) -> None:
        assert process.first == {"ready": {}}, process.first
        start = {
            "inputs": list(inputs),
            "params": {},
            "partition": None,
            "attempt": 1,
            "idempotency_key": "f/run/t",
        } | start
        process.task.say({"start": start})

    def start(self, process: Attempt, inputs=(), **start) -> dict:
        self.begin(process, inputs, **start)
        return process.task.hear()

    def run(self, name: str, inputs=(), **start) -> dict:
        process = self.fork(name)
        try:
            return self.start(process, inputs, **start)
        finally:
            process.task.close()

    def exited(self, pid: int) -> int:
        """The status the host reports for `pid`."""
        kept = []
        try:
            while True:
                exited = self.from_host("exited")
                if exited["pid"] == pid:
                    return exited["status"]
                kept.append({"exited": exited})
        finally:
            self.pending.extend(kept)


def value(name: str, data) -> dict:
    return {"name": name, "value": data}


def returned(data) -> dict:
    return {"result": {"outputs": [{"name": "return", "value": data}]}}


def returned_nothing() -> dict:
    return {"result": {"outputs": []}}


def failure(answer: dict) -> tuple[bool, str]:
    assert "failure" in answer, answer
    return answer["failure"]["retry"], answer["failure"]["reason"]


def alive(pid: int) -> bool:
    state = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False
    ).stdout.strip()
    return bool(state) and not state.startswith("Z")


class Host(unittest.TestCase):
    def test_the_host_says_who_it_is_first(self):
        agent = Agent(self, MODULE)
        self.assertEqual(agent.first, {"host": {}})

    def test_the_host_exits_when_its_connection_closes(self):
        agent = Agent(self, MODULE)
        agent.host.close()
        self.assertEqual(agent.process.wait(WAIT), 0)

    def test_the_task_process_leads_its_group_before_forked(self):
        agent = Agent(self, MODULE)
        for _ in range(5):
            attempt = agent.fork("nothing")
            self.assertTrue(attempt.leads)
            self.assertEqual(os.getpgid(attempt.pid), attempt.pid)

    def test_exited_follows_the_end_of_a_child(self):
        agent = Agent(self, MODULE)
        attempt = agent.fork("nothing")
        self.assertEqual(agent.start(attempt), {"result": {"outputs": []}})
        self.assertTrue(alive(attempt.pid), "it waits for its socket to close after answering")
        attempt.task.close()
        self.assertEqual(agent.exited(attempt.pid), 0)
        self.assertFalse(alive(attempt.pid))

    def test_what_a_task_prints_reaches_the_output_the_host_was_given(self):
        agent = Agent(self, MODULE)
        marker = secrets.token_hex(8)
        self.assertEqual(agent.run("speak", [value("marker", marker)]), {"result": {"outputs": []}})
        # Written before the answer: a process ended by its socket's close does not flush.
        self.assertIn(marker, (agent.directory / "output").read_text())

    def test_a_line_a_task_prints_is_written_while_it_runs(self):
        agent = Agent(self, MODULE)
        marker = secrets.token_hex(8)
        agent.begin(agent.fork("speak_and_wait"), [value("marker", marker)])
        # A task killed by its timeout never flushes: what it printed must be out already.
        deadline = time.monotonic() + 5
        while marker not in (agent.directory / "output").read_text():
            self.assertLess(time.monotonic(), deadline, "the line was not written")
            time.sleep(0.02)

    def test_module_level_code_runs_once_in_the_host(self):
        agent = Agent(self, MODULE)
        first = agent.run("imported_in")["result"]["outputs"][0]["value"]
        second = agent.run("imported_in")["result"]["outputs"][0]["value"]
        self.assertEqual(first[0], agent.process.pid)
        self.assertEqual(second[0], agent.process.pid)
        self.assertEqual(first[1], agent.process.pid, "the task process is the host's child")
        self.assertNotIn(first[2], (agent.process.pid, second[2]))

    def test_a_module_that_cannot_be_imported_breaks_only_its_tasks(self):
        agent = Agent(self, "tests.flows.missing", MODULE)
        self.assertEqual(agent.first, {"host": {}})
        self.assertEqual(agent.run("positional", [value("a", 4)]), returned(42))


class Values(unittest.TestCase):
    def test_every_type_comes_back_as_the_compiler_writes_it(self):
        ir = compile_flow(runner_tasks.values, image="sha256:0", pool="p").ir
        agent = Agent(self, MODULE)
        tasks = ir["tasks"]
        self.assertEqual(len(tasks), 18)
        for each in tasks:
            name = each["entrypoint"].partition(":")[2]
            [given] = each["inputs"]
            constant = given["from"]["constant"]
            with self.subTest(task=each["id"], value=constant):
                self.assertEqual(each["entrypoint"], entrypoint(name))
                answer = agent.run(name, [value(given["name"], constant)])
                # As text: 2 and 2.0 are equal to Python, not to the next task.
                self.assertEqual(json.dumps(answer), json.dumps(returned(constant)))

    def test_what_the_declared_type_allows_is_decoded(self):
        agent = Agent(self, MODULE)
        self.assertEqual(agent.run("echo_float", [value("value", 2)]), returned(2.0))
        self.assertEqual(
            agent.run("echo_window", [value("value", {"start_hour": 3, "extra": 1})]),
            returned({"start_hour": 3, "end_hour": None}),
        )
        self.assertEqual(agent.run("positional", [value("a", 4)]), returned(42))
        self.assertEqual(agent.run("positional", [value("a", 4), value("b", 5)]), returned(45))
        self.assertEqual(agent.run("nothing"), {"result": {"outputs": []}})

    def test_a_task_made_without_the_decorator_runs_by_its_functions_name(self):
        ir = compile_flow(triple_flow, image="sha256:0", pool="p").ir
        self.assertEqual(ir["tasks"][0]["entrypoint"], entrypoint("tripled"))
        agent = Agent(self, MODULE)
        self.assertEqual(agent.run("tripled", [value("n", 2)]), returned(6))

    def test_an_input_that_does_not_fit_fails_without_retry(self):
        agent = Agent(self, MODULE)
        cases = [
            ("echo_int", [value("value", True)]),
            ("echo_float", [value("value", "1.5")]),
            ("echo_date", [value("value", "2026-12-19T01:00:00")]),
            ("echo_date", [value("value", "20261219")]),
            ("echo_datetime", [value("value", "2026-12-19")]),
            ("echo_decimal", [value("value", 1.5)]),
            ("echo_decimal", [value("value", " 1_0.5 ")]),
            ("echo_level", [value("value", 3)]),
            ("echo_level", [value("value", True)]),
            ("echo_window", [value("value", {"end_hour": 1})]),
            ("echo_windows", [value("value", {"start_hour": 1})]),
            ("echo_optional", [value("value", 2**63)]),
            ("echo_days", [value("value", {"start": "not a day"})]),
            ("echo_days", [value("value", ["2026-01-01"])]),
            ("takes_derived", [value("value", {"base": 2, "double": 4})]),
            ("takes_positive", [value("value", {"n": -1})]),
            ("positional", [value("b", 1)]),
            ("nothing", [value("unknown", 1)]),
            ("takes_table", [value("rows", [])]),
        ]
        for name, inputs in cases:
            with self.subTest(task=name, inputs=inputs):
                retry, reason = failure(agent.run(name, inputs))
                self.assertFalse(retry)
                self.assertTrue(reason)

    def test_an_output_that_does_not_fit_fails_without_retry(self):
        agent = Agent(self, MODULE)
        for name, says in {
            "wrong": "expected int, got str",
            "huge": "64-bit",
            "raw": "bytes",
            "surrogate": "surrogate",
            "big": "5002 bytes",
        }.items():
            with self.subTest(task=name):
                retry, reason = failure(agent.run(name))
                self.assertFalse(retry)
                self.assertIn(says, reason)

    def test_a_ref_input_and_a_ref_output_fail_without_retry(self):
        agent = Agent(self, MODULE)
        ref = {"name": "value", "ref": {"uri": "s3://b/k", "version_id": "1", "checksum": "c"}}
        retry, reason = failure(agent.run("echo_int", [ref]))
        self.assertFalse(retry)
        self.assertIn("reference", reason)
        retry, reason = failure(agent.run("gives_ref"))
        self.assertFalse(retry)
        self.assertIn("reference", reason)


class Failures(unittest.TestCase):
    def test_an_exception_becomes_a_failure_with_its_type_and_message(self):
        agent = Agent(self, MODULE)
        answer = agent.run("fail", [value("message", "no rows for 2026-12-19")])
        self.assertEqual(
            answer, {"failure": {"retry": True, "reason": "ValueError: no rows for 2026-12-19"}}
        )
        self.assertEqual(failure(agent.run("leave", [value("code", 3)])), (True, "SystemExit: 3"))
        self.assertEqual(
            failure(agent.run("fail_unprintably")), (True, "Unprintable: <unprintable>")
        )

    def test_a_long_reason_is_cut_to_2000_bytes(self):
        agent = Agent(self, MODULE)
        retry, reason = failure(agent.run("fail", [value("message", "é" * 3000)]))
        self.assertTrue(retry)
        self.assertTrue(reason.startswith("ValueError: éé"))
        self.assertLessEqual(len(reason.encode()), 2000)
        self.assertGreater(len(reason.encode()), 1990)

    def test_a_broken_entrypoint_says_why_and_waits_for_its_socket_to_close(self):
        agent = Agent(self, MODULE)
        for name, says in {
            "IMPORTED_IN": "not a Python task",
            "Level": "not a Python task",
            "no_such_function": "AttributeError",
            "echo_float.no_such_part": "AttributeError",
            "run_async": "plain function",
            "generate": "plain function",
            "keyed": "keys must be `str`",
        }.items():
            with self.subTest(task=name):
                attempt = agent.fork(name)
                self.assertIn(says, attempt.first["broken"]["reason"])
                self.assertTrue(attempt.task.quiet(0.3), "it waits for its socket to close")
                self.assertTrue(alive(attempt.pid))
                attempt.task.close()
                self.assertEqual(agent.exited(attempt.pid), 0)
        id = secrets.token_hex(16)
        agent.host.say({"fork": {"id": id, "entrypoint": "tests.flows.missing:task"}})
        attempt = agent.connected(id, *agent.forked(id))
        self.assertIn("ModuleNotFoundError", attempt.first["broken"]["reason"])

    def test_resolving_an_entrypoint_runs_no_attribute_hook(self):
        agent = Agent(self, MODULE)
        attempt = agent.fork_at("tests.flows.runner_lazy:lazy")
        self.assertIn("AttributeError", attempt.first["broken"]["reason"])
        self.assertNotIn("module __getattr__ ran", (agent.directory / "output").read_text())


class Lifetime(unittest.TestCase):
    def test_the_child_exits_when_its_socket_closes(self):
        agent = Agent(self, MODULE)
        waiting = agent.fork("wait")  # ready, never started
        running = agent.fork("wait")
        agent.begin(running)
        for attempt in (waiting, running):
            attempt.task.close()
            self.assertEqual(agent.exited(attempt.pid), 0)
            self.assertFalse(alive(attempt.pid))

    def test_the_child_exits_on_sigterm(self):
        agent = Agent(self, MODULE)
        waiting = agent.fork("wait")
        running = agent.fork("wait")
        agent.begin(running)
        answered = agent.fork("nothing")
        self.assertEqual(agent.start(answered), {"result": {"outputs": []}})
        for attempt in (waiting, running, answered):
            os.kill(attempt.pid, signal.SIGTERM)
            self.assertEqual(agent.exited(attempt.pid), -signal.SIGTERM)
            self.assertTrue(attempt.task.closed())

    def test_the_child_holds_no_descriptor_of_the_hosts(self):
        agent = Agent(self, MODULE)
        found = agent.run("descriptors")["result"]["outputs"][0]["value"]
        # Its own connection to the agent; every number it inherited points at /dev/null.
        self.assertEqual(found.count("socket"), 1, found)
        self.assertLessEqual(set(found), {"socket", "null"}, found)
        self.assertIn("null", found, "the file the module opened at import")

    def test_a_file_a_module_opened_at_import_does_not_reach_the_agent(self):
        agent = Agent(self, MODULE)
        # No newline, flushed: written to the connection, it would spoil the answer's line.
        self.assertEqual(agent.run("write_log", [value("text", "no newline")]), returned_nothing())
        # Closed: had it been the connection, the answer would never arrive.
        self.assertEqual(agent.run("close_log"), returned_nothing())

    def test_without_dev_fd_every_inherited_descriptor_still_points_at_dev_null(self):
        script = textwrap.dedent(
            """
            import os, tempfile
            from unittest import mock
            from ostro import runner
            kept = tempfile.TemporaryFile()
            with mock.patch.object(runner.Path, "iterdir", side_effect=OSError("no /dev/fd")):
                runner._silence_inherited()
            print(os.fstat(kept.fileno()).st_rdev == os.stat(os.devnull).st_rdev)
            """
        )
        done = subprocess.run(
            [sys.executable, "-c", script], cwd=PYTHON, capture_output=True, text=True, check=False
        )
        self.assertEqual((done.stdout, done.returncode), ("True\n", 0), done.stderr)

    def test_exited_comes_before_a_later_forked(self):
        agent = Agent(self, MODULE)
        old = agent.fork("nothing")
        self.assertEqual(agent.start(old), returned_nothing())
        # Stopped, the host cannot reap: it sees the child's end and the next fork in one turn.
        os.kill(agent.process.pid, signal.SIGSTOP)
        try:
            old.task.close()
            while alive(old.pid):
                time.sleep(0.01)
            id = secrets.token_hex(16)
            agent.host.say({"fork": {"id": id, "entrypoint": entrypoint("nothing")}})
        finally:
            os.kill(agent.process.pid, signal.SIGCONT)
        heard = []
        while not heard or "forked" not in heard[-1]:
            heard.append(agent.hear_host())
        self.assertEqual(heard, [{"exited": {"pid": old.pid, "status": 0}}, heard[-1]])
        agent.pids.append(heard[-1]["forked"]["pid"])

    def test_no_child_holds_the_id_of_another_attempt(self):
        agent = Agent(self, MODULE)
        # The search finds an id the process holds: its own.
        own = agent.fork("search")
        answer = agent.start(own, [value("head", own.id[:16]), value("tail", own.id[16:])])
        self.assertEqual(answer, returned(True))
        # Two forks in one write: neither process may hold the other's id.
        first, second = secrets.token_hex(16), secrets.token_hex(16)
        lines = [{"fork": {"id": id, "entrypoint": entrypoint("search")}} for id in (first, second)]
        agent.host.sock.sendall(b"".join(json.dumps(line).encode() + b"\n" for line in lines))
        pids = {id: agent.forked(id)[0] for id in (first, second)}
        # Under load the second may connect first: each is known by its hello.
        processes = {}
        for line in (agent.accept(), agent.accept()):
            id = line.hear()["hello"]["id"]
            processes[id] = Attempt(id, pids[id], line, True, line.hear())
        one, two = processes[first], processes[second]
        for attempt, other in ((one, second), (two, first), (agent.fork("search"), own.id)):
            answer = agent.start(attempt, [value("head", other[:16]), value("tail", other[16:])])
            self.assertEqual(answer, returned(False), "a process holds another attempt's id")


class Contexts(unittest.TestCase):
    def test_a_task_sees_its_attempt(self):
        agent = Agent(self, MODULE)
        answer = agent.run(
            "context_of",
            attempt=3,
            idempotency_key="sales/2026-12-19/load",
            partition="2026-12-19",
            params={"day": "2026-12-19", "n": 2},
        )
        expected = {
            "attempt": 3,
            "idempotency_key": "sales/2026-12-19/load",
            "partition": "2026-12-19",
            "params": {"day": "2026-12-19", "n": 2},
        }
        self.assertEqual(answer, returned(expected))

    def test_outside_a_task_there_is_no_context(self):
        with self.assertRaises(LookupError):
            ostro.context()
        self.assertIs(ostro.Context, Context)


if __name__ == "__main__":
    unittest.main()
