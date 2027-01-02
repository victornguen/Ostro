"""The runner, started for real, with the test playing the agent on its Unix socket."""

import contextlib
import errno
import fcntl
import io
import json
import os
import secrets
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import typing
import unittest
import unittest.mock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote, urlsplit

import ostro
from ostro import Table, compile_flow, flow, runner
from ostro.code import pack
from ostro.runtime import Context
from ostro.types import describe

from tests.flows import orders_by_reference, runner_tasks
from tests.flows.runner_tasks import Row

PYTHON = Path(__file__).resolve().parent.parent


@flow(namespace="tests")
def triple_flow() -> None:
    runner_tasks.triple(1)


MODULE = "tests.flows.runner_tasks"
WAIT = 20.0


def entrypoint(name: str) -> str:
    return f"{MODULE}:{name}"


def not_loaded(module: str) -> str:
    return (
        "LookupError: the runner has not loaded this module: name it when the worker's runner is "
        f"started: `{module}`"
    )


class Line:
    """One connection of the agent's socket, read and written as JSON lines."""

    def __init__(self, sock: socket.socket) -> None:
        sock.settimeout(WAIT)
        self.sock = sock
        # Unbuffered: a line the other side sent early stays in the socket, where silent() sees it.
        self.read = sock.makefile("rb", buffering=0)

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

    def silent(self, seconds: float) -> bool:
        """Whether the other side says nothing for `seconds`, without reading."""
        return not select.select([self.sock], [], [], seconds)[0]

    def close(self) -> None:
        self.read.close()
        self.sock.close()


class Attempt:
    def __init__(self, id, pid, task, leads, first):
        self.id, self.pid, self.task, self.leads, self.first = id, pid, task, leads, first


class Agent:
    """Listens where the agent would, and starts the real runner host as the agent does."""

    def __init__(
        self, test: unittest.TestCase, *modules: str, env: dict[str, str | None] | None = None
    ) -> None:
        # A short directory: a socket path is limited to about 104 bytes.
        self.directory = Path(tempfile.mkdtemp(prefix="ostro-", dir="/tmp"))
        test.addCleanup(shutil.rmtree, self.directory, True)
        test.addCleanup(subprocess.run, ["chmod", "-R", "u+rwx", self.directory], check=False)
        path = self.directory / "sock"
        self.listener = socket.socket(socket.AF_UNIX)
        self.listener.bind(str(path))
        self.listener.listen()
        self.listener.settimeout(WAIT)
        test.addCleanup(self.listener.close)
        self.output = (self.directory / "output").open("wb")
        test.addCleanup(self.output.close)
        # The runner's own: what it leaves behind is found here.
        self.temporary = self.directory / "tmp"
        self.temporary.mkdir()
        # Where a command task's attempts have their directories.
        self.agent_directory = self.directory / "agent"
        variables = {
            **os.environ,
            "OSTRO_RUNNER_SOCKET": str(path),
            "TMPDIR": str(self.temporary),
            "OSTRO_AGENT_DIR": str(self.agent_directory),
            **(env or {}),
        }
        self.process = subprocess.Popen(
            [sys.executable, "-m", "ostro.runner", *modules],
            cwd=PYTHON,
            env={name: value for name, value in variables.items() if value is not None},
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
        # Whether each attempt gets a file of its own for its output, as from an agent with storage.
        self.logs = False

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
        fork = {"id": id, "entrypoint": target}
        if self.logs:
            fork["log"] = str(self.log(id))
        self.host.say({"fork": fork})
        return self.connected(id, *self.forked(id))

    def log(self, id: str) -> Path:
        return self.directory / f"log-{id}"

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


def wait_until(test: unittest.TestCase, holds: typing.Callable[[], bool], otherwise: str) -> None:
    deadline = time.monotonic() + WAIT
    while not holds():
        test.assertLess(time.monotonic(), deadline, otherwise)
        time.sleep(0.01)


def kill_group(group: int) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(group, signal.SIGKILL)


def removed(test: unittest.TestCase, directory: Path, group: int) -> None:
    """Waits until the directory of the task whose process group this was is gone."""

    def gone() -> bool:
        # Where this process is the first of its container, what a task process leaves is handed to
        # it, and stays in the group until it has waited for it.
        with contextlib.suppress(ChildProcessError):
            os.waitpid(-group, os.WNOHANG)
        return not directory.exists()

    wait_until(test, gone, "the directory stays")


def unreaped(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


class Store:
    """A stand-in for object storage: a PUT keeps its body under the path, a GET gives it back.
    It answers what `fail` holds first, in order: a status, `reset` (the connection closed with no
    answer) or `garbage` (a line that is no HTTP status); and nothing at all while `silent`."""

    def __init__(self, test: unittest.TestCase) -> None:
        self.objects: dict[str, bytes] = {}
        self.fail: list[int | str] = []
        self.silent = False
        # A GET's body declared 1000 bytes longer than it is: all of it is sent, then nothing more.
        self.stall = False
        self.connections = 0  # open now
        self.short = 0  # bytes left out of a GET's body, as a store that closes early would
        # A GET sends its first line, then the rest only once this file exists.
        self.hold: Path | None = None
        self.requests: list[tuple[str, str, dict[str, str]]] = []
        self.released = threading.Event()
        store = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args) -> None:
                pass

            def setup(self) -> None:
                super().setup()
                store.connections += 1

            def finish(self) -> None:
                store.connections -= 1
                super().finish()

            def do_PUT(self) -> None:
                store.handle(self)

            def do_GET(self) -> None:
                store.handle(self)

        class Server(ThreadingHTTPServer):
            def handle_error(self, *_args) -> None:
                pass  # a client that closes early is what some tests do on purpose

        self.server = Server(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        test.addCleanup(self.stop)

    def url(self, key: str) -> str:
        # Shaped as a presigned URL: a failure that quoted it would show `?` and `X-Amz-`.
        host, port = self.server.server_address[:2]
        return f"http://{host}:{port}/bucket/{key}?X-Amz-Signature=0123abcd&X-Amz-Expires=900"

    def handle(self, request: BaseHTTPRequestHandler) -> None:
        url = urlsplit(request.path)
        self.requests.append((request.command, request.path, dict(request.headers)))
        length = int(request.headers.get("Content-Length", 0))
        body = request.rfile.read(length) if request.command == "PUT" else b""
        if self.silent or (self.fail and isinstance(self.fail[0], str)):
            self.misbehave(request)
            return
        status, answer = 200, b""
        if self.fail:
            status = int(self.fail.pop(0))
        elif request.command == "PUT":
            self.objects[url.path] = body
        elif url.path in self.objects:
            answer = self.objects[url.path]
        else:
            status = 404
        request.send_response(status)
        request.send_header("Content-Length", str(len(answer) + (1000 if self.stall else 0)))
        request.end_headers()
        if self.stall:
            request.wfile.write(answer)
            request.wfile.flush()
            self.released.wait(WAIT)
            request.close_connection = True
            return
        if self.hold is not None:
            first = answer.index(b"\n") + 1
            request.wfile.write(answer[:first])
            request.wfile.flush()
            deadline = time.monotonic() + WAIT
            while not self.hold.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            answer = answer[first:]
        request.wfile.write(answer[: len(answer) - self.short])
        if self.short:
            request.close_connection = True

    def misbehave(self, request: BaseHTTPRequestHandler) -> None:
        """No answer at all, a closed connection, or a line that is no HTTP status."""
        if self.silent:
            self.released.wait(WAIT)
        elif self.fail.pop(0) == "garbage":
            request.wfile.write(b"not a status line\r\n\r\n")
        request.close_connection = True

    def stop(self) -> None:
        self.released.set()
        self.server.shutdown()
        self.server.server_close()


class Files:
    """What an agent without object storage gives for the stand-in store: the URLs of files."""

    def __init__(self, test: unittest.TestCase) -> None:
        # What ends a URL's path, or is decoded in one, is in a directory's name now and then.
        self.directory = Path(tempfile.mkdtemp(prefix="objects %41?b#c é "))
        test.addCleanup(shutil.rmtree, self.directory, True)

    def path(self, key: str) -> Path:
        return self.directory / key.replace("/", "-")

    def url(self, key: str) -> str:
        return "file://" + quote(str(self.path(key)))

    def names(self) -> list[str]:
        return sorted(path.name for path in self.directory.iterdir())


def stored(name: str, schema, body: bytes, **ref) -> dict:
    """An input by reference, as the agent passes it in `start`."""
    text = schema if isinstance(schema, str) else json.dumps(schema)
    given = {"uri": "s3://bucket/k", "version_id": "v1", "checksum": "etag:0", "size": len(body)}
    return {"name": name, "ref": given | {"schema_json": text} | ref}


def table_schema(row) -> dict:
    return {"codec": "jsonl", "type": describe(Table[row])}


def serve(process: Attempt, store: Store, reads=(), answer=None) -> tuple[dict, list[dict]]:
    """Plays the agent while the task runs: answers its URL requests until it answers `start`,
    and returns that answer and the requests. A write URL points at `out/<output>`, a read URL
    at `reads[input]`. `answer`, given a request, may say something else, or None for nothing.
    Fails the test if a request comes before the one before it is answered."""
    reads, asked = dict(reads), []
    while True:
        message = process.task.hear()
        if "write_url" not in message and "read_url" not in message:
            return message, asked
        asked.append(message)
        assert process.task.silent(0.2), f"a request came before {message} was answered"
        reply = answer(message) if answer else default_answer(store, reads, message)
        if reply is not None:
            process.task.say(reply)


def default_answer(store: Store, reads: dict, message: dict) -> dict:
    if "write_url" in message:
        output = message["write_url"]["output"]
        return {"write_url": {"output": output, "url": store.url(f"out/{output}")}}
    name = message["read_url"]["input"]
    return {"read_url": {"input": name, "url": store.url(reads[name])}}


def no_url_in(test: unittest.TestCase, reason: str) -> None:
    test.assertNotIn("X-Amz-", reason)
    test.assertNotIn("?", reason)


def no_url_in_output(test: unittest.TestCase, agent: Agent, store: Store) -> None:
    """Nothing the runner host and its task processes wrote to stdout and stderr holds a URL. The
    attempts must have had logs, which have the tracebacks."""
    host, port = store.server.server_address[:2]
    logs = [path.read_text(errors="replace") for path in agent.directory.glob("log-*")]
    test.assertIn("Traceback", "".join(logs))
    output = "".join([(agent.directory / "output").read_text(errors="replace"), *logs])
    for part in ("X-Amz-", "0123abcd", f"{host}:{port}/bucket"):
        test.assertNotIn(part, output)


class Host(unittest.TestCase):
    def test_the_host_says_who_it_is_first(self):
        agent = Agent(self, MODULE)
        self.assertEqual(agent.first, {"host": {"protocol": 1, "features": ["secrets"]}})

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
        self.assertEqual(agent.first, {"host": {"protocol": 1, "features": ["secrets"]}})
        self.assertEqual(agent.run("positional", [value("a", 4)]), returned(42))
        # They say why, though the module was named: nothing more is to be named.
        self.assertEqual(
            agent.fork_at("tests.flows.missing:task").first["broken"]["reason"],
            "LookupError: the runner was started with this module and could not import it: "
            "ModuleNotFoundError: No module named 'tests.flows.missing': `tests.flows.missing`",
        )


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

    def test_a_ref_for_an_inline_parameter_and_a_value_for_a_ref_one_fail_without_retry(self):
        agent = Agent(self, MODULE)
        ref = stored("value", {"codec": "json", "type": {"kind": "int"}}, b"1")
        retry, reason = failure(agent.run("echo_int", [ref]))
        self.assertFalse(retry)
        self.assertIn("reference", reason)
        retry, reason = failure(agent.run("sums", [value("values", [1, 2])]))
        self.assertFalse(retry)
        self.assertIn("Ref[...]", reason)


class ByReference(unittest.TestCase):
    """Values declared Ref[...] go through the stand-in store, with the test as the agent."""

    def setUp(self) -> None:
        self.agent = Agent(self, MODULE)
        self.store = Store(self)
        self.marker = self.agent.directory / "ran"

    def runs(self) -> int:
        """How many times a task's code ran, by the lines it left in the marker file."""
        return len(self.marker.read_text().splitlines()) if self.marker.exists() else 0

    def serve(self, name: str, inputs=(), reads=(), answer=None) -> tuple[dict, list[dict]]:
        process = self.agent.fork(name)
        self.agent.begin(process, inputs)
        return serve(process, self.store, reads, answer)

    def write_rows(self, n: int) -> bytes:
        answer, asked = self.serve("gives_rows", [value("n", n), value("marker", str(self.marker))])
        self.assertEqual(asked, [{"write_url": {"output": "return"}}])
        out = {"name": "return", "schema": table_schema(runner_tasks.Row)}
        self.assertEqual(answer, {"result": {"outputs": [out]}})
        return self.store.objects["/bucket/out/return"]

    def test_a_table_is_stored_as_json_lines_and_read_back_as_rows(self):
        body = self.write_rows(3)
        self.assertEqual(
            body.decode().splitlines(),
            [f'{{"id":{i},"name":"row {i} ☃","day":"2026-01-0{i + 1}"}}' for i in range(3)],
        )
        self.assertTrue(body.endswith(b"\n"))
        [(method, _, headers)] = self.store.requests
        self.assertEqual(method, "PUT")
        # Only what the URL signs, and the length: an unsigned `x-amz-` header would be refused.
        self.assertEqual({key.lower() for key in headers}, {"host", "content-length"})
        self.assertEqual(headers["Content-Length"], str(len(body)))
        self.assertEqual(self.runs(), 1)
        self.assertEqual(list(self.agent.temporary.iterdir()), [], "a temporary file was left")

        given = stored("rows", table_schema(runner_tasks.Row), body)
        answer, asked = self.serve("reads_rows", [given], {"rows": "out/return"})
        self.assertEqual(asked, [{"read_url": {"input": "rows"}}])
        rows = [[i, f"row {i} ☃", f"2026-01-0{i + 1}"] for i in range(3)]
        self.assertEqual(answer, returned({"iterator": True, "rows": rows}))

    def test_a_table_input_is_read_as_the_task_iterates(self):
        body = self.write_rows(3)
        self.marker.unlink()
        self.store.hold = self.marker
        given = stored("rows", table_schema(runner_tasks.Row), body)
        inputs = [given, value("marker", str(self.marker))]
        answer, _ = self.serve("streams", inputs, {"rows": "out/return"})
        # Had the runner read the whole body first, it would wait for the rest, which comes only
        # once the task has a row: the store gives up and the read fails.
        self.assertEqual(answer, returned(3))

    def test_the_typed_example_flow_compiles_and_runs(self):
        ir = compile_flow(orders_by_reference.orders_by_reference, image="sha256:0", pool="p").ir
        self.assertEqual(
            [task["id"] for task in ir["tasks"]], ["extract_orders", "total", "order_ids"]
        )
        example = Agent(self, "tests.flows.orders_by_reference")

        def run(name: str, inputs) -> dict:
            process = example.fork_at(f"tests.flows.orders_by_reference:{name}")
            example.begin(process, inputs)
            return serve(process, self.store, {"orders": "out/return"})[0]

        answer = run("extract_orders", [value("day", "2026-12-20"), value("n", 4)])
        schema = answer["result"]["outputs"][0]["schema"]
        body = self.store.objects["/bucket/out/return"]
        orders = stored("orders", schema, body)
        self.assertEqual(run("total", [orders]), returned("1.50"))
        self.assertEqual(run("order_ids", [orders])["result"]["outputs"][0]["name"], "return")
        self.assertEqual(self.store.objects["/bucket/out/return"], b"[0,1,2,3]")

    def test_a_value_that_is_not_a_table_is_stored_as_one_json_document(self):
        answer, _ = self.serve("gives_ref")
        schema = {"codec": "json", "type": {"kind": "list", "item": {"kind": "int"}}}
        self.assertEqual(answer, {"result": {"outputs": [{"name": "return", "schema": schema}]}})
        body = self.store.objects["/bucket/out/return"]
        self.assertEqual(body, b"[1,2,3]")
        answer, _ = self.serve("sums", [stored("values", schema, body)], {"values": "out/return"})
        self.assertEqual(answer, returned(6))

    def test_a_writer_with_an_extra_column_is_read_by_a_narrower_reader(self):
        body = self.write_rows(2)
        given = stored("rows", table_schema(runner_tasks.Row), body)
        answer, _ = self.serve("reads_narrow", [given], {"rows": "out/return"})
        self.assertEqual(answer, returned([0, 1]))

    def test_a_reader_needing_a_column_the_writer_lacks_fails_before_its_code_runs(self):
        given = stored("rows", table_schema(runner_tasks.Row), b"")
        inputs = [given, value("marker", str(self.marker))]
        answer, asked = self.serve("reads_wider", inputs, {"rows": "out/return"})
        retry, reason = failure(answer)
        self.assertFalse(retry)
        self.assertIn("input `rows`", reason)
        self.assertIn("column `price` is missing", reason)
        self.assertEqual(asked, [], "it asked for the input after its type was refused")
        self.assertEqual(self.runs(), 0, "the task's code ran")

    def test_an_unknown_codec_or_a_schema_that_does_not_parse_fails_without_retry(self):
        row = describe(Table[runner_tasks.Row])
        for schema, says in [
            ({"codec": "parquet", "type": row}, "'parquet', a codec this runner cannot read"),
            ("{", "does not parse"),
            ("", "does not parse"),
            ({"codec": "jsonl"}, "does not parse"),
            ({"codec": "json", "type": row}, "does not parse"),
            ({"codec": "jsonl", "type": {"kind": "int"}}, "does not parse"),
            ({"codec": "jsonl", "type": {"kind": "table", "columns": 5}}, "does not parse"),
            ({"codec": "json", "type": {"kind": "json"}}, "does not accept"),
        ]:
            with self.subTest(schema=schema):
                answer, asked = self.serve("reads_rows", [stored("rows", schema, b"")])
                retry, reason = failure(answer)
                self.assertFalse(retry)
                self.assertIn(says, reason)
                self.assertEqual(asked, [])

    def test_a_schema_over_the_bound_fails_before_the_code_runs(self):
        answer, asked = self.serve("gives_huge", [value("marker", str(self.marker))])
        retry, reason = failure(answer)
        self.assertFalse(retry)
        self.assertIn("more than the 16384", reason)
        self.assertEqual((asked, self.runs()), ([], 0))

    def test_a_refusal_fails_without_retry_and_is_not_asked_again(self):
        refuse = {"refused": {"reason": "no storage for this one"}}
        for name, inputs in [
            ("gives_ref", []),
            ("sums", [stored("values", {"codec": "json", "type": describe(list[int])}, b"[]")]),
        ]:
            with self.subTest(task=name):
                answer, asked = self.serve(name, inputs, answer=lambda _request: refuse)
                retry, reason = failure(answer)
                self.assertFalse(retry)
                self.assertIn("refused", reason)
                self.assertIn("no storage for this one", reason)
                self.assertEqual(len(asked), 1)
        self.assertEqual(self.store.requests, [])
        self.assertEqual(list(self.agent.temporary.iterdir()), [], "a temporary file was left")

    def test_a_line_the_runner_does_not_know_fails_the_task_instead_of_hanging(self):
        url = self.store.url("out/return")
        for line in [
            {"read_url": {"input": "return", "url": url}},
            {"write_url": {"output": "other", "url": url}},
            {"write_url": {"output": "return", "url": url, "version_id": "v"}},
            {"write_url": {"output": "return", "url": url}, "more": 1},
            {"something": {}},
        ]:
            with self.subTest(line=line):
                answer, _ = self.serve("gives_ref", answer=lambda _request, line=line: line)
                retry, reason = failure(answer)
                self.assertFalse(retry)
                self.assertIn("does not know", reason)
                no_url_in(self, reason)
        self.assertEqual(self.store.requests, [])
        self.assertEqual(list(self.agent.temporary.iterdir()), [], "a temporary file was left")

    def test_a_store_error_is_tried_again_with_the_same_url(self):
        self.store.fail = [500, 503]
        body = self.write_rows(2)
        self.assertEqual(len(body.splitlines()), 2)
        url = urlsplit(self.store.url("out/return"))
        puts = [(method, path) for method, path, _ in self.store.requests]
        self.assertEqual(puts, [("PUT", f"{url.path}?{url.query}")] * 3)
        self.assertEqual(list(self.agent.temporary.iterdir()), [], "a temporary file was left")
        self.assertEqual(self.runs(), 1, "the task's code ran again for an upload")

    def test_storage_that_keeps_failing_fails_the_task_with_retry_and_no_url(self):
        body = b"[1,2,3]"
        self.store.objects["/bucket/in"] = body
        reads = stored("values", {"codec": "json", "type": describe(list[int])}, body)
        for name, inputs, statuses, tries in [
            ("gives_ref", [], [503, 503, 503], 3),
            ("gives_ref", [], [403], 1),
            ("sums", [reads], [503, 503, 503], 3),
            ("sums", [reads], [404], 1),
        ]:
            with self.subTest(task=name, statuses=statuses):
                self.store.requests.clear()
                self.store.fail = list(statuses)
                answer, _ = self.serve(name, inputs, {"values": "in"})
                retry, reason = failure(answer)
                self.assertTrue(retry, "storage trouble is the task's, with a retry")
                self.assertIn(f"status {statuses[-1]}", reason)
                no_url_in(self, reason)
                self.assertEqual(len(self.store.requests), tries)
        self.assertEqual(list(self.agent.temporary.iterdir()), [], "a temporary file was left")

    def test_no_storage_failure_puts_a_url_in_the_runners_output(self):
        self.agent.logs = True
        numbers = b"[1,2,3]"
        self.store.objects["/bucket/numbers"] = numbers
        reads = stored("values", {"codec": "json", "type": describe(list[int])}, numbers)
        for name, inputs in [("gives_ref", []), ("sums", [reads])]:
            for fail in ([403], [503] * 3, ["reset"] * 3, ["garbage"] * 3):
                with self.subTest(task=name, fail=fail):
                    self.store.fail = list(fail)
                    answer, _ = self.serve(name, inputs, {"values": "numbers"})
                    retry, reason = failure(answer)
                    self.assertTrue(retry)
                    self.assertIn("storage failed", reason)
        no_url_in_output(self, self.agent, self.store)

    def test_a_url_that_cannot_be_used_fails_with_retry_and_is_not_quoted(self):
        self.agent.logs = True
        numbers = b"[1,2,3]"
        reads = stored("values", {"codec": "json", "type": describe(list[int])}, numbers)
        # Unparsable, a port that is no number, and a space that the request line refuses: the
        # error for that one quotes the whole URL, so a printed traceback would leak it.
        for url, says in (
            ("http://[::1/bucket/k?X-Amz-Signature=0123abcd", "a URL that cannot be used"),
            ("http://127.0.0.1:abc/bucket/k?X-Amz-Signature=0123abcd", "a URL that cannot be used"),
            ("http://127.0.0.1:9/bucket/k x?X-Amz-Signature=0123abcd", "no answer (InvalidURL)"),
        ):
            for name, inputs, kind, field in [
                ("gives_ref", [], "write_url", "output"),
                ("sums", [reads], "read_url", "input"),
            ]:
                with self.subTest(task=name, url=url):

                    def bad(request, kind=kind, field=field, url=url):
                        return {kind: {field: request[kind][field], "url": url}}

                    answer, _ = self.serve(name, inputs, answer=bad)
                    retry, reason = failure(answer)
                    self.assertTrue(retry)
                    self.assertIn("storage failed", reason)
                    self.assertIn(says, reason)
                    no_url_in(self, reason)
                    for part in ("0123abcd", "abc", "[::1"):
                        self.assertNotIn(part, reason)
        no_url_in_output(self, self.agent, self.store)

    def test_every_input_is_checked_before_any_is_read(self):
        rows = self.write_rows(2)
        inputs = [
            stored("left", table_schema(runner_tasks.Row), rows),
            stored("right", {"codec": "json", "type": describe(list[str])}, b'["a"]'),
        ]
        answer, asked = self.serve("joins", inputs, {"left": "out/return", "right": "x"})
        retry, reason = failure(answer)
        self.assertFalse(retry)
        self.assertIn("input `right`", reason)
        self.assertEqual(asked, [], "it asked for the good input before it checked the bad one")

    def test_a_json_reader_is_not_given_a_table(self):
        given = stored("value", table_schema(runner_tasks.Row), b"")
        answer, asked = self.serve("reads_json", [given], {"value": "out/return"})
        retry, reason = failure(answer)
        self.assertFalse(retry)
        self.assertIn("expected json, got table(", reason)
        self.assertEqual(asked, [])

    def test_a_body_whose_size_is_not_the_references_fails_with_retry(self):
        rows = self.write_rows(3)
        numbers = b"[1,2,3]"
        self.store.objects["/bucket/numbers"] = numbers
        reads = {"rows": "out/return", "values": "numbers"}
        value_schema = {"codec": "json", "type": describe(list[int])}
        # The store's own length agrees with what it sends; the reference says otherwise.
        for name, given, says in [
            ("sums", stored("values", value_schema, numbers, size=5), "more than 5 bytes"),
            ("sums", stored("values", value_schema, numbers, size=9), "gave 7 bytes"),
            ("reads_rows", stored("rows", table_schema(runner_tasks.Row), rows, size=999), "gave"),
        ]:
            with self.subTest(task=name, says=says):
                retry, reason = failure(self.serve(name, [given], reads)[0])
                self.assertTrue(retry, reason)
                self.assertIn(says, reason)

    def test_a_body_longer_than_its_reference_is_not_read_past_it(self):
        rows = self.write_rows(5)
        lines = rows.splitlines(keepends=True)
        within = sum(len(line) for line in lines[:3])
        # Three whole rows, then a row that does not end, and the store says 1000 bytes more come.
        self.store.objects["/bucket/out/return"] = b"".join(lines[:3]) + lines[3][:10]
        self.store.objects["/bucket/numbers"] = b"[1,2,3]   "
        self.store.stall = True
        self.marker.unlink()
        cases = [
            (
                "records",
                [
                    stored("rows", table_schema(runner_tasks.Row), b"", size=within),
                    value("marker", str(self.marker)),
                ],
                within,
            ),
            (
                "sums",
                [stored("values", {"codec": "json", "type": describe(list[int])}, b"", size=7)],
                7,
            ),
        ]
        for name, inputs, size in cases:
            with self.subTest(task=name):
                started = time.monotonic()
                answer, _ = self.serve(name, inputs, {"rows": "out/return", "values": "numbers"})
                retry, reason = failure(answer)
                self.assertTrue(retry, reason)
                self.assertIn(f"more than {size} bytes", reason)
                # Had it read on, it would wait for the 1000 bytes that never come.
                self.assertLess(time.monotonic() - started, 5)
        # The rows within the reference's size reach the task; none past it.
        self.assertEqual(self.marker.read_text().splitlines(), ["0", "1", "2"])

    def test_a_body_shorter_than_its_reference_fails_with_retry(self):
        rows = self.write_rows(3)
        last = len(rows.splitlines(keepends=True)[-1])
        numbers = b"[1,2,3,4,5,6,7,8,9,10]"
        self.store.objects["/bucket/numbers"] = numbers
        table = stored("rows", table_schema(runner_tasks.Row), rows)
        value = stored("values", {"codec": "json", "type": describe(list[int])}, numbers)
        # The store closes the connection that many bytes early: within a row, at the end of one.
        for name, given, short in [
            ("reads_rows", table, 10),
            ("reads_rows", table, last),
            ("sums", value, 10),
        ]:
            with self.subTest(task=name, short=short):
                self.store.short = short
                answer, _ = self.serve(name, [given], {"rows": "out/return", "values": "numbers"})
                retry, reason = failure(answer)
                self.assertTrue(retry, reason)
                self.assertIn(f"input `{given['name']}`", reason)
                no_url_in(self, reason)

    def test_a_row_that_does_not_fit_fails_without_retry_even_if_the_task_catches_it(self):
        body = self.write_rows(1) + b'{"id":1,"day":"2026-01-02"}\n'
        self.store.objects["/bucket/out/return"] = body
        given = stored("rows", table_schema(runner_tasks.Row), body)
        self.agent.logs = True
        for name in ("reads_rows", "swallows"):
            with self.subTest(task=name):
                answer, _ = self.serve(name, [given], {"rows": "out/return"})
                retry, reason = failure(answer)
                self.assertFalse(retry)
                self.assertIn("input `rows`, row 1: field `name` is missing", reason)
                log = max(
                    self.agent.directory.glob("log-*"), key=lambda path: path.stat().st_ctime_ns
                )
                self.assertIn(reason, log.read_text(), "its log does not say why it failed")

    def test_a_returned_row_that_does_not_fit_fails_without_retry_and_leaves_no_file(self):
        answer, asked = self.serve("gives_bad_rows")
        retry, reason = failure(answer)
        self.assertFalse(retry)
        self.assertIn("row 1 does not fit", reason)
        self.assertEqual(asked, [], "it asked to upload a table that does not fit")
        self.assertEqual(list(self.agent.temporary.iterdir()), [], "a temporary file was left")

    def test_requests_go_one_at_a_time(self):
        rows = self.write_rows(2)
        numbers = b"[7,8]"
        self.store.objects["/bucket/numbers"] = numbers
        inputs = [
            stored("left", table_schema(runner_tasks.Row), rows),
            stored("right", {"codec": "json", "type": describe(list[int])}, numbers),
        ]
        reads = {"left": "out/return", "right": "numbers"}
        # serve() fails the test if a request comes before the one before it is answered.
        answer, asked = self.serve("joins", inputs, reads)
        self.assertEqual(
            asked,
            [
                {"read_url": {"input": "left"}},
                {"read_url": {"input": "right"}},
                {"write_url": {"output": "return"}},
            ],
        )
        self.assertIn("result", answer)
        self.assertEqual(self.store.objects["/bucket/out/return"], b"[0,1,7,8]")


class LocalFiles(unittest.TestCase):
    """The same through `file:` URLs, which an agent without object storage gives."""

    def test_a_file_url_gives_the_same_answers_as_a_store(self):
        agent = Agent(self, MODULE)
        places = Store(self), Files(self)
        rows, numbers = b"".join(InProcess.rows(3)), b"[1,2,3]"
        listed = {"codec": "json", "type": describe(list[int])}
        table, values = stored("rows", table_schema(Row), rows), stored("values", listed, numbers)
        written = [value("n", 3), value("marker", str(agent.directory / "ran"))]
        # The task, its inputs, the object they name, and what the answer says.
        for name, inputs, held, expected in [
            ("gives_rows", written, None, "jsonl"),
            ("gives_ref", [], None, "json"),
            ("reads_rows", [table], rows, "r2"),
            ("sums", [values], numbers, "6"),
            ("reads_rows", [table], None, "status 404"),
            ("sums", [values], None, "status 404"),
            ("reads_rows", [table], rows[:-1], f"gave {len(rows) - 1} bytes"),
            ("reads_rows", [table], rows + b"\n", f"more than {len(rows)} bytes"),
            ("sums", [values], numbers[:-1], "gave 6 bytes"),
            ("sums", [values], numbers + b" ", "more than 7 bytes"),
            ("reads_rows", [stored("rows", table_schema(Row), b"{}\n")], b"{}\n", "row 0"),
            ("sums", [stored("values", listed, b"[1,")], b"[1,", "is not JSON"),
        ]:
            with self.subTest(task=name, says=expected):

                def python(name=name, inputs=inputs) -> Attempt:
                    process = agent.fork(name)
                    agent.begin(process, inputs)
                    return process

                self.same(places, python, held, expected)

    def test_a_file_url_gives_a_command_the_same_as_a_store(self):
        agent = Agent(self, MODULE)
        places = Store(self), Files(self)
        numbers, where = b"[1,2,3]", agent.directory / "where"
        given = stored("values", {}, numbers)
        part = outputs_of(**{"return": {"file": "part", "schema": {}}})

        def shrink() -> None:
            os.truncate(Path(appears(where)) / "out" / "part", 1)
            where.unlink()

        for script, inputs, held, expected, before in [
            (f'cp "$OSTRO_IN/values" "$OSTRO_OUT/part"; {part}', [given], numbers, "schema", None),
            (part, [given], None, "status 404", None),
            (part, [given], numbers[:-1], "gave 6 bytes", None),
            (part, [given], numbers * 2, "more than 7 bytes", None),
            (
                f'pwd > {where}; echo start > "$OSTRO_OUT/part"; {part}',
                [],
                None,
                "changed while it was read",
                shrink,
            ),
        ]:
            with self.subTest(expected):

                def command(script=script, inputs=inputs) -> Attempt:
                    return sh(agent, script, inputs, STORED)

                self.same(places, command, held, expected, before)

    def same(self, places: tuple[Store, Files], start, held, expected: str, before=None) -> None:
        """Whether the attempt that `start` begins ends the same through both, with the object of
        its input being `held`. `before` is done before it gets a URL."""
        store, files = places
        out = files.path("out/return")
        for path in files.directory.iterdir():
            path.unlink()
        store.objects.clear()
        if held is not None:
            store.objects["/bucket/in"] = held
            files.path("in").write_bytes(held)
        answers = []
        for place in places:

            def answer(message: dict, place=place) -> dict:
                if before is not None:
                    before()
                return default_answer(place, {"rows": "in", "values": "in"}, message)

            process = start()
            answers.append(serve(process, place, answer=answer))
            process.task.close()
        by_store, by_file = answers
        self.assertIn(expected, json.dumps(by_store), "the case is not what it says")
        self.assertEqual(by_file, by_store)
        # Nothing of a write that failed, and no part of one that did not.
        left = {"in"} if held is not None else set()
        if "result" in by_file[0] and any("write_url" in asked for asked in by_file[1]):
            self.assertEqual(out.read_bytes(), store.objects["/bucket/out/return"])
            left.add(out.name)
        self.assertEqual(set(files.names()), left)

    def put(self, files: Files, body: bytes, size: int) -> None:
        file = runner._Exactly(io.BytesIO(body), size, "it shrank")
        connection, _ = runner._call("PUT", files.url("k"), "the upload", (file, size))
        connection.close()

    def test_no_part_file_is_left(self):
        files = Files(self)
        self.put(files, b"first, and more", 5)
        self.assertEqual(files.path("k").read_bytes(), b"first")
        # One that cannot be read whole says why itself, and leaves what was there.
        with self.assertRaisesRegex(runner._RetryError, "^it shrank$"):
            self.put(files, b"1234", 5)
        self.assertEqual((files.names(), files.path("k").read_bytes()), (["k"], b"first"))
        files.path("k").unlink()
        files.path("k").mkdir()
        with self.assertRaises(runner._RetryError) as caught:
            self.put(files, b"first", 5)
        told = "storage failed the upload: no answer (IsADirectoryError)"
        self.assertEqual((str(caught.exception), files.names()), (told, ["k"]))

    def test_a_part_file_of_another_is_neither_written_through_nor_removed(self):
        files = Files(self)
        files.path("behind").write_bytes(b"kept")
        files.path("k.part").symlink_to(files.path("behind"))
        with self.assertRaises(runner._RetryError) as caught:
            self.put(files, b"first", 5)
        told = "storage failed the upload: no answer (FileExistsError)"
        self.assertEqual(str(caught.exception), told)
        self.assertEqual(files.path("behind").read_bytes(), b"kept")
        self.assertEqual(files.names(), ["behind", "k.part"])

    def test_a_disk_that_fails_is_told_by_its_errors_type_with_no_path(self):
        files = Files(self)
        self.assertEqual(self.refused(files.url("missing")), "status 404")
        files.path("directory").mkdir()
        self.assertEqual(self.refused(files.url("directory")), "status 404")
        os.mkfifo(files.path("pipe"))  # opened, it would wait for a writer
        self.assertEqual(self.refused(files.url("pipe")), "status 404")
        self.assertEqual(self.refused(files.url("k") + "%00"), "no answer (ValueError)")
        files.path("file").write_bytes(b"")
        files.path("link").symlink_to(files.path("file"))
        self.assertEqual(self.refused(files.url("link")), "status 404")
        # The URL holds the name's bytes, and stands for no other name that they read as.
        files.path("\ufffd").write_bytes(b"")
        self.assertTrue(self.refused(files.url("") + "/%FF"))
        self.assertEqual(self.refused(files.url("file") + "/k"), "no answer (NotADirectoryError)")
        shutil.rmtree(files.directory)
        with self.assertRaises(runner._RetryError) as caught:
            self.put(files, b"first", 5)
        told = "storage failed the upload: no answer (FileNotFoundError)"
        self.assertEqual(str(caught.exception), told)

    def refused(self, url: str) -> str:
        with self.assertRaises(runner._RetryError) as caught:
            runner._call("GET", url, "the download")
        return str(caught.exception).removeprefix("storage failed the download: ")


INLINE = [{"name": "return", "inline": True}]
STORED = [{"name": "return", "inline": False}]


def command(agent: Agent, *argv: str) -> Attempt:
    """A task process for the command task whose command is `argv`, as the compiler writes it."""
    return agent.fork_at(json.dumps({"command": list(argv)}))


def sh(agent: Agent, script: str, inputs=(), outputs=INLINE, **start) -> Attempt:
    """A command task that runs `script`, started."""
    process = command(agent, "sh", "-c", script)
    agent.begin(process, inputs, outputs=outputs, **start)
    return process


def answered(agent: Agent, script: str, inputs=(), outputs=INLINE, **start) -> dict:
    process = sh(agent, script, inputs, outputs, **start)
    answer = process.task.hear()
    process.task.close()
    return answer


def writes(manifest: str) -> str:
    """The shell that writes `manifest`, which holds no single quote."""
    return f"printf '%s' '{manifest}' > \"$OSTRO_OUT/manifest.json\""


def outputs_of(**entries: object) -> str:
    return writes(json.dumps({"outputs": entries}))


def formats(value: str, expression: str) -> str:
    """The shell that writes a manifest whose output is `value`, a printf format of `expression`."""
    manifest = '{"outputs": {"return": {"value": ' + value + "}}}"
    return f'printf \'{manifest}\' "{expression}" > "$OSTRO_OUT/manifest.json"'


def appears(path: Path) -> str:
    """What a command wrote to `path`, waiting for the whole line."""
    deadline = time.monotonic() + WAIT
    while not (path.exists() and (text := path.read_text()).endswith("\n")):
        assert time.monotonic() < deadline, f"nothing was written to {path}"
        time.sleep(0.01)
    return text.strip()


class Secrets(unittest.TestCase):
    """What a task declares and is given with `start`. Every value is made up."""

    GIVEN: typing.ClassVar = {"db": "postgres://ann:made%2Fup@db.example.com/sales", "key": "a\nb "}

    def test_a_python_task_reads_what_it_was_given_and_nothing_else(self):
        agent = Agent(self, MODULE)
        self.assertEqual(agent.first, {"host": {"protocol": 1, "features": ["secrets"]}})
        answer = agent.run("reads_secrets", secrets=self.GIVEN)
        self.assertEqual(answer, returned(["a\nb ", "made/up", "ann"]))
        retry, reason = failure(agent.run("reads_secrets", secrets={"key": "x"}))
        self.assertEqual(
            (retry, reason),
            (
                True,
                "LookupError: the task does not declare the secret `db`: add it to the task's "
                '`secrets`, as in @task(secrets=["db"])',
            ),
        )
        _, reason = failure(agent.run("reads_secrets"))
        self.assertIn("does not declare the secret `key`", reason)

    def test_a_secret_that_is_no_connection_fails_the_task_and_is_not_quoted(self):
        _, reason = failure(
            Agent(self, MODULE).run("reads_secrets", secrets={"key": "x", "db": "x://made:up@h:z"})
        )
        self.assertIn("ValueError: the secret `db` is not a connection: it is not a", reason)
        self.assertNotIn("made", reason)

    def test_a_command_gets_files_that_are_its_users_alone_and_go_with_the_attempt(self):
        agent = Agent(self, MODULE, env={"OSTRO_SECRETS_IN": "stale"})
        script = (
            'cd "$OSTRO_SECRETS_IN"; pwd > ../out/where; ls -ld . * | cut -c1-10 > ../out/modes; '
            "cp key ../out/key; env > ../out/env; ls ../out > /dev/null; "
            f"cp -R ../out {agent.directory}/seen; " + formats('"%s"', "$(pwd -P)")
        )
        directory = answered(agent, script, secrets=self.GIVEN)["result"]["outputs"][0]["value"]
        seen = agent.directory / "seen"
        self.assertEqual((seen / "key").read_bytes(), b"a\nb ")
        self.assertEqual((seen / "modes").read_text().split(), ["drwx------"] + ["-rw-------"] * 2)
        self.assertNotIn("made", (seen / "env").read_text())
        self.assertEqual(Path(directory).name, "secrets")
        self.assertFalse(Path(directory).parent.exists())
        # Without any: not what the agent's own environment says.
        script = formats('"%s"', "${OSTRO_SECRETS_IN-none}")
        self.assertEqual(answered(agent, script), returned("none"))

    def test_outside_a_task_there_is_none(self):
        for call in (ostro.secret, ostro.connection):
            with self.assertRaisesRegex(LookupError, "only inside a running task"):
                call("crm")


class Commands(unittest.TestCase):
    """A command task: the task process starts a program and speaks for it."""

    def test_inline_values_go_in_as_files_and_come_out_of_the_manifest(self):
        agent = Agent(self, MODULE)
        script = 'n=$(cat "$OSTRO_IN/n.json"); echo "the command got $n"; '
        script += formats("%s", "$((n + 1))")
        self.assertEqual(answered(agent, script, [value("n", 41)]), returned(42))
        self.assertIn("the command got 41", (agent.directory / "output").read_text())
        record = {"name": "Zoë", "seen": [None, True, 1.5]}
        script = formats("%s", '$(cat "$OSTRO_IN/record.json")')
        self.assertEqual(answered(agent, script, [value("record", record)]), returned(record))

    def test_a_task_that_declares_no_output_needs_no_manifest(self):
        agent = Agent(self, MODULE)
        self.assertEqual(answered(agent, "true", outputs=[]), returned_nothing())
        self.assertEqual(answered(agent, outputs_of(), outputs=[]), returned_nothing())
        script = outputs_of(y={"value": 1})
        _, reason = failure(answered(agent, script, outputs=[]))
        self.assertIn("names the output `y`, which the task does not declare", reason)

    def test_the_command_is_told_its_attempt_in_the_environment(self):
        # One the agent's own environment holds is not the run's.
        agent = Agent(self, MODULE, env={"OSTRO_PARTITION": "stale"})
        asked = [
            "$OSTRO_ATTEMPT",
            "$OSTRO_IDEMPOTENCY_KEY",
            "${OSTRO_PARTITION-none}",
            "$OSTRO_IN",
            "$OSTRO_OUT",
            "$(pwd -P)",
            "$(ls -ld . | cut -c1-10)",
            "$(cat)",
            '$(ps -o pgid= -p $$ | tr -d " ")',
            "$OSTRO_CONTRACT",
        ]
        script = formats('"%s"', "|".join(asked))
        process = sh(agent, script, attempt=3, partition="2026-12-19")
        told = process.task.hear()["result"]["outputs"][0]["value"].split("|")
        process.task.close()
        attempt, key, partition, inside, out, cwd, mode, stdin, group, contract = told
        # Which form of all this it was given: a program in any language can refuse another.
        self.assertEqual(contract, "1")
        self.assertEqual((attempt, key, partition), ("3", "f/run/t", "2026-12-19"))
        directory = Path(inside).parent
        self.assertEqual((inside, out), (f"{directory}/in", f"{directory}/out"))
        self.assertTrue(directory.is_absolute())
        self.assertEqual(directory.parent.resolve(), (agent.agent_directory / "work").resolve())
        self.assertEqual(cwd, str(directory.resolve()))
        self.assertEqual((mode, stdin), ("drwx------", ""))
        # The agent's signals to the task's group reach the command.
        self.assertEqual(int(group), process.pid)
        script = formats('"%s"', "${OSTRO_PARTITION-none}")
        self.assertEqual(answered(agent, script), returned("none"))

    def test_nothing_of_the_command_runs_before_start(self):
        agent = Agent(self, MODULE)
        marker = agent.directory / "marker"
        process = command(agent, "sh", "-c", f"touch {marker}")
        self.assertEqual(process.first, {"ready": {}})
        self.assertTrue(process.task.silent(0.5))
        self.assertFalse(marker.exists())
        agent.begin(process, outputs=[])
        self.assertEqual(process.task.hear(), returned_nothing())
        self.assertTrue(marker.exists())

    def test_a_program_that_is_not_there_breaks_the_task_before_start(self):
        agent = Agent(self, MODULE)
        script = agent.directory / "not-executable"
        script.write_text("#!/bin/sh\n")
        for argv in (["ostro-no-such-program"], [str(script)], [str(agent.directory)], [""]):
            with self.subTest(argv):
                first = command(agent, *argv).first
                self.assertIn(f"`{argv[0]}` is not a program here", first["broken"]["reason"])
        for entrypoint in (
            '{"command": []}',
            '{"command": [1]}',
            '{"command": ["true", 1]}',
            '{"command": "true"}',
            '{"image": "registry.example/i@sha256:1", "command": ["true"]}',
        ):
            with self.subTest(entrypoint):
                reason = agent.fork_at(entrypoint).first["broken"]["reason"]
                self.assertIn("the entrypoint is not a command", reason)
        script.chmod(0o755)
        self.assertEqual(command(agent, str(script)).first, {"ready": {}})

    def test_a_program_that_cannot_be_started_fails_with_the_systems_error(self):
        agent = Agent(self, MODULE)
        program = agent.directory / "not-a-program"
        program.write_bytes(b"\x00\x01")
        program.chmod(0o755)
        process = command(agent, str(program))
        retry, reason = failure(agent.start(process, outputs=[]))
        self.assertTrue(retry)
        self.assertIn("OSError", reason)

    def test_each_way_of_not_answering_fails_with_its_reason(self):
        agent = Agent(self, MODULE)
        one = {"value": 1}
        no_document = 'its manifest does not parse: it is not {"outputs": {...}}'
        not_inline = 'output `return` is inline: its manifest entry is {"value": ...}'
        cases = [
            ("exit 3", "the command exited with status 3"),
            (outputs_of(**{"return": one}) + "; exit 1", "the command exited with status 1"),
            ("kill -9 $$", "the command was ended by signal 9"),
            ("true", "it wrote no manifest at $OSTRO_OUT/manifest.json"),
            (writes("{"), "its manifest does not parse: "),
            (writes("[]"), no_document),
            (writes('{"outputs": []}'), no_document),
            ('mkdir "$OSTRO_OUT/manifest.json"', "its manifest does not parse: "),
            (outputs_of(), "its manifest lacks the output `return`"),
            (
                outputs_of(**{"return": one, "y": one}),
                "its manifest names the output `y`, which the task does not declare",
            ),
            (outputs_of(**{"return": {"file": "x", "schema": {}}}), not_inline),
            (outputs_of(**{"return": 1}), not_inline),
            (
                outputs_of(**{"return": {"value": "x" * 5000}}),
                "the value of `return` is 5002 bytes of JSON, more than the 4096",
            ),
            (
                writes('{"outputs": {"return": {"value": NaN}}}'),
                "the value of `return` is not JSON",
            ),
            (
                outputs_of(**{"return": {"value": 2**63}}),
                "the value of `return` holds an integer outside the 64-bit signed range",
            ),
            (
                writes('{"outputs": {"return": {"value": ' + "[" * 900 + "]" * 900 + "}}}"),
                "the value of `return` is nested too deeply",
            ),
            (
                "printf '%s%1048576s' '{\"outputs\": {\"return\": {\"value\": 1}}}' ''"
                ' > "$OSTRO_OUT/manifest.json"',
                "bytes, more than the 1048576 one may have",
            ),
            ('mkfifo "$OSTRO_OUT/manifest.json"', "its manifest does not parse: it is not a file"),
        ]
        for script, expected in cases:
            with self.subTest(expected):
                retry, reason = failure(answered(agent, script))
                self.assertIn(expected, reason)
                self.assertTrue(retry)

    def test_the_commands_output_and_why_it_failed_are_in_the_attempts_log(self):
        agent = Agent(self, MODULE)
        agent.logs = True
        process = command(agent, "sh", "-c", "echo to stdout; echo to stderr >&2; exit 2")
        failure(agent.start(process, outputs=INLINE))
        lines = agent.log(process.id).read_text().splitlines()
        self.assertEqual(lines, ["to stdout", "to stderr", "the command exited with status 2"])
        # Whole in the log, where a secret is looked for: one that the reason's bound cut in two
        # would not be found there.
        name = "x" * (runner.LONGEST_REASON + 100)
        process = sh(agent, outputs_of(**{name: {"value": 1}}))
        _, reason = failure(agent.start(process, outputs=INLINE))
        self.assertEqual(len(reason), runner.LONGEST_REASON)
        self.assertTrue(f"`{name}`" in agent.log(process.id).read_text(), "the log has a cut one")

    def test_the_attempts_directory_is_gone_before_the_answer(self):
        agent = Agent(self, MODULE)
        work = agent.agent_directory / "work"
        answering = f"pwd > {agent.directory}/cwd; " + outputs_of(**{"return": {"value": 1}})
        for script in (answering, "exit 1"):
            process = sh(agent, script)
            process.task.hear()
            self.assertEqual(list(work.iterdir()), [], script)
            process.task.close()
        self.assertTrue((agent.directory / "cwd").read_text())

    def test_without_an_agent_directory_it_is_a_temporary_one(self):
        agent = Agent(self, MODULE, env={"OSTRO_AGENT_DIR": None})
        script = formats('"%s"', "$(pwd -P)")
        directory = Path(answered(agent, script)["result"]["outputs"][0]["value"])
        self.assertEqual(directory.parent, agent.temporary.resolve())
        self.assertFalse(directory.exists())

    def test_the_next_host_removes_what_an_earlier_one_left(self):
        first = Agent(self, MODULE)
        script = f"mkdir d; : > d/f; chmod 500 d; pwd > {first.directory}/%s; exec sleep 60"
        killed = sh(first, script % "killed")
        directory = Path(appears(first.directory / "killed"))
        sh(first, script % "living")
        living = Path(appears(first.directory / "living"))
        (first.agent_directory / "work" / "stray").write_text("")
        # Its host is gone: nobody reaps what ends now, and a task of it may live on.
        first.process.kill()
        first.process.wait(WAIT)
        os.killpg(killed.pid, signal.SIGKILL)
        self.assertTrue(directory.is_dir(), "nobody was there to remove it")

        Agent(self, MODULE, env={"OSTRO_AGENT_DIR": str(first.agent_directory)})
        left = (first.agent_directory / "work").iterdir()
        self.assertEqual([path.resolve() for path in left], [living])

    def test_the_host_removes_what_a_task_process_left_once_it_has_reaped_it(self):
        agent = Agent(self, MODULE)
        script = f"pwd > {agent.directory}/%s; exec sleep 60"
        killed = sh(agent, script % "killed")
        appears(agent.directory / "killed")
        sh(agent, script % "living")
        living = Path(appears(agent.directory / "living"))
        (directory,) = (
            path for path in (agent.agent_directory / "work").iterdir() if path.resolve() != living
        )
        os.killpg(killed.pid, signal.SIGKILL)
        agent.exited(killed.pid)
        removed(self, directory, killed.pid)
        left = (agent.agent_directory / "work").iterdir()
        self.assertEqual([path.resolve() for path in left], [living])

    def test_a_command_keeps_its_directory_while_it_acts_on_the_soft_signal(self):
        agent = Agent(self, MODULE)
        script = f"trap 'sleep 1; cp state {agent.directory}/saved; "
        script += f"echo $? > {agent.directory}/copied; exit' TERM; "
        script += f": > state; pwd > {agent.directory}/cwd; while :; do sleep 0.05; done"
        process = sh(agent, script)
        self.addCleanup(kill_group, process.pid)
        directory = Path(appears(agent.directory / "cwd"))
        # The agent's soft signal: the task process ends at once, the command acts on it.
        os.killpg(process.pid, signal.SIGTERM)
        self.assertEqual(agent.exited(process.pid), -signal.SIGTERM)
        self.assertEqual(appears(agent.directory / "copied"), "0", "its directory was gone")
        removed(self, directory, process.pid)

    def test_a_group_that_does_not_empty_leaves_the_directory_and_says_so(self):
        # The limit is the kill-after time and a margin, which `runner_short` makes none.
        env = {"OSTRO_KILL_AFTER_MS": "200"}
        agent = Agent(self, "tests.flows.runner_short", MODULE, env=env)
        process = sh(agent, f"trap '' TERM; pwd > {agent.directory}/cwd; exec sleep 60")
        self.addCleanup(kill_group, process.pid)
        directory = Path(appears(agent.directory / "cwd"))
        os.killpg(process.pid, signal.SIGTERM)
        self.assertEqual(agent.exited(process.pid), -signal.SIGTERM)
        output = agent.directory / "output"
        wait_until(self, lambda: directory.name in output.read_text(), "nothing was said of it")
        time.sleep(2 * runner.LEFT_PAUSE)  # it is said once
        self.assertTrue(directory.is_dir())
        (line,) = [line for line in output.read_text().splitlines() if directory.name in line]
        self.assertIn("still runs", line)

    def test_the_host_starts_tasks_while_a_directory_is_removed(self):
        agent = Agent(self, "tests.flows.runner_held_removal", MODULE)
        marker = agent.agent_directory / "removing"
        process = sh(agent, "true", outputs=[])
        # The task process is at its own removal, and has waited for its command.
        first = appears(marker)
        self.addCleanup((agent.agent_directory / "go").touch)  # or a removal would wait on
        (directory,) = (agent.agent_directory / "work").iterdir()
        os.killpg(process.pid, signal.SIGKILL)
        self.assertEqual(agent.exited(process.pid), -signal.SIGKILL)
        wait_until(self, lambda: appears(marker) != first, "the host removes nothing")
        remover = int(appears(marker))
        self.assertEqual(agent.run("nothing"), returned_nothing())
        self.assertTrue(directory.is_dir(), "the removal was over: nothing was shown")
        (agent.agent_directory / "go").touch()
        wait_until(self, lambda: not directory.exists(), "the directory stays")
        wait_until(self, lambda: not unreaped(remover), "the remover is not reaped")
        # Of a process that is not a task's, the agent hears nothing.
        self.assertEqual(agent.run("nothing"), returned_nothing())
        ended = [line["exited"]["pid"] for line in agent.pending if "exited" in line]
        self.assertLessEqual(set(ended), set(agent.pids))

    def test_a_directory_the_command_shut_is_removed_before_the_answer(self):
        agent = Agent(self, MODULE)
        script = "mkdir -p cache/module shut; : > cache/module/f; chmod 500 cache/module cache; "
        script += "chmod 0 shut; chmod 500 ."
        self.assertEqual(answered(agent, script, outputs=[]), returned_nothing())
        self.assertEqual(list((agent.agent_directory / "work").iterdir()), [])

    def test_the_command_holds_no_descriptor_but_the_standard_three(self):
        agent = Agent(self, MODULE)
        agent.logs = True
        program = textwrap.dedent(
            """
            import json, os
            def held(number):
                try:
                    os.fstat(number)
                except OSError:
                    return False
                return True
            found = [number for number in range(3, 1024) if held(number)]
            with open(os.environ["OSTRO_OUT"] + "/manifest.json", "w") as file:
                json.dump({"outputs": {"return": {"value": found}}}, file)
            """
        )
        process = command(agent, sys.executable, "-I", "-c", program)
        self.assertEqual(agent.start(process, outputs=INLINE), returned([]))


class CommandsByReference(unittest.TestCase):
    SCHEMA: typing.ClassVar = {"codec": "bytes", "type": {"kind": "json"}}
    BODY = b"\x00\x01 not text, no newline at the end \xff"

    def entry(self, file: str, schema: object = SCHEMA) -> str:
        return outputs_of(**{"return": {"file": file, "schema": schema}})

    def test_an_output_file_under_out_is_uploaded(self):
        agent, store = Agent(self, MODULE), Store(self)
        linked = 'mkdir "$OSTRO_OUT/d"; echo kept > "$OSTRO_OUT/d/part"; '
        linked += 'ln -s d/part "$OSTRO_OUT/link"; '
        for script, body in (
            ('printf "a,b\\n" > "$OSTRO_OUT/part"; ' + self.entry("part"), b"a,b\n"),
            (': > "$OSTRO_OUT/part"; ' + self.entry("part"), b""),
            (linked + self.entry("link"), b"kept\n"),
        ):
            process = sh(agent, script, outputs=STORED)
            answer, asked = serve(process, store)
            self.assertEqual(asked, [{"write_url": {"output": "return"}}])
            output = {"name": "return", "schema": self.SCHEMA}
            self.assertEqual(answer, {"result": {"outputs": [output]}})
            self.assertEqual(store.objects["/bucket/out/return"], body)
            process.task.close()

    def test_a_file_that_is_not_under_out_is_refused(self):
        agent = Agent(self, MODULE)
        cases = [
            ('echo x > "$OSTRO_IN/x"; ', "../in/x"),
            ("", "/etc/hosts"),
            ('ln -s /etc/hosts "$OSTRO_OUT/link"; ', "link"),
            ('ln -s /etc "$OSTRO_OUT/d"; ', "d/hosts"),
        ]
        for script, file in cases:
            with self.subTest(file):
                retry, reason = failure(answered(agent, script + self.entry(file), outputs=STORED))
                self.assertIn(f"the file `{file}` is not under its out directory", reason)
                self.assertTrue(retry)
        for script, file in (("", "missing"), ('mkfifo "$OSTRO_OUT/pipe"; ', "pipe")):
            with self.subTest(file):
                retry, reason = failure(answered(agent, script + self.entry(file), outputs=STORED))
                self.assertIn(f"it wrote no file at $OSTRO_OUT/{file}", reason)

    def test_an_output_file_that_changes_while_it_is_uploaded_fails_the_attempt(self):
        agent, store = Agent(self, MODULE), Store(self)
        still = 'echo start > "$OSTRO_OUT/part"; '
        # A writer the command leaves behind, which is what it must not do.
        growing = still + '(while :; do echo more >> "$OSTRO_OUT/part"; sleep 0.01; done) '
        growing += "> /dev/null 2>&1 & "

        def grown(part: Path) -> None:
            size = part.stat().st_size
            wait_until(self, lambda: part.stat().st_size > size, "it does not grow")

        for name, script, change in (
            ("grows", growing, grown),
            ("shrinks", still, lambda part: os.truncate(part, 1)),
        ):
            with self.subTest(name):
                marker = agent.directory / name
                script_ = f"pwd > {marker}; " + script + self.entry("part")
                process = sh(agent, script_, outputs=STORED)

                # Asked for the URL, the task process has taken the file's size already.
                def answer(message, marker=marker, change=change):
                    change(Path(appears(marker)) / "out" / "part")
                    return default_answer(store, {}, message)

                told, _ = serve(process, store, answer=answer)
                retry, reason = failure(told)
                self.assertIn("the file of output `return` changed while it was read", reason)
                self.assertTrue(retry)
                no_url_in(self, reason)
                process.task.close()

    def test_a_manifest_that_is_a_link_out_of_the_out_directory_is_refused(self):
        agent = Agent(self, MODULE)
        empty = "printf '%s' '{\"outputs\": {}}'"
        script = f'{empty} > m; ln -s ../m "$OSTRO_OUT/manifest.json"'
        retry, reason = failure(answered(agent, script, outputs=[]))
        self.assertIn("the file `manifest.json` is not under its out directory", reason)
        self.assertTrue(retry)
        # One that stays inside is a file like any other.
        script = f'{empty} > "$OSTRO_OUT/m"; ln -s m "$OSTRO_OUT/manifest.json"'
        self.assertEqual(answered(agent, script, outputs=[]), returned_nothing())

    def test_an_entry_that_the_system_or_json_cannot_take_names_the_output(self):
        agent = Agent(self, MODULE)
        cases = [
            (r'{"file": "a\u0000b", "schema": {}}', "cannot read the file of output `return`: "),
            (
                r'{"file": "x", "schema": {"s": "\ud800"}}',
                "the schema of output `return` is not JSON: ",
            ),
        ]
        for entry, expected in cases:
            with self.subTest(expected):
                script = 'echo > "$OSTRO_OUT/x"; '
                script += writes('{"outputs": {"return": ' + entry + "}}")
                retry, reason = failure(answered(agent, script, outputs=STORED))
                self.assertIn(expected, reason)
                self.assertTrue(retry)

    def test_an_entry_that_is_not_a_file_and_a_schema_is_refused(self):
        agent = Agent(self, MODULE)
        expected = 'by reference: its manifest entry is {"file": ..., "schema": {...}}'
        entries = [{"value": 1}, {"file": "x"}, {"file": 1, "schema": {}}]
        for entry in [*entries, {"file": "x", "schema": "s"}]:
            with self.subTest(entry):
                script = 'echo > "$OSTRO_OUT/x"; ' + outputs_of(**{"return": entry})
                self.assertIn(expected, failure(answered(agent, script, outputs=STORED))[1])
        schema = {"codec": "json", "type": {"kind": "enum", "values": ["x" * 17000]}}
        script = 'echo > "$OSTRO_OUT/x"; ' + self.entry("x", schema)
        retry, reason = failure(answered(agent, script, outputs=STORED))
        self.assertIn("the schema of output `return` is", reason)
        self.assertTrue(retry)

    def test_an_input_is_a_file_with_the_objects_bytes_and_what_was_said_of_it(self):
        agent, store = Agent(self, MODULE), Store(self)
        store.objects["/bucket/in/blob"] = self.BODY
        given = stored("blob", self.SCHEMA, self.BODY)
        script = 'cp "$OSTRO_IN/blob" "$OSTRO_OUT/copy"; ' + self.entry("copy")
        process = sh(agent, script, [given], STORED)
        answer, asked = serve(process, store, {"blob": "in/blob"})
        self.assertIn("result", answer)
        self.assertEqual(asked[0], {"read_url": {"input": "blob"}})
        self.assertEqual(store.objects["/bucket/out/return"], self.BODY)

        process = sh(
            agent,
            'printf \'{"outputs": {"return": {"value": %s}}}\' "$(cat "$OSTRO_IN/blob.ref.json")" '
            '> "$OSTRO_OUT/manifest.json"',
            [given],
        )
        answer, _ = serve(process, store, {"blob": "in/blob"})
        told = answer["result"]["outputs"][0]["value"]
        expected = {key: given["ref"][key] for key in ("uri", "version_id", "checksum", "size")}
        self.assertEqual(told, expected | {"schema": self.SCHEMA})

    def test_an_input_that_is_not_what_its_reference_says_fails_before_the_command_runs(self):
        agent, store = Agent(self, MODULE), Store(self)
        store.objects["/bucket/in/blob"] = self.BODY
        marker = agent.directory / "marker"
        longer = stored("blob", self.SCHEMA, self.BODY, size=3)
        shorter = stored("blob", self.SCHEMA, self.BODY, size=999)
        unreadable = stored("blob", "not json", self.BODY)
        cases = [
            (longer, True, "storage gave more than 3 bytes of input `blob`"),
            (shorter, True, "whose reference says 999"),
            (unreadable, False, "input `blob`: its stored schema does not parse"),
            (stored("../blob", self.SCHEMA, self.BODY), False, "input `../blob` is not a name"),
            (value("a/b", 1), False, "input `a/b` is not a name"),
        ]
        for given, retried, expected in cases:
            with self.subTest(expected):
                process = sh(agent, f"touch {marker}", [given], [])
                answer, _ = serve(process, store, {"blob": "in/blob"})
                retry, reason = failure(answer)
                self.assertIn(expected, reason)
                self.assertEqual(retry, retried)
                no_url_in(self, reason)
                process.task.close()
        self.assertFalse(marker.exists())


class Opening(unittest.TestCase):
    def test_an_output_is_opened_through_no_link_and_without_waiting_for_a_writer(self):
        out = Path(os.path.realpath(tempfile.mkdtemp()))
        self.addCleanup(shutil.rmtree, out, True)
        os.mkfifo(out / "pipe")
        opened: list = []
        opening = threading.Thread(
            target=lambda: opened.append(runner._open_under(out, "pipe")), daemon=True
        )
        opening.start()
        opening.join(WAIT)
        self.assertEqual(opened, [None])
        (out / "link").symlink_to("/etc/hosts")
        (out / "d").symlink_to("/etc")
        # As if each had been no link when its path was resolved, and were one by now.
        with unittest.mock.patch.object(runner.os.path, "realpath", os.path.abspath):
            for file in ("link", "d/hosts"):
                with self.subTest(file), self.assertRaises(OSError):
                    runner._open_under(out, file)


class Removal(unittest.TestCase):
    """What stays of an attempt's directory is said in one line. Nothing portable cannot be
    removed, so here the removal of a file called `stuck` is made to fail."""

    def setUp(self) -> None:
        self.agent_directory = Path(os.path.realpath(tempfile.mkdtemp()))
        self.addCleanup(shutil.rmtree, self.agent_directory, True)
        unlink = os.unlink

        def refuse(path, *args, **kwargs):
            if Path(path).name == "stuck":
                raise PermissionError(errno.EPERM, "Operation not permitted")
            unlink(path, *args, **kwargs)

        environment = {"OSTRO_AGENT_DIR": str(self.agent_directory)}
        for patch in (
            unittest.mock.patch.object(os, "unlink", refuse),
            unittest.mock.patch.dict(os.environ, environment),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def test_by_the_task_process_in_the_attempts_log(self):
        start = {"inputs": [], "outputs": [], "params": {}, "partition": None, "attempt": 1}
        said = io.StringIO()
        with contextlib.redirect_stderr(said):
            answer = runner._run_command(
                None, ["sh", "-c", ": > stuck"], "/bin/sh", start | {"idempotency_key": "k"}, False
            )
        self.assertEqual(answer, returned_nothing())
        (line,) = said.getvalue().splitlines()
        self.assertIn("/stuck", line)

    def test_a_tree_too_deep_to_remove_is_said_and_does_not_stop_the_host(self):
        # `rmtree` goes down by calling itself, which no `ignore_errors` covers.
        left = self.agent_directory / "work" / "ostro-1.deep"
        left.mkdir(parents=True)
        with unittest.mock.patch.object(shutil, "rmtree", side_effect=RecursionError):
            said = runner._discard(left)
        self.assertIn("it is nested too deeply", str(said))

    def test_by_the_host(self):
        def left_behind(name: str) -> Path:
            left = self.agent_directory / "work" / name
            (left / "d").mkdir(parents=True)
            (left / "d" / "stuck").write_text("")
            (left / "goes").write_text("")
            return left

        said = io.StringIO()
        left = left_behind("ostro-1.a")
        with contextlib.redirect_stderr(said):
            runner._empty_work()
        (line,) = said.getvalue().splitlines()
        self.assertIn(str(left / "d" / "stuck"), line)
        self.assertFalse((left / "goes").exists())

    def live_group(self) -> int:
        process = subprocess.Popen(["sleep", "60"], process_group=0)
        self.addCleanup(process.wait, WAIT)
        self.addCleanup(process.kill)
        return process.pid

    def test_a_directory_whose_group_lives_is_left_alone_until_the_time_is_up(self):
        left = self.agent_directory / "work" / "ostro-1.a"
        left.mkdir(parents=True)
        (left / "stays").write_text("")
        group = self.live_group()
        reaped = {left: (group, time.monotonic() + WAIT)}
        said = io.StringIO()
        with contextlib.redirect_stderr(said):
            runner._remove_left(None, reaped, set())
            self.assertEqual((said.getvalue(), list(reaped)), ("", [left]))
            reaped[left] = (group, 0.0)
            runner._remove_left(None, reaped, set())
        self.assertEqual(reaped, {})
        (line,) = said.getvalue().splitlines()
        self.assertIn(str(left), line)
        self.assertTrue((left / "stays").exists())

    def test_a_host_that_cannot_print_goes_on(self):
        left = self.agent_directory / "work" / "ostro-1.a"
        left.mkdir(parents=True)
        (left / "stuck").write_text("")
        full = OSError(errno.ENOSPC, "No space left on device")
        unwritable = unittest.mock.Mock(write=unittest.mock.Mock(side_effect=full))
        with contextlib.redirect_stderr(unwritable):
            runner._empty_work()
            runner._remove_left(None, {left: (self.live_group(), 0.0)}, set())
        self.assertGreaterEqual(unwritable.write.call_count, 2)


class InProcess(unittest.TestCase):
    """The runner's reading functions called in this process, where what they do can be watched."""

    @staticmethod
    def rows(n: int) -> list[bytes]:
        return [
            json.dumps(
                {"id": i, "name": f"r{i}", "day": "2026-01-01"}, separators=(",", ":")
            ).encode()
            + b"\n"
            for i in range(n)
        ]

    def test_reads_take_at_most_one_byte_past_the_references_size(self):
        rows = self.rows(5)
        size = sum(map(len, rows[:3]))
        # One byte more (a bare newline, which a row check alone would call a bad row, not a
        # body longer than its reference), and far more.
        for extra in (b"\n", b"".join(rows[3:])):
            with self.subTest(extra=extra):
                response = Watched(b"".join(rows[:3]) + extra)
                seen = []
                with self.assertRaises(runner._RetryError) as caught:
                    seen.extend(row.id for row in runner._Rows._read("rows", Row, size, response))
                self.assertIn(f"more than {size} bytes", str(caught.exception))
                self.assertEqual(seen, [0, 1, 2], "rows past the reference reached the task")
                self.assertEqual(response.reach, size + 1)
        value = b"[1,2,3]"
        for extra in (b" ", b" " * 1000):
            with self.subTest(extra=len(extra)):
                response = Watched(value + extra)
                with self.assertRaises(runner._RetryError) as caught:
                    runner._read_whole("values", response, len(value))
                self.assertIn(f"more than {len(value)} bytes", str(caught.exception))
                self.assertEqual(response.reach, len(value) + 1)
        response = Watched(value)
        self.assertEqual(runner._read_whole("values", response, len(value)), value)
        self.assertEqual(response.reach, len(value) + 1)

    def test_tables_already_opened_are_closed_when_a_later_input_fails(self):
        store = Store(self)
        store.objects["/bucket/rows"] = b"".join(self.rows(2))

        class Asked:
            def url(self, _kind: str, _field: str, name: str) -> str:
                return store.url("rows" if name == "left" else "missing")

        inputs = [
            stored("left", table_schema(Row), store.objects["/bucket/rows"]),
            stored("right", {"codec": "json", "type": describe(list[int])}, b"[1]"),
        ]
        fn = runner_tasks.joins.fn
        start = {"inputs": inputs, "attempt": 1, "idempotency_key": "k", "partition": None}
        closed = []
        original = runner._Rows.close

        def close(table) -> None:
            closed.append(table)
            original(table)

        with unittest.mock.patch.object(runner._Rows, "close", close):
            answer = runner._run(Asked(), fn, typing.get_type_hints(fn), start | {"params": {}})
        retry, reason = failure(answer)
        self.assertTrue(retry)
        self.assertIn("status 404", reason)
        self.assertEqual(len(closed), 1, "the table opened for `left` was not closed")


class LeadingOwnGroup(unittest.TestCase):
    """What a task process does first, with the system calls replaced: the host's own call that
    makes it lead its group races with the task's, and the race is too rare to hit by repetition."""

    def lead(self, setpgid, getpgid):
        with (
            unittest.mock.patch.object(os, "setpgid", setpgid),
            unittest.mock.patch.object(os, "getpgid", getpgid),
            unittest.mock.patch.object(time, "sleep") as sleep,
        ):
            runner._lead_own_group()
        return sleep

    def test_a_refusal_while_already_leading_the_group_goes_on(self):
        setpgid = unittest.mock.Mock(side_effect=PermissionError)
        sleep = self.lead(setpgid, lambda _pid: os.getpid())
        self.assertEqual(setpgid.call_count, 1)
        sleep.assert_not_called()

    def test_a_refusal_before_leading_is_tried_again_until_it_leads(self):
        setpgid = unittest.mock.Mock(side_effect=PermissionError)
        looks = iter([1, 1, os.getpid()])
        sleep = self.lead(setpgid, lambda _pid: next(looks))
        self.assertEqual(setpgid.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    def test_a_refusal_that_lasts_fails_after_a_bounded_number_of_tries(self):
        setpgid = unittest.mock.Mock(side_effect=PermissionError)
        started = time.monotonic()
        with (
            unittest.mock.patch.object(os, "setpgid", setpgid),
            unittest.mock.patch.object(os, "getpgid", lambda _pid: 1),
            self.assertRaises(PermissionError),
        ):
            runner._lead_own_group()
        self.assertEqual(setpgid.call_count, runner.GROUP_TRIES)
        self.assertLess(time.monotonic() - started, 5.0)

    def test_no_refusal_is_one_call_and_no_pause(self):
        setpgid = unittest.mock.Mock()
        getpgid = unittest.mock.Mock()
        sleep = self.lead(setpgid, getpgid)
        setpgid.assert_called_once_with(0, 0)
        getpgid.assert_not_called()
        sleep.assert_not_called()


class Watched:
    """A response body that remembers how far into it it was asked to read."""

    def __init__(self, body: bytes) -> None:
        self.body = io.BytesIO(body)
        self.reach = 0

    def asked(self, size: int | None) -> None:
        far = self.body.tell() + (size if size is not None and size >= 0 else 1 << 62)
        self.reach = max(self.reach, far)

    def readline(self, size: int = -1) -> bytes:
        self.asked(size)
        return self.body.readline(size)

    def read(self, size: int | None = None) -> bytes:
        self.asked(size)
        return self.body.read(size)


class Waits(unittest.TestCase):
    """With the runner's waits shortened by `tests.flows.runner_short`."""

    def test_a_store_that_never_answers_fails_the_task_with_retry_not_a_hang(self):
        agent = Agent(self, "tests.flows.runner_short", MODULE)
        agent.logs = True
        store = Store(self)
        store.silent = True
        process = agent.fork("gives_ref")
        agent.begin(process)
        answer, _ = serve(process, store)
        retry, reason = failure(answer)
        self.assertTrue(retry)
        self.assertIn("no answer (TimeoutError)", reason)
        no_url_in(self, reason)
        self.assertEqual(len(store.requests), 3)
        self.assertEqual(list(agent.temporary.iterdir()), [], "a temporary file was left")
        # The same on the read side.
        reads = stored("values", {"codec": "json", "type": describe(list[int])}, b"[1]")
        process = agent.fork("sums")
        agent.begin(process, [reads])
        retry, reason = failure(serve(process, store, {"values": "numbers"})[0])
        self.assertTrue(retry)
        self.assertIn("no answer (TimeoutError)", reason)
        no_url_in_output(self, agent, store)

    def test_an_agent_that_never_answers_fails_the_task_not_a_hang(self):
        agent = Agent(self, "tests.flows.runner_short", MODULE)
        process = agent.fork("gives_ref")
        agent.begin(process)
        answer, asked = serve(process, Store(self), answer=lambda _request: None)
        retry, reason = failure(answer)
        self.assertTrue(retry)
        self.assertIn("did not answer", reason)
        self.assertEqual(len(asked), 1)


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
        self.assertEqual(attempt.first["broken"]["reason"], not_loaded("tests.flows.missing"))

    def test_only_a_function_made_a_task_runs(self):
        agent = Agent(self, MODULE)
        # Annotated plain functions, as a task's is: whoever publishes a flow names its entrypoints,
        # and could name `main` of any installed package. The runner's own are no exception.
        for target in (entrypoint("not_a_task"), "__main__:_is_command"):
            with self.subTest(target):
                reason = agent.fork_at(target).first["broken"]["reason"]
                self.assertIn(
                    f"`{target}` is not a task: only functions made tasks with `task` run", reason
                )

    def test_a_task_runs_however_it_was_made_one(self):
        agent = Agent(self, MODULE)
        for name, argument, given, result in (
            ("echo_int", "value", 1, 1),
            ("tripled", "n", 2, 6),
            ("with_options", "n", 2, 2),
            ("Jobs.method", "n", 2, 2),
            ("Jobs.static", "n", 2, 2),
        ):
            with self.subTest(name):
                self.assertEqual(agent.run(name, [value(argument, given)]), returned(result))

    def test_a_module_the_host_was_not_given_is_refused_without_importing_it(self):
        # Publishing a flow must not run the top level of whatever is installed on a worker.
        module, line = "tests.flows.runner_unnamed", "runner_unnamed was imported"
        agent = Agent(self, MODULE)
        attempt = agent.fork_at(f"{module}:installed")
        self.assertEqual(attempt.first, {"broken": {"reason": not_loaded(module)}})
        self.assertNotIn(line, (agent.directory / "output").read_text())
        named = Agent(self, MODULE, module)
        self.assertEqual(named.fork_at(f"{module}:installed").first, {"ready": {}})
        self.assertIn(line, (named.directory / "output").read_text())

    def test_what_a_named_module_imported_is_loaded_too(self):
        agent = Agent(self, "tests.flows.runner_lazy")
        self.assertEqual(agent.fork("echo_int").first, {"ready": {}})

    def test_resolving_an_entrypoint_runs_no_attribute_hook(self):
        agent = Agent(self, "tests.flows.runner_lazy")
        attempt = agent.fork_at("tests.flows.runner_lazy:lazy")
        self.assertIn("AttributeError", attempt.first["broken"]["reason"])
        self.assertNotIn("module __getattr__ ran", (agent.directory / "output").read_text())


def held(log: Path) -> bool:
    """Whether a process holds the lock on this file, asked as the agent asks."""
    with log.open("rb") as file:
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


class Shipped(unittest.TestCase):
    """A task whose code comes as a file that `fork` names."""

    TASK = """
        from ostro import task

        from shipped_helper import ANSWER
        from shipped_parts.unit import UNIT

        print("shipped_flow was imported")


        @task
        def answer() -> str:
            return f"{ANSWER} {UNIT}"


        def not_a_task() -> None:
            pass
    """

    def code(self, answer: int = 1, **files: str) -> Path:
        """A file of code as `compile --code` writes it, with these files beside its own."""
        directory = Path(tempfile.mkdtemp(prefix="ostro-"))
        self.addCleanup(shutil.rmtree, directory)
        tree = {
            "shipped_flow.py": self.TASK,
            "shipped_helper.py": f"ANSWER = {answer}\n",
            "shipped_parts/__init__.py": "",
            "shipped_parts/unit.py": f'UNIT = "kg of {answer}"\n',
        } | files
        for name, text in tree.items():
            path = directory / "tree" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(textwrap.dedent(text))
        file = directory / "code.zip"
        file.write_bytes(pack(directory / "tree")[0])
        return file

    def fork(self, agent: Agent, code: Path | None, target: str = "shipped_flow:answer") -> Attempt:
        id = secrets.token_hex(16)
        fork = {"id": id, "entrypoint": target, "log": str(agent.log(id))}
        agent.host.say({"fork": fork | {"code": None if code is None else str(code)}})
        return agent.connected(id, *agent.forked(id))

    def failed(self, agent: Agent, attempt: Attempt) -> tuple[str, str]:
        """The reason of a failure that is retried, and the attempt's log."""
        retry, reason = failure(agent.start(attempt))
        self.assertTrue(retry)
        self.assertTrue(alive(attempt.pid), "it waits for its socket to close after answering")
        return reason, agent.log(attempt.id).read_text()

    def test_inv5_shipped_code_is_not_imported_before_start(self):
        agent = Agent(self)
        attempt = self.fork(agent, self.code())
        self.assertEqual(attempt.first, {"ready": {}})
        self.assertTrue(attempt.task.silent(0.5))
        line, output = "shipped_flow was imported", agent.directory / "output"
        self.assertEqual(agent.log(attempt.id).read_text(), "")
        self.assertEqual(agent.start(attempt), returned("1 kg of 1"))
        self.assertEqual(agent.log(attempt.id).read_text(), f"{line}\n")
        self.assertNotIn(line, output.read_text())
        # Not even looked at: a file that is not there is the attempt's failure, after `start`.
        missing = self.fork(agent, agent.directory / "missing.zip")
        self.assertEqual(missing.first, {"ready": {}})
        self.assertIn("FileNotFoundError", self.failed(agent, missing)[0])

    def test_two_codes_of_one_module_run_side_by_side(self):
        # A copy of another version that the worker could import, and has not, is never the one.
        agent = Agent(self, env={"PYTHONPATH": str(self.code(3))})
        first, second = self.code(1), self.code(2)
        attempts = [self.fork(agent, code) for code in (first, second, first)]
        for attempt in attempts:
            agent.begin(attempt)
        answers = [attempt.task.hear() for attempt in attempts]
        self.assertEqual(
            answers, [returned("1 kg of 1"), returned("2 kg of 2"), returned("1 kg of 1")]
        )
        # The host has none of it: without a file the module is as unknown as before.
        for unnamed in (self.fork(agent, None), agent.fork_at("shipped_flow:answer")):
            self.assertEqual(unnamed.first, {"broken": {"reason": not_loaded("shipped_flow")}})

    def test_a_module_that_the_code_lacks_is_not_taken_from_the_workers_own(self):
        # The worker could import a module of the task's name, and the task's code holds none: what
        # would run is not the version that was published.
        own = Path(tempfile.mkdtemp(prefix="ostro-"))
        self.addCleanup(shutil.rmtree, own)
        text = """
            from ostro import task

            print("the worker's own was imported")

            @task
            def answer() -> str:
                return "the worker's own"
        """
        for name in ("shipped_other.py", "shipped_package/__init__.py", "shipped_package/part.py"):
            (own / name).parent.mkdir(exist_ok=True)
            (own / name).write_text(textwrap.dedent(text))
        agent, code = Agent(self, env={"PYTHONPATH": str(own)}), self.code()
        for module in ("shipped_other", "shipped_package", "shipped_package.part"):
            with self.subTest(module):
                reason, log = self.failed(agent, self.fork(agent, code, f"{module}:answer"))
                self.assertIn(
                    f"this task's code holds no module `{module.partition('.')[0]}`", reason
                )
                self.assertNotIn("the worker's own was imported", log)

    def test_a_module_the_host_has_loaded_is_not_taken_for_the_shipped_one(self):
        old = self.code(1)
        for loaded in ("shipped_flow", "shipped_helper", "shipped_parts"):
            with self.subTest(loaded):
                agent = Agent(self, loaded, env={"PYTHONPATH": str(old)})
                reason, _ = self.failed(agent, self.fork(agent, self.code(2)))
                self.assertIn("start the worker's runner with libraries only", reason)
                self.assertIn(f"`{loaded}`", reason)

    def test_what_the_host_has_loaded_beside_the_shipped_code_is_used(self):
        agent = Agent(self, MODULE)
        code = self.code(
            **{
                "shipped_flow.py": f"""
                    from ostro import task
                    from {MODULE} import IMPORTED_IN

                    @task
                    def loaded_in() -> int:
                        return IMPORTED_IN
                """,
                # Every Python program has a module of this name: it is no reason to refuse.
                "__main__.py": "",
            }
        )
        attempt = self.fork(agent, code, "shipped_flow:loaded_in")
        self.assertEqual(agent.start(attempt), returned(agent.process.pid))

    def test_shipped_code_that_cannot_be_imported_fails_the_attempt(self):
        agent = Agent(self)
        cases = [
            ("raise ValueError('at import')  # this line", "ValueError: at import", "# this line"),
            ("import shipped_missing", "No module named 'shipped_missing'", "import shipped_m"),
            ("def broken(:", "SyntaxError", "def broken(:"),
            ("raise SystemExit(3)", "SystemExit: 3", "raise SystemExit(3)"),
        ]
        for text, expected, line in cases:
            with self.subTest(expected):
                code = self.code(**{"shipped_helper.py": text})
                reason, log = self.failed(agent, self.fork(agent, code))
                self.assertIn(expected, reason)
                self.assertIn("Traceback", log)
                self.assertIn(line, log)
                self.assertIn("from shipped_helper import ANSWER", log)

    def test_only_a_function_made_a_task_runs_from_shipped_code(self):
        agent, code = Agent(self), self.code()
        for name, expected in (
            ("not_a_task", "only functions made tasks with `task` run"),
            ("missing", "AttributeError"),
        ):
            with self.subTest(name):
                attempt = self.fork(agent, code, f"shipped_flow:{name}")
                self.assertEqual(attempt.first, {"ready": {}})
                self.assertIn(expected, self.failed(agent, attempt)[0])

    def test_logging_that_shipped_code_sets_up_at_import_stands(self):
        agent = Agent(self)
        text = """
            import logging
            from ostro import task
            {}

            @task
            def told() -> None:
                logging.getLogger("flow").info("said")
        """
        own = 'logging.basicConfig(level=logging.INFO, format="mine: %(message)s")'
        for set_up, expected in ((own, r"^mine: said\n$"), ("", r"^\S+ \S+ INFO flow: said\n$")):
            code = self.code(**{"shipped_flow.py": text.format(set_up)})
            attempt = self.fork(agent, code, "shipped_flow:told")
            self.assertEqual(agent.start(attempt), returned_nothing())
            self.assertRegex(agent.log(attempt.id).read_text(), expected)

    def test_code_that_is_no_path_fails_the_attempt(self):
        agent = Agent(self)
        for code in (5, [], False):
            with self.subTest(code):
                id = secrets.token_hex(16)
                fork = {"id": id, "entrypoint": "shipped_flow:answer", "log": str(agent.log(id))}
                agent.host.say({"fork": fork | {"code": code}})
                attempt = agent.connected(id, *agent.forked(id))
                self.assertEqual(attempt.first, {"ready": {}})
                self.assertIn("TypeError", self.failed(agent, attempt)[0])

    def test_a_task_that_changes_its_directory_still_imports_from_its_code(self):
        agent = Agent(self)
        # Deeper than the runner's own directory: from the root, `../..` would lead there as well.
        elsewhere = agent.directory.joinpath(*["d"] * 40)
        elsewhere.mkdir(parents=True)
        text = f"""
            import os
            from ostro import task

            @task
            def late() -> int:
                os.chdir({str(elsewhere)!r})
                import shipped_helper
                return shipped_helper.ANSWER
        """
        code = Path(os.path.relpath(self.code(**{"shipped_flow.py": text}), PYTHON))
        attempt = self.fork(agent, code, "shipped_flow:late")
        self.assertEqual(agent.start(attempt), returned(1))

    def test_a_command_takes_no_notice_of_code(self):
        agent = Agent(self)
        target = json.dumps({"command": ["true"]})
        attempt = self.fork(agent, agent.directory / "missing.zip", target)
        self.assertEqual(agent.start(attempt, outputs=[]), returned_nothing())


class Logs(unittest.TestCase):
    """An attempt's own file for its output."""

    def setUp(self) -> None:
        self.agent = Agent(self, MODULE)
        self.agent.logs = True

    def output(self) -> str:
        return (self.agent.directory / "output").read_text()

    def finished(self, name: str, inputs=()) -> tuple[dict, str]:
        """The task's answer, and its log once its process has ended."""
        attempt = self.agent.fork(name)
        answer = self.agent.start(attempt, inputs)
        attempt.task.close()
        self.agent.exited(attempt.pid)
        return answer, self.agent.log(attempt.id).read_text()

    def test_all_that_a_task_and_its_subprocess_write_lands_in_its_log(self):
        before = self.output()
        answer, log = self.finished("talk")
        self.assertEqual(answer, returned_nothing())
        *printed, told = log.splitlines()
        self.assertEqual(
            printed,
            [
                "printed by the task",
                "a subprocess said",
                "and complained",
                "written to descriptor 1",
            ],
        )
        self.assertRegex(told, r"^\d{4}-\d\d-\d\d [\d:,]+ INFO tests\.talk: told by logging$")
        self.assertEqual(self.output(), before, "some of it went where the host's output goes")

    def test_a_failing_task_leaves_its_traceback_in_its_log(self):
        answer, log = self.finished("fail", [value("message", "no rows")])
        self.assertEqual(failure(answer), (True, "ValueError: no rows"))
        self.assertTrue(log.startswith("Traceback (most recent call last):\n"), log)
        self.assertIn("runner_tasks.py", log)
        self.assertTrue(log.endswith("ValueError: no rows\n"), log)
        # One that never starts says why too.
        attempt = self.agent.fork("no_such_function")
        self.assertIn("AttributeError", attempt.first["broken"]["reason"])
        self.assertIn("AttributeError", self.agent.log(attempt.id).read_text())

    def test_a_line_that_is_not_whole_comes_before_the_traceback(self):
        _, log = self.finished("fail_within_a_line")
        self.assertTrue(log.startswith("50%Traceback (most recent call last):\n"), log)

    def test_a_log_removed_before_it_was_locked_is_not_used(self):
        """The agent removes the log of an attempt it has given up. A lock on a file without a name
        would tell the next agent nothing."""
        done = self.redirected(
            """
            log = tempfile.mkdtemp() + "/log"
            with mock.patch.object(runner.fcntl, "flock", lambda *_: os.unlink(log)):
                print(runner._write_to(log), file=sys.stderr)
            os.rmdir(os.path.dirname(log))
            """,
            stdout=subprocess.PIPE,
        )
        self.assertEqual((done.stderr, done.returncode), ("False\n", 0))
        self.assertIn("a task's output stays in this file", done.stdout)

    def test_a_log_that_cannot_be_used_costs_nothing_when_the_reason_cannot_be_told(self):
        with Path(os.devnull).open("rb") as unwritable:
            done = self.redirected(
                """
                print(runner._write_to("/nonexistent/log"), file=sys.stderr)
                sys.stdout.reconfigure(line_buffering=True)
                """,
                stdout=unwritable,
            )
        self.assertEqual((done.stderr, done.returncode), ("False\n", 0))

    @staticmethod
    def redirected(script: str, stdout) -> subprocess.CompletedProcess:
        script = (
            "import os, sys, tempfile\nfrom unittest import mock\nfrom ostro import runner\n"
            + (textwrap.dedent(script))
        )
        return subprocess.run(
            [sys.executable, "-c", script],
            cwd=PYTHON,
            stdout=stdout,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )

    def test_a_task_without_a_stderr_still_reports_its_failure(self):
        answer, _ = self.finished("fail_with_stderr_closed")
        self.assertEqual(failure(answer), (True, "ValueError: said without a stderr"))

    def test_inv9_the_log_is_locked_while_the_task_or_what_it_started_lives(self):
        attempt = self.agent.fork("leave_a_process")
        log = self.agent.log(attempt.id)
        self.assertTrue(held(log), "not held once the task is ready to start")
        left = self.agent.start(attempt)["result"]["outputs"][0]["value"]
        try:
            attempt.task.close()
            self.agent.exited(attempt.pid)
            self.assertTrue(alive(left))
            self.assertTrue(held(log), "not held by the process that the task left")
        finally:
            os.kill(left, signal.SIGKILL)
        deadline = time.monotonic() + WAIT
        while held(log):
            self.assertLess(time.monotonic(), deadline, "held by nobody that is known")
            time.sleep(0.01)

    def test_a_task_keeps_no_other_descriptor_of_its_log(self):
        found = self.agent.run("descriptors")["result"]["outputs"][0]["value"]
        self.assertEqual(found.count("socket"), 1, found)
        self.assertLessEqual(set(found), {"socket", "null"}, found)

    def test_a_task_whose_log_cannot_be_used_runs_and_prints_where_the_host_does(self):
        # A directory in its place, and a lock that another holds.
        for case in ("a directory", "locked"):
            with self.subTest(case=case), contextlib.ExitStack() as stack:
                id = secrets.token_hex(16)
                log = self.agent.log(id)
                if case == "locked":
                    fcntl.flock(stack.enter_context(log.open("wb")), fcntl.LOCK_EX)
                else:
                    log.mkdir()
                fork = {"id": id, "entrypoint": entrypoint("talk"), "log": str(log)}
                before = self.output()
                self.agent.host.say({"fork": fork})
                attempt = self.agent.connected(id, *self.agent.forked(id))
                self.assertEqual(self.agent.start(attempt), returned_nothing())
                printed = self.output().removeprefix(before)
                self.assertIn("a task's output stays in this file", printed)
                self.assertIn("printed by the task\n", printed)

    def test_without_a_log_nothing_is_added_to_what_a_task_prints(self):
        self.agent.logs = False
        before = self.output()
        self.assertEqual(self.agent.run("talk"), returned_nothing())
        failure(self.agent.run("fail", [value("message", "no rows")]))
        printed = self.output().removeprefix(before)
        self.assertEqual(
            printed,
            "printed by the task\na subprocess said\nand complained\nwritten to descriptor 1\n",
        )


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

    def test_a_commands_group_ends_when_its_socket_closes(self):
        agent = Agent(self, MODULE)
        # One whose command runs still, and one whose command left a process behind.
        running = sh(agent, f"echo $$ > {agent.directory}/running; exec sleep 60")
        script = f"sleep 60 > /dev/null 2>&1 & echo $! > {agent.directory}/left"
        answered_ = sh(agent, script, outputs=[])
        self.assertEqual(answered_.task.hear(), returned_nothing())
        for name, process in (("running", running), ("left", answered_)):
            with self.subTest(name):
                pid = int(appears(agent.directory / name))
                self.assertTrue(alive(pid))
                process.task.close()
                self.assertEqual(agent.exited(process.pid), -signal.SIGKILL)
                wait_until(self, lambda pid=pid: not alive(pid), "it outlived its task process")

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
