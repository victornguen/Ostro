"""`ostro run`: what it says of each fact, what it asks of the core, what it refuses, and the order
in which it ends what it started. The core and the worker are stand-ins here, scripts that say what
the test tells them to and write down what happened to them. The real ones are in the end-to-end
tests, `crates/server/tests/local_run.rs`.
"""

import contextlib
import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from ostro import local
from ostro.__main__ import main

FLOWS = "tests.flows.local_run"
TOKEN = {"run": 1, "task": 0, "attempt": 1, "nonce": 2**64 - 1}

# Prints `facts`, and `cancelled` once it hears `cancel`. With `refusal` it says that and ends.
CORE = """
    import json, os, signal, sys, time
    from pathlib import Path
    here = Path(__file__).parent
    play = json.loads((here / "play.json").read_text())
    def note(text):
        with (here / "events").open("a") as events:
            events.write(f"core: {text}\\n")
    note("started " + " ".join(sys.argv[1:2] + sys.argv[3:4]))
    (here / "request").write_bytes(Path(sys.argv[4]).read_bytes())
    (here / "directory").write_text(str(Path(sys.argv[2]).parent))
    (here / "core.env").write_text(json.dumps(dict(os.environ)))
    if "refusal" in play:
        print(play["refusal"], file=sys.stderr)
        sys.exit(1)
    if play.get("interrupts"):  # the supervisor, which has not heard yet where it listens
        os.kill(os.getppid(), signal.SIGINT)
        time.sleep(0.3)
    print(json.dumps({"listening": "unix:/the/socket"}), flush=True)
    def tell(facts):
        for seq, fact in enumerate(facts, 1):
            if fact["kind"] == "task_succeeded":  # the worker has printed by then, as a real one
                for _ in range(1000):
                    if (here / "printed").exists():
                        break
                    time.sleep(0.01)
            print(json.dumps({"seq": seq, "fact": fact}), flush=True)
    tell(play["facts"])
    if play.get("ends"):
        sys.exit(1)
    for line in sys.stdin:
        note(line.strip())
        tell(play.get("cancelled", []))
    note("input ended")
"""
# Writes `log` to the file of the attempt, then waits for the end of its input.
WORKER = """
    import fcntl, json, os, subprocess, sys, time
    from pathlib import Path
    here = Path(__file__).parent
    play = json.loads((here / "play.json").read_text())
    def note(text):
        with (here / "events").open("a") as events:
            events.write(f"worker: {text}\\n")
    def locked(path):
        with path.open("rb") as file:
            try:
                fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
        return False
    (here / "worker.env").write_text(json.dumps(dict(os.environ)))
    (here / "worker.argv").write_text(json.dumps(sys.argv[1:]))
    logs = Path(os.environ["OSTRO_AGENT_DIR"]) / "logs"
    logs.mkdir(parents=True)
    (logs / f"1_0_1_{2**64 - 1}").write_text(play.get("log", ""))
    for name, text in play.get("objects", {}).items():  # None: a directory, a list: a link
        (logs.parent / "objects").mkdir(exist_ok=True)
        if text is None:
            (logs.parent / "objects" / name).mkdir()
        elif isinstance(text, list):
            (logs.parent / "objects" / name).symlink_to(*text)
        else:
            (logs.parent / "objects" / name).write_text(text)
    (here / "printed").touch()
    if play.get("orphan"):  # it holds the lock that a runner's process does
        left = "import fcntl, sys, time; fcntl.flock(1, fcntl.LOCK_EX); time.sleep(1); "
        left += "print('orphan: gone', file=open(sys.argv[1], 'a'))"
        with (logs.parent / "processes").open("ab") as output:
            subprocess.Popen([sys.executable, "-c", left, here / "events"], stdout=output)
            for _ in range(1000):
                if locked(logs.parent / "processes"):
                    break
                time.sleep(0.01)
    if play.get("dies"):
        print("no room", file=sys.stderr)
        sys.exit(1)
    sys.stdin.read()
    note("input ended")
    if play.get("deaf"):
        time.sleep(60)
    time.sleep(0.2)
    note("gone")
"""


def created(**more):
    return {
        "kind": "run_created", "at": 1000, "run": 1, "flow": "fails", "version": "v", "key": "k",
        "partition": None, "generation": 1, "params": {}, "trigger": "manual", **more,
    }  # fmt: skip


READY = {"kind": "task_ready", "at": 1000, "run": 1, "task": 0}
ASSIGNED = {"kind": "task_assigned", "at": 1000, "token": TOKEN, "agent": "local"}
RUNNING = {"kind": "task_running", "at": 1000, "run": 1, "task": 0}
SUCCEEDED = {"kind": "task_succeeded", "at": 1250, "token": TOKEN, "outputs": []}
CANCELLED = {"kind": "task_cancelled", "at": 2000, "run": 1, "task": 0}
STARTED = [created(), READY, ASSIGNED, RUNNING]


def finished(end):
    return {"kind": "run_finished", "at": 4500, "run": 1, "end": end}


class Stage(unittest.TestCase):
    """A directory with the two stand-ins, which `OSTRO_BIN` names, and a temporary directory of the
    test's own, which has to be empty at its end."""

    def setUp(self):
        stage = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(stage.cleanup)
        self.bin = Path(stage.name) / "bin"
        self.temp = Path(stage.name) / "t"
        for directory in (self.bin, self.temp):
            directory.mkdir()
        for name, text in (("ostro-server", CORE), ("ostro-agent", WORKER)):
            (self.bin / f"{name}.py").write_text(textwrap.dedent(text))
            program = self.bin / name
            program.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$0.py" "$@"\n')
            program.chmod(0o755)
        self.play(facts=[*STARTED, SUCCEEDED, finished("succeeded")])
        environment = {"OSTRO_BIN": str(self.bin), "TMPDIR": str(self.temp)}
        for patch in (
            mock.patch.dict(os.environ, environment),
            mock.patch.object(tempfile, "tempdir", None),
        ):
            patch.start()
            self.addCleanup(patch.stop)
        self.said = []
        self.addCleanup(lambda: self.assertEqual(list(self.temp.iterdir()), []))

    def play(self, **play):
        (self.bin / "play.json").write_text(json.dumps(play))

    def events(self):
        events = self.bin / "events"
        return events.read_text().splitlines() if events.exists() else []

    def execute(self, flow="fails", params=None, partition=None, say=None, **more):
        say = say or self.said.append
        return local.execute(FLOWS, flow, params or {}, partition, say, **more)

    def refused(self, *args, **kwargs):
        with self.assertRaises(local.LocalError) as caught:
            self.execute(*args, **kwargs)
        return str(caught.exception)

    def command(self, *argv):
        """Its status, standard output and standard error."""
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            status = main(["run", *argv])
        return status, out.getvalue(), err.getvalue()


class Telling(unittest.TestCase):
    def test_each_fact_is_said_in_one_line(self):
        failed = {"kind": "task_failed", "at": 1100, "run": 1, "task": 0, "cause": "user"}
        second = {**ASSIGNED, "token": {**TOKEN, "attempt": 2}}
        value = {"name": "return", "value": {"inline": {"n": 6}}}
        nothing = {"name": "return", "value": {"inline": None}}
        table = {
            "name": "return",
            "value": {
                "ref": {
                    "uri": "local://artifacts/test/f/1/a/2-7/return",
                    "version_id": "17", "checksum": "etag:17-4096", "size": 4096,
                    "schema": {"codec": "jsonl", "type": {"kind": "table", "columns": {}}},
                },
            },
        }  # fmt: skip
        rows = [
            ({"kind": "feature_enabled", "at": 1, "feature": "failure-cause"}, None),
            ({"kind": "limit_set", "at": 1, "name": "l", "capacity": 1}, None),
            ({"kind": "flow_registered", "at": 1, "flow": {}}, None),
            ({"kind": "flow_activated", "at": 1, "flow": "f", "version": "v"}, None),
            (
                created(params={"n": 3, "who": "me"}, partition="2026-12-17T03:00:00Z"),
                'run of fails (k): n=3, who="me"; partition 2026-12-17T03:00:00Z',
            ),
            (created(), "run of fails (k): no parameters; no partition"),
            ({"kind": "run_started", "at": 1000, "run": 1}, None),
            (READY, None),
            (ASSIGNED, None),
            (
                {"kind": "assignment_abandoned", "at": 1000, "run": 1, "task": 0},
                "a#1 did not start in time, and is given to the worker again",
            ),
            (RUNNING, "a#1 started"),
            (
                {**failed, "retry_at": 61100, "reason": "ValueError: one\n  two"},
                "a#1 failed after 0.10 s: ValueError: one two; attempt 2 in 1 min",
            ),
            (second, None),
            # Refused before it ran, so there is no time to tell.
            (
                {**failed, "cause": "infra", "retry_at": 1100, "reason": "no disk"},
                "a#2 failed (the worker's failure, not the task's): no disk; "
                "attempt 3 follows at once",
            ),
            (RUNNING, "a#2 started"),
            (
                {
                    "kind": "attempt_suspected", "at": 3500, "run": 1, "task": 0,
                    "retry_at": None,
                },
                "a#2 failed after 2.50 s: the worker stopped renewing it",
            ),
            (RUNNING, "a#2 started"),
            ({**SUCCEEDED, "outputs": [value]}, 'a#2 succeeded after 0.25 s: {"n": 6}'),
            ({**SUCCEEDED, "outputs": []}, "a#2 succeeded"),
            ({**SUCCEEDED, "outputs": [nothing]}, "a#2 succeeded: null"),
            ({**SUCCEEDED, "outputs": [table]}, "a#2 succeeded: a reference to 4096 bytes"),
            ({**failed, "retry_at": None}, "a#2 failed: no reason given"),
            (
                {"kind": "task_skipped", "at": 1, "run": 1, "task": 1, "reason": "upstream_failed"},
                "b skipped: a task before it did not succeed",
            ),
            (
                {"kind": "task_skipped", "at": 1, "run": 1, "task": 2, "reason": "not_taken"},
                "c skipped: the tasks before it do not meet its rule",
            ),
            ({"kind": "run_cancelling", "at": 1, "run": 1}, "the run is being cancelled"),
            (
                {"kind": "task_cancelling", "at": 1, "run": 1, "task": 0},
                "a#2 is being stopped",
            ),
            (CANCELLED, "a#2 cancelled"),
            ({"kind": "a_newer_kind", "at": 1}, "(a_newer_kind)"),
            (finished("cancelled"), "run cancelled after 3.50 s: 1 cancelled, 2 skipped"),
        ]  # fmt: skip
        story = local._Story(["a", "b", "c"])
        for fact, line in rows:
            self.assertEqual(story.line(fact), line, fact)
        self.assertEqual(story.end, "cancelled")

    def test_only_the_name_is_said_of_a_parameter_that_is_not_to_be_shown(self):
        story = local._Story(["a"], hidden={"password"})
        said = story.line(created(params={"password": "zq9977", "n": 3}))
        self.assertEqual(said, "run of fails (k): password (not shown), n=3; no partition")

    def test_a_long_value_is_cut_and_its_length_given(self):
        said = local._short("x" * 500)
        self.assertEqual(said, '"' + "x" * 199 + "... (502 characters, all of them with --json)")

    def test_a_file_is_followed_by_whole_lines_and_read_anew_once_it_was_emptied(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "log"
            tail = local._Tail(path)
            self.assertEqual(tail.read(), [])
            path.write_bytes(b"one\ntw")
            self.assertEqual(tail.read(), ["one"])
            path.write_bytes(b"one\ntwo\n\xffthree")
            self.assertEqual(tail.read(), ["two"])
            path.write_bytes(b"new\n")
            self.assertEqual(tail.read(), ["\ufffdthree", "new"])
            path.write_bytes(b"new\n" + b"y" * (3 * local.PIECE) + b"\nlast")
            self.assertEqual("".join(tail.drain()), "y" * (3 * local.PIECE) + "last")
            self.assertEqual(list(tail.drain()), [])


class Leftovers(unittest.TestCase):
    """Which groups of a dead worker's are ended. `ostro.runner` leads one for each attempt."""

    # Leads a session, as the worker does, starts a group for each letter, says their ids, and ends
    # with its input. A group of `m` loses its leader, which leaves a member behind.
    SESSION = """if True:
        import os, subprocess, sys
        member = "import subprocess, sys; subprocess.Popen(['sleep', '60'], stdout=2)"
        for kind in sys.argv[1]:
            argv = [sys.executable, "-c", member] if kind == "m" else ["sleep", "60"]
            leader = subprocess.Popen(argv, process_group=0)
            if kind == "m":
                leader.wait()
            print(leader.pid)
        print(os.getpid(), flush=True)
        sys.stdin.read()
    """

    def session(self, groups):
        child = subprocess.Popen(
            [sys.executable, "-c", self.SESSION, groups],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, start_new_session=True,
        )  # fmt: skip
        self.addCleanup(child.communicate)
        *led, session = [int(child.stdout.readline()) for _ in range(len(groups) + 1)]
        for group in led:
            self.addCleanup(os.killpg, group, signal.SIGKILL)
        return led, session

    def test_only_a_group_that_a_record_names_and_the_worker_started_is_found(self):
        (host, whole, member, unrecorded, reused, follows), worker = self.session("wwmwww")
        (foreign,), _ = self.session("w")
        with tempfile.TemporaryDirectory() as directory:
            agent = Path(directory)
            (agent / "running").mkdir()

            def process(pid, started=None, leads_group=True):
                started = started or local._processes().get(pid, (0, "then"))[1]
                return {"pid": pid, "started": started, "leads_group": leads_group}

            (agent / "host").write_text(json.dumps(process(host)))
            records = {
                "1_0_1_7": process(whole),
                "1_1_1_7": process(member),
                "1_2_1_7": process(reused, started="another time"),
                "1_3_1_7": process(follows, leads_group=False),
                "1_4_1_7": process(foreign),
                "1_5_1_7": process(os.getpgid(0)),
            }
            for name, recorded in records.items():
                record = {"key": [int(part) for part in name.split("_")], "process": recorded}
                (agent / "running" / name).write_text(json.dumps(record))
            (agent / "running" / "1_6_1_7.part").write_text('{"key": [1,')  # it died writing it
            others = ["[1]", "7", '{"process": 7}', '{"process": {"pid": 1}}', "null"]
            for at, other in enumerate(others):  # JSON, but no record
                (agent / "running" / f"2_{at}_1_7").write_text(other)
            self.assertCountEqual(local._recorded(agent, worker), [host, whole, member])
            self.assertNotIn(unrecorded, local._recorded(agent, worker))
            for group in (host, whole):
                self.assertEqual(local._processes()[group][0], group)


class Asking(Stage):
    """What the core is asked for."""

    def request(self):
        return json.loads((self.bin / "request").read_text())

    def test_the_run_is_followed_to_its_end_and_given_back_as_data(self):
        self.play(facts=[*STARTED, SUCCEEDED, finished("succeeded")], log="one\ntwo")
        ended = self.execute()
        self.assertEqual((ended.end, ended.tasks), ("succeeded", ["breaks", "never"]))
        self.assertEqual(ended.facts, [*STARTED, SUCCEEDED, finished("succeeded")])
        # What it printed comes before its end, the last line too, though that has no end.
        self.assertEqual(
            self.said,
            [
                "note: every feature of the core is on here; a cluster may have fewer",
                "run of fails (k): no parameters; no partition",
                "breaks#1 started",
                "breaks#1 | one",
                "breaks#1 | two",
                "breaks#1 succeeded after 0.25 s",
                "run succeeded after 3.50 s: 1 succeeded",
            ],
        )

    def test_the_partition_is_the_cores_to_read(self):
        self.execute(partition="2026-12-17")
        self.assertEqual(self.request(), {"params": {}, "partition": "2026-12-17"})

    def test_parameters_come_from_a_file_and_from_options_which_win(self):
        file = self.bin / "params.json"
        file.write_text('{"name": "file", "times": 7}')
        status, _, _ = self.command(
            f"{FLOWS}:succeeds", "--params", str(file), "--param", "name=1=2", "--param", "more=x"
        )
        self.assertEqual(status, 0)
        params = {"name": "1=2", "times": 7, "more": "x"}
        self.assertEqual(self.request(), {"params": params, "partition": None})

    def test_a_value_from_a_file_is_not_said_and_one_from_an_option_is(self):
        file = self.bin / "params.json"
        file.write_text('{"password": "zq9977", "n": 1}')
        self.play(facts=[created(params={"password": "zq9977", "n": 2}), finished("succeeded")])
        argv = [f"{FLOWS}:fails", "--params", str(file), "--param", "n=2"]
        status, out, err = self.command(*argv)
        self.assertEqual((status, err), (0, ""))
        self.assertIn("run of fails (k): password (not shown), n=2; no partition\n", out)
        self.assertNotIn("zq9977", out)
        # The facts are the core's own, whole.
        _, out, err = self.command(*argv, "--json")
        self.assertIn("zq9977", out)
        self.assertNotIn("zq9977", err)

    def test_what_a_task_prints_cannot_pass_for_the_commands_own_lines(self):
        ran = "\x1b[2Jreal\rrun succeeded after 1.00 s: 1 succeeded\ta\x7f\x9bb\u00e9"
        failed = {"kind": "task_failed", "at": 1100, "run": 1, "task": 0, "cause": "user"}
        failed |= {"retry_at": None, "reason": "a\x1b[1Ab"}
        self.play(facts=[*STARTED, SUCCEEDED, failed, finished("failed")], log=f"{ran}\n")
        lines: list[str] = []
        self.execute(raw=lines.append)
        self.assertIn(
            "breaks#1 | \\x1b[2Jreal\\rrun succeeded after 1.00 s: 1 succeeded\ta\\x7f\\x9bb\u00e9",
            self.said,
        )
        self.assertIn("breaks#1 failed: a\\x1b[1Ab", self.said)
        self.assertIn(failed, [json.loads(line)["fact"] for line in lines])

    def test_an_option_is_read_by_the_type_of_its_parameter(self):
        def read(kind, text):
            return local._value({"type": kind}, "p", text)

        for kind in ("str", "date", "datetime", "decimal"):
            self.assertEqual(read({"kind": kind}, "12.50"), "12.50")
        self.assertEqual(read({"kind": "int"}, "3"), 3)
        self.assertEqual(read({"kind": "list", "item": {"kind": "int"}}, "[1, 2]"), [1, 2])
        self.assertEqual(read({"kind": "enum", "values": ["red", 2]}, "red"), "red")
        self.assertEqual(read({"kind": "enum", "values": ["red", 2]}, "2"), 2)
        optional = {"kind": "optional", "of": {"kind": "str"}}
        self.assertEqual((read(optional, "null"), read(optional, "7")), (None, "7"))
        with self.assertRaisesRegex(local.LocalError, "parameter `p`: `x` is not JSON, and .* int"):
            read({"kind": "int"}, "x")

    def test_what_a_developer_may_not_expect_is_noted(self):
        ir = {"id": "f", "params": {"n": {}}, "schedule": {"every": {}}}
        notes = "\n".join(local._notes(ir, {"m": 1}, None))
        self.assertIn("`f` declares no parameter `m`", notes)
        self.assertIn("`f` has a schedule", notes)
        self.assertIn("gets the defaults", "\n".join(local._notes(ir, {"n": 1}, "2026-12-17")))
        self.assertEqual(len(list(local._notes({**ir, "schedule": None}, {"n": 1}, None))), 1)

    def test_the_agent_gets_no_ostro_setting_but_the_command_list(self):
        inherited = {
            "OSTRO_COMMANDS": "mine.sh", "OSTRO_S3_BUCKET": "logs", "OSTRO_CAPACITY": "1",
            "OSTRO_E2E_GO": "x", "MINE": "kept",
        }  # fmt: skip
        with mock.patch.dict(os.environ, inherited):
            self.execute()

        def settings(name):
            environment = json.loads((self.bin / name).read_text())
            self.assertEqual(environment["MINE"], "kept")
            return {name: text for name, text in environment.items() if name.startswith("OSTRO_")}

        directory = (self.bin / "directory").read_text()
        self.assertEqual(settings("core.env"), {"OSTRO_COMMANDS": "mine.sh"})
        # With a trace of its calls the core's refusal would be a page long.
        environment = json.loads((self.bin / "core.env").read_text())
        self.assertEqual(environment["RUST_LIB_BACKTRACE"], "0")
        self.assertEqual(
            settings("worker.env"),
            {
                "OSTRO_COMMANDS": "mine.sh",
                "OSTRO_AGENT": "local",
                "OSTRO_AGENT_DIR": f"{directory}/a",
                "OSTRO_SERVERS": "unix:/the/socket",
                "OSTRO_POOL": "local",
                "OSTRO_KEEP_LOGS": "yes",
                "OSTRO_STOP_WITH_STDIN": "yes",
                "OSTRO_LOCAL_STORAGE": "yes",
            },
        )
        argv = json.loads((self.bin / "worker.argv").read_text())
        self.assertEqual(argv, [sys.executable, "-m", "ostro.runner", FLOWS])

    def test_the_settings_for_secrets_go_to_the_worker_alone(self):
        inherited = {
            "OSTRO_SECRETS": "env", "OSTRO_SECRETS_DIR": "/a", "OSTRO_SECRETS_EXEC": "/b",
            "OSTRO_SECRET_TESTS__CRM": "made-up",
        }  # fmt: skip

        def seen(name):
            environment = json.loads((self.bin / name).read_text())
            return {name: text for name, text in environment.items() if "SECRET" in name}

        with mock.patch.dict(os.environ, inherited):
            self.execute()
            self.assertEqual((seen("core.env"), seen("worker.env")), ({}, inherited))
            # A test's own secrets and no others, in files that are gone after it.
            self.execute(secrets={"crm": "made-up"})
        directory = f"{(self.bin / 'directory').read_text()}/secrets"
        self.assertEqual(
            seen("worker.env"), {"OSTRO_SECRETS": "file", "OSTRO_SECRETS_DIR": directory}
        )
        self.assertFalse(Path(directory).exists())
        for name in ("../crm", "Crm", ""):
            with self.assertRaisesRegex(local.LocalError, "is not the name of a secret"):
                self.execute(secrets={name: "x"})

    def test_a_flow_with_secrets_is_not_started_if_nothing_says_where_they_are(self):
        # Its worker would not take the task, which would wait for ever.
        args = ("tests.flows.with_secrets", "reads_secrets", {}, None, self.said.append)
        with mock.patch.dict(os.environ, {"OSTRO_SECRET_SALES__CRM": "made-up"}):
            for setting in ({}, {"OSTRO_SECRETS": ""}):
                with (
                    mock.patch.dict(os.environ, setting),
                    self.assertRaises(local.LocalError) as caught,
                ):
                    local.execute(*args)
                self.assertEqual(
                    str(caught.exception),
                    "`reads_secrets` declares secrets, in the task `extract`, and OSTRO_SECRETS is "
                    "not set: it says where the worker reads them (`env`, `file` or `exec`; "
                    "ostro-agent --help has what each needs)",
                )
        self.assertEqual((self.events(), self.said), ([], []))
        with mock.patch.dict(os.environ, {"OSTRO_SECRETS": "env"}):
            local.execute(*args)
        local.execute(*args, secrets={})
        self.assertEqual(sum("core: started" in event for event in self.events()), 2)

    def test_a_flow_that_passes_values_by_reference_is_started(self):
        self.assertEqual(self.execute("references").end, "succeeded")
        self.assertEqual(self.events()[0], "core: started local references")

    def test_with_json_standard_output_has_the_cores_lines_alone(self):
        status, out, err = self.command(f"{FLOWS}:fails", "--json")
        self.assertEqual(status, 0)
        facts = [*STARTED, SUCCEEDED, finished("succeeded")]
        lines = [json.dumps({"seq": seq, "fact": fact}) for seq, fact in enumerate(facts, 1)]
        self.assertEqual(out.splitlines(), lines)
        self.assertIn("breaks#1 started\n", err)


class Refusing(Stage):
    def test_a_missing_binary_is_named(self):
        (self.bin / "ostro-agent").unlink()
        said = self.refused()
        self.assertIn(f"`ostro-agent` is not in {self.bin}, which OSTRO_BIN names: build it", said)
        with mock.patch.dict(os.environ, {"PATH": str(self.bin)}):
            del os.environ["OSTRO_BIN"]
            self.assertIn("`ostro-agent` is not on PATH: build it", self.refused())
        self.assertEqual(self.events(), [])

    def test_the_cores_refusal_is_one_line_in_its_own_words(self):
        words = "Error: the request in /x\n\nCaused by:\n    0: it is wrong\n    1: 3: at the end"
        self.play(refusal=f"INFO a line of its log\n{words}")
        self.assertEqual(self.refused(), "the request in /x: it is wrong: 3: at the end")
        self.assertEqual(self.events(), ["core: started local fails"])
        self.play(refusal="Error: `f`: x\n\nCaused by:\n    2 runs are due: name one")
        self.assertEqual(self.refused(), "`f`: x: 2 runs are due: name one")
        self.play(refusal="killed")
        self.assertEqual(self.refused(), "the core ended. Its log ends with\nkilled")
        # The directory above the run's is at fault, and the developer never chose it.
        parent = self.temp.resolve()
        self.play(refusal=f"Error: other users can write in {parent}, and so decide")
        self.assertRegex(self.refused(), "and so decide.*: set TMPDIR to another$")

    def test_a_flow_or_module_that_is_not_there_is_named(self):
        self.assertIn(f"`{FLOWS}` has no flow `nope`: it has fails, ", self.refused("nope"))
        for module in ("nowhere", "tests.flows.nowhere"):
            status, _, err = self.command(module)
            self.assertEqual(status, 2)
            self.assertIn(f"ostro run: there is no module `{module}` in this directory", err)

    def test_a_flow_that_does_not_compile_is_refused_in_the_compilers_words(self):
        (self.bin / "broken_flow.py").write_text(
            "from ostro import flow, task\n@task\ndef t(n):\n    pass\n"
            "@flow(namespace='x')\ndef broken_flow():\n    t(1)\n"
        )
        with mock.patch.dict(os.environ, {"PYTHONPATH": f"{self.bin}{os.pathsep}{Path.cwd()}"}):
            status, _, err = self.command("broken_flow")  # the module's name is the flow's too
        self.assertEqual(status, 2)
        self.assertIn("ostro run: `broken_flow` does not compile:\nflow `broken_flow`, task", err)
        self.assertNotIn("Traceback", err)

    def test_what_is_no_parameter_is_refused(self):
        self.assertIn("the parameters are not JSON", self.refused(params={"n": float("nan")}))
        self.assertIn("64-bit", self.refused(params={"n": 2**64}))
        for argv, words in (
            (["--param", "n"], "--param n: write it as NAME=VALUE"),
            (["--params", str(self.bin / "none")], "No such file"),
            (["--params", str(self.bin / "list")], "it must hold a JSON object"),
        ):
            (self.bin / "list").write_text("[1]")
            status, _, err = self.command(f"{FLOWS}:fails", *argv)
            self.assertEqual(status, 2)
            self.assertIn(words, err)
        self.assertEqual(self.events(), [])

    def test_a_temporary_directory_too_deep_for_a_socket_is_refused(self):
        deep = self.temp / ("d" * 80)
        deep.mkdir()
        self.addCleanup(deep.rmdir)
        with mock.patch.dict(os.environ, {"TMPDIR": str(deep)}):
            self.assertRegex(self.refused(), "its path is too long.* Set TMPDIR")
        self.assertEqual(list(deep.iterdir()), [])


# The order of an end that nothing disturbs.
IN_ORDER = ["core: started local fails", "worker: input ended", "worker: gone", "core: input ended"]


class Ending(Stage):
    def setUp(self):
        super().setUp()
        self.handlers = [signal.getsignal(number) for number in local.SIGNALS]
        self.addCleanup(
            lambda: self.assertEqual(
                [signal.getsignal(number) for number in local.SIGNALS], self.handlers
            )
        )

    def interrupting(self, *numbers, at="breaks#1 started"):
        """A `say` that sends this process these signals, one at each line from `at` on."""
        left = list(numbers)

        def say(line):
            self.said.append(line)
            if left and (line == at or len(left) < len(numbers)):
                os.kill(os.getpid(), left.pop(0))

        return say

    def test_the_worker_ends_before_the_core(self):
        self.execute()
        self.assertEqual(self.events(), IN_ORDER)

    def test_a_signal_cancels_the_run_then_stops_the_worker_then_the_core(self):
        self.assertIn(signal.SIGQUIT, local.SIGNALS)  # Ctrl-\\, for whom Ctrl-C takes too long
        for number in local.SIGNALS:
            (self.bin / "events").unlink(missing_ok=True)
            self.play(facts=STARTED, cancelled=[CANCELLED, finished("cancelled")])
            ended = self.execute(say=self.interrupting(number))
            self.assertEqual(ended.end, "cancelled")
            self.assertEqual(self.events(), [IN_ORDER[0], "core: cancel", *IN_ORDER[1:]])
        self.assertEqual(
            self.said[-6:],
            [
                "breaks#1 started",
                "interrupted: cancelling the run, and waiting for its tasks to end",
                "breaks#1 cancelled after 1.00 s",
                "run cancelled after 3.50 s: 1 cancelled",
                "stopping the worker, which ends what still runs",
                "ending the core",
            ],
        )

    def test_a_second_signal_stops_waiting_for_the_run_but_not_for_the_worker(self):
        self.play(facts=STARTED)
        began = time.monotonic()
        ended = self.execute(say=self.interrupting(*[signal.SIGINT] * 4))
        self.assertLess(time.monotonic() - began, local.WORKER_WAIT / 2)
        self.assertEqual((ended.end, ended.facts), ("cancelled", STARTED))
        self.assertEqual(self.events(), [IN_ORDER[0], "core: cancel", *IN_ORDER[1:]])

    def test_a_signal_before_there_is_a_run_makes_none(self):
        say = self.interrupting(signal.SIGTERM, at="note: every feature of the core is on here; "
                                "a cluster may have fewer")  # fmt: skip
        ended = self.execute(say=say)
        self.assertEqual((ended.end, ended.facts), ("cancelled", []))
        self.assertEqual(self.events(), [])

    def test_a_signal_while_the_core_starts_stops_it_and_starts_no_worker(self):
        self.play(facts=[created()], interrupts=True)
        lines: list[str] = []
        ended = self.execute(raw=lines.append)
        self.assertEqual((ended.end, ended.facts), ("cancelled", [created()]))
        self.assertEqual([json.loads(line)["fact"] for line in lines], [created()])
        self.assertEqual(self.events(), [IN_ORDER[0], IN_ORDER[-1]])

    def test_a_cancelled_run_has_a_status_of_its_own(self):
        for end, status in (("succeeded", 0), ("failed", 1), ("cancelled", 130)):
            self.play(facts=[*STARTED, finished(end)])
            self.assertEqual(self.command(f"{FLOWS}:fails")[0], status)

    def test_output_that_cannot_be_written_is_not_the_runs_failure(self):
        class Full(io.StringIO):
            def write(self, text):
                if "started" in text:
                    if number is not None:
                        os.kill(os.getpid(), number)
                    raise OSError(28, "No space left on device")
                return super().write(text)

        self.play(facts=STARTED)
        # Of a terminal that was closed a program hears by SIGHUP, and by its output failing.
        for number, status in ((None, 2), (signal.SIGHUP, 130)):
            err = io.StringIO()
            with contextlib.redirect_stdout(Full()), contextlib.redirect_stderr(err):
                self.assertEqual(main(["run", f"{FLOWS}:fails"]), status)
            said = "ostro run: [Errno 28] No space left on device\n" if number is None else ""
            self.assertEqual(err.getvalue(), said)

    def test_an_error_of_the_commands_own_is_not_the_runs_failure(self):
        with mock.patch.object(local, "_notes", side_effect=RuntimeError("a mistake here")):
            status, _, err = self.command(f"{FLOWS}:fails")
        self.assertEqual(status, 2)
        self.assertIn("RuntimeError: a mistake here", err)

    def test_what_say_raises_comes_out_once_everything_is_gone(self):
        def say(line):
            if line == "breaks#1 started":
                raise KeyboardInterrupt

        self.play(facts=STARTED)
        with self.assertRaises(KeyboardInterrupt):
            self.execute(say=say)
        self.assertEqual(self.events(), IN_ORDER)

    def test_a_terminal_that_is_gone_does_not_break_off_the_end(self):
        def say(line):
            if line == "breaks#1 started":
                os.kill(os.getpid(), signal.SIGHUP)
            elif line.startswith("interrupted") or "stopping" in line or "ending" in line:
                raise OSError("no terminal")

        self.play(facts=STARTED)
        self.assertEqual(self.execute(say=say).end, "cancelled")
        self.assertEqual(self.events()[-3:], IN_ORDER[1:])

    def test_what_a_dead_worker_left_is_waited_for(self):
        self.play(facts=STARTED, dies=True, orphan=True)
        self.assertIn("the worker ended before the run did", self.refused())
        self.assertIn("orphan: gone", self.events())

    def test_another_thread_can_run_it_and_takes_no_signal(self):
        ended = []
        thread = threading.Thread(target=lambda: ended.append(self.execute()))
        thread.start()
        thread.join(30)
        self.assertEqual(ended[0].end, "succeeded")

    def test_a_worker_or_a_core_that_ends_too_early_is_said_with_its_last_words(self):
        self.play(facts=STARTED, dies=True)
        said = self.refused()
        self.assertEqual(said, "the worker ended before the run did. Its log ends with\nno room")
        self.assertEqual(self.events()[-1], "core: input ended")
        self.play(facts=STARTED, ends=True)
        self.assertIn("the core ended before the run did", self.refused())
        self.assertEqual(self.events()[-1], "worker: gone")

    def test_a_worker_that_does_not_stop_is_killed(self):
        self.play(facts=[*STARTED, SUCCEEDED, finished("succeeded")], deaf=True)
        with mock.patch.object(local, "WORKER_WAIT", 1.0):
            self.execute()
        self.assertEqual(self.said[-1], "the worker did not stop in 1 s and was sent a signal")
        self.assertEqual(self.events()[-2:], ["worker: input ended", "core: input ended"])

    def test_that_nothing_runs_is_said_once(self):
        self.play(facts=[created(), READY], cancelled=[finished("cancelled")])

        def say(line):
            self.said.append(line)
            if line.startswith("nothing has run"):
                threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGINT)).start()

        with mock.patch.object(local, "QUIET", 0.2):
            self.execute(say=say)
        quiet = [line for line in self.said if line.startswith("nothing has run")]
        self.assertEqual(len(quiet), 1)
        self.assertIn("`breaks` is ready, but the worker has not started it", quiet[0])

    def in_this_thread(self, work):
        """Without its limit a run of these tests has no end. A signal then ends it, which is not
        what the tests expect of it, so they fail."""
        guard = threading.Timer(20, os.kill, (os.getpid(), signal.SIGINT))
        guard.start()
        try:
            work()
        finally:
            guard.cancel()

    def in_another_thread(self, work):
        """A signal ends no run here: the test fails, and the thread goes when the tests do."""
        thread = threading.Thread(target=work, daemon=True)
        thread.start()
        thread.join(20)
        self.assertFalse(thread.is_alive(), "the run has not ended")

    def test_a_time_limit_cancels_the_run_in_any_thread(self):
        self.play(facts=STARTED, cancelled=[CANCELLED, finished("cancelled")])
        runs = []
        for run in (self.in_this_thread, self.in_another_thread):
            (self.bin / "events").unlink(missing_ok=True)
            self.said.clear()
            run(lambda: runs.append(self.execute(limit=3)))
            self.assertEqual((runs[-1].end, runs[-1].late), ("cancelled", True))
            self.assertEqual(self.events(), [IN_ORDER[0], "core: cancel", *IN_ORDER[1:]])
            self.assertEqual(
                self.said[-6:],
                [
                    "breaks#1 started",
                    "not over in 3 s: cancelling the run, and waiting for its tasks to end",
                    "breaks#1 cancelled after 1.00 s",
                    "run cancelled after 3.50 s: 1 cancelled",
                    "stopping the worker, which ends what still runs",
                    "ending the core",
                ],
            )

    def test_a_time_limit_before_there_is_a_run_makes_none(self):
        ended = self.execute(limit=0)
        self.assertEqual((ended.end, ended.late, ended.facts), ("cancelled", True, []))
        self.assertEqual(self.events(), [])

    def test_a_limit_that_passes_during_the_compiling_says_so_and_a_signal_does_not(self):
        (self.bin / "hangs.py").write_text("import time\ntime.sleep(60)\n")

        def execute(**more):
            return local.execute(
                "hangs", "hangs", {}, None, self.said.append, path=[str(self.bin)], **more
            )

        self.assertTrue(execute(limit=1).late)
        self.assertEqual(
            self.said, ["not over in 1 s: `hangs` was still being imported and compiled"]
        )
        self.said.clear()
        threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGINT)).start()
        self.assertEqual((execute().end, self.said), ("cancelled", []))

    def test_a_limit_that_passes_after_the_end_changes_nothing(self):
        over = time.monotonic() + 5

        def say(line):
            self.said.append(line)
            if line.startswith("run succeeded"):
                time.sleep(max(0, over + 0.1 - time.monotonic()))

        ended = self.execute(say=say, limit=5)
        self.assertGreater(time.monotonic(), over)
        self.assertEqual((ended.end, ended.late), ("succeeded", False))
        self.assertEqual(self.said[-1], "run succeeded after 3.50 s: 1 succeeded")
        self.assertEqual(self.events(), IN_ORDER)

    def test_the_first_way_to_cancel_a_run_is_the_one_that_is_told(self):
        """A signal while a run that is out of time ends, and a limit that passes after a signal."""
        runs = []
        over = "not over in 3 s: cancelling the run, and waiting for its tasks to end"
        self.play(facts=STARTED, cancelled=[CANCELLED, finished("cancelled")])
        say = self.interrupting(signal.SIGINT, at=over)
        self.in_this_thread(lambda: runs.append(self.execute(say=say, limit=3)))
        self.assertTrue(runs[0].late)
        self.assertIn(over, self.said)
        self.said.clear()
        self.play(facts=STARTED)
        with mock.patch.object(local, "WORKER_WAIT", 4.0):
            ended = self.execute(say=self.interrupting(signal.SIGINT), limit=3)
        self.assertEqual((ended.end, ended.late), ("cancelled", False))
        self.assertNotIn(over, self.said)

    def test_a_signal_is_raised_again_after_the_clean_up(self):
        self.play(facts=STARTED, cancelled=[CANCELLED, finished("cancelled")])
        with self.assertRaises(KeyboardInterrupt):
            self.execute(say=self.interrupting(signal.SIGINT), again=True)
        self.assertEqual(self.events(), [IN_ORDER[0], "core: cancel", *IN_ORDER[1:]])
        # The worker's death is no reason to forget who asked first.
        self.play(facts=STARTED, dies=True)
        with self.assertRaises(KeyboardInterrupt) as caught:
            self.execute(say=self.interrupting(signal.SIGINT), again=True)
        self.assertIsInstance(caught.exception.__context__, local.LocalError)
        self.assertEqual(self.events()[-1], "core: input ended")

    def test_a_signal_raised_again_finds_nothing_left_and_its_own_handler(self):
        found = []

        def handler(number, _frame):
            found.append((number, self.events(), list(self.temp.iterdir())))

        self.addCleanup(signal.signal, signal.SIGTERM, signal.signal(signal.SIGTERM, handler))
        self.play(facts=STARTED, cancelled=[CANCELLED, finished("cancelled")])
        # The first signal is the one that is raised, once.
        say = self.interrupting(signal.SIGTERM, signal.SIGINT)
        self.assertEqual(self.execute(say=say, again=True).end, "cancelled")
        events = [IN_ORDER[0], "core: cancel", *IN_ORDER[1:]]
        self.assertEqual(found, [(signal.SIGTERM, events, [])])

    def test_the_children_look_for_modules_where_they_are_told(self):
        modules = self.bin / "modules"
        modules.mkdir()
        (modules / "on_no_path.py").write_text(
            "from ostro import flow, task\n@task\ndef t() -> None:\n    pass\n"
            "@flow(namespace='x')\ndef on_no_path() -> None:\n    t()\n"
        )
        with mock.patch.dict(os.environ, {"PYTHONPATH": "/the/developers/own"}):
            with self.assertRaisesRegex(local.LocalError, "there is no module `on_no_path`"):
                local.execute("on_no_path", "on_no_path", {}, None, self.said.append)
            path = [str(modules), "/another"]
            ended = local.execute("on_no_path", "on_no_path", {}, None, self.said.append, path=path)
        self.assertEqual(ended.end, "succeeded")
        for name, expected in (("worker", ":".join(path)), ("core", "/the/developers/own")):
            environment = json.loads((self.bin / f"{name}.env").read_text())
            self.assertEqual(environment["PYTHONPATH"], expected)

    def test_what_was_stored_can_be_read_once_the_run_has_ended(self):
        facts = [*STARTED, SUCCEEDED, finished("succeeded")]
        self.play(facts=facts, objects={"a.1": "a value"})
        found = []

        def stored(objects, facts):
            # Nothing is ended yet, and the last line has been said.
            found.append((objects, (objects / "a.1").read_text(), list(facts)))
            self.assertEqual(self.events(), IN_ORDER[:1])
            self.assertIn("run succeeded after 3.50 s: 1 succeeded", self.said)

        self.assertEqual(self.execute(stored=stored).end, "succeeded")
        objects = Path((self.bin / "directory").read_text()) / "a" / "objects"
        self.assertEqual(found, [(objects, "a value", facts)])
        self.assertFalse(objects.exists())
        self.assertEqual(self.events(), IN_ORDER)

    def test_nothing_stored_is_read_of_a_run_that_was_lost_or_not_waited_for(self):
        stored = mock.Mock()
        self.play(facts=STARTED, dies=True)
        self.refused(stored=stored)
        self.assertEqual(self.execute(stored=stored, limit=0).end, "cancelled")
        self.play(facts=STARTED)
        say = self.interrupting(signal.SIGINT, signal.SIGINT)
        self.assertEqual(self.execute(say=say, stored=stored).end, "cancelled")
        stored.assert_not_called()

    def test_what_the_reader_of_the_stored_raises_comes_out_once_everything_is_gone(self):
        for error in (OSError("no such disk"), KeyboardInterrupt()):
            (self.bin / "events").unlink(missing_ok=True)
            with self.assertRaises(type(error)) as caught:
                self.execute(stored=mock.Mock(side_effect=error))
            self.assertIs(caught.exception, error)
            self.assertEqual(self.events(), IN_ORDER)
            self.assertEqual(list(self.temp.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
