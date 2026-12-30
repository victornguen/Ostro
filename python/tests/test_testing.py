"""`ostro.testing`: what it makes of the facts and the lines of a run, and how it asks for one. Some
tests hand it the end of a run that never was, the others run the stand-ins of `test_local`. With
the real programs it is tested by `tests/flows/kit_runs.py`.
"""

import enum
import hashlib
import json
import os
import re
import signal
import site
import subprocess
import sys
import sysconfig
import threading
import time
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest import TestCase, mock

from ostro import Ref, Schema, Table, container, flow, local, task, testing

from tests import test_local


class Colour(enum.Enum):
    RED = "red"


@dataclass
class Total:
    day: date
    amount: Decimal
    colour: Colour
    note: str | None = None


class Row(Schema):
    n: int


@task
def total(day: date) -> Total:
    return Total(day, Decimal("1.50"), Colour.RED)


@task
def day_of(total: Total) -> date:
    return total.day


@task
def perhaps() -> list[int] | None:
    return None


@task
def nothing() -> None:
    pass


@task
def rows() -> Ref[Table[Row]]:
    return [Row(n=1)]


counted = container(command=["count"], inputs={}, output=dict[str, date], name="counted")


@flow(namespace="test")
def every_type(day: date = date(2026, 12, 17), secret: str = "") -> None:  # noqa: ARG001 - given, not used
    day_of(total(day))
    perhaps()
    nothing()
    counted()
    rows()


@task
def days() -> Ref[list[date]]:
    return [date(2026, 12, 17)]


@flow(namespace="test")
def by_reference() -> None:
    rows()
    days()
    for name in ("gone", "no_file", "link", "cut", "unfit", "no_json"):
        rows.named(name)()


TASKS = ["total", "day_of", "perhaps", "nothing", "counted", "rows"]
RUN = {"at": 1000, "run": 1}


def assigned(task, attempt=1):
    token = {"run": 1, "task": task, "attempt": attempt, "nonce": 7}
    return {"kind": "task_assigned", "at": 1000, "token": token, "agent": "local"}


def running(task):
    return {"kind": "task_running", **RUN, "task": task}


def failed(task, reason="ValueError: no", cause="user", retry_at=None):
    more = {"cause": cause, "retry_at": retry_at, "reason": reason}
    return {"kind": "task_failed", **RUN, "task": task, **more}


def succeeded(task, *values, attempt=1):
    token = {"run": 1, "task": task, "attempt": attempt, "nonce": 7}
    outputs = [{"name": "return", "value": value} for value in values]
    return {"kind": "task_succeeded", "at": 1250, "token": token, "outputs": outputs}


def reference(key, size):
    ref = {"uri": f"local://{key}", "version_id": "17", "checksum": f"etag:17-{size}"}
    return {"ref": {**ref, "size": size, "schema": {}}}


def object_name(key):
    """The worker's name for the file of an accepted object."""
    return f"{hashlib.sha256(key.encode()).hexdigest()}.17"


def skipped(task, reason="upstream_failed"):
    return {"kind": "task_skipped", **RUN, "task": task, "reason": reason}


class Reading(TestCase):
    """What becomes of the facts and the lines."""

    def told(self, *facts, lines=(), end="succeeded", late=False, tasks=TASKS, flow=every_type):
        def execute(_module, _flow, _params, _partition, say, **_more):
            for line in lines:
                say(line)
            return local.Ended(end, list(facts), tasks, late)

        with mock.patch.object(testing, "execute", execute):
            return testing.run(flow)

    def test_the_facts_become_states_attempts_reasons_and_a_path(self):
        suspected = {"kind": "attempt_suspected", **RUN, "task": 4, "retry_at": 9000}
        cancelled = {"kind": "task_cancelled", **RUN, "task": 6}
        facts = [
            {"kind": "run_started", **RUN},
            {"kind": "task_ready", **RUN, "task": 0},
            assigned(0),
            running(0),
            failed(0, retry_at=1200),
            {"kind": "a_newer_kind", **RUN, "task": 0, "token": 7},
            assigned(0, 2),
            running(0),
            failed(0, reason="ValueError: nor now", retry_at=1300),
            assigned(0, 3),
            running(0),
            succeeded(0, attempt=3),
            assigned(1),
            failed(1, reason="no disk\nat all", cause="infra"),  # refused before it started
            skipped(2),
            skipped(3, "not_taken"),
            # It was taken for lost, and then said that it had done its work.
            assigned(4),
            running(4),
            suspected,
            succeeded(4),
            assigned(5),
            running(5),  # and no more of it
            {"kind": "task_cancelling", **RUN, "task": 6},
            cancelled,
        ]
        run = self.told(*facts, tasks=["a", "b", "c", "d", "e", "f", "g", "h"], end="failed")
        self.assertEqual(run.end, "failed")
        self.assertEqual(run.facts, facts)
        self.assertEqual(
            {
                name: (outcome.state, outcome.attempts, outcome.reason, outcome.cause)
                for name, outcome in run.tasks.items()
            },
            {
                "a": ("succeeded", 3, "ValueError: nor now", "user"),
                "b": ("failed", 1, "no disk\nat all", "infra"),
                "c": ("skipped", 0, "upstream_failed", None),
                "d": ("skipped", 0, "not_taken", None),
                "e": ("succeeded", 1, "the worker stopped renewing it", None),
                "f": ("unfinished", 1, None, None),
                "g": ("cancelled", 0, None, None),
                "h": ("unfinished", 0, None, None),
            },
        )
        self.assertEqual(list(run.tasks), ["a", "b", "c", "d", "e", "f", "g", "h"])
        self.assertEqual(
            run.path,
            [
                "a#1 started", "a#1 failed", "a#2 started", "a#2 failed", "a#3 started",
                "a#3 succeeded", "b#1 failed", "c skipped", "d skipped", "e#1 started",
                "e#1 failed", "e#1 succeeded", "f#1 started", "g cancelled",
            ],
        )  # fmt: skip

    def test_an_output_has_its_declared_type(self):
        value = {"day": "2026-12-17", "amount": "1.50", "colour": "red", "note": None}
        run = self.told(
            succeeded(0, {"inline": value}),
            succeeded(1, {"inline": "2026-12-17"}),
            succeeded(2, {"inline": None}),
            succeeded(3),
            succeeded(4, {"inline": {"last": "2026-12-18"}}),
        )
        outputs = [run.tasks[name].output for name in TASKS[:5]]
        day = date(2026, 12, 17)
        expected = Total(day, Decimal("1.50"), Colour.RED)
        self.assertEqual(outputs, [expected, day, None, None, {"last": date(2026, 12, 18)}])
        self.assertIs(type(outputs[0]), Total)

    def test_an_output_that_is_not_there_is_an_error_that_says_why(self):
        run = self.told(
            assigned(0),
            failed(0),
            skipped(1),
            succeeded(2, {"inline": "text"}),  # nobody else's failure
            succeeded(5, reference("k", 9)),
            end="failed",
        )
        for name, words in (
            ("total", "`total` has no output: failed, ValueError: no"),
            ("day_of", "`day_of` has no output: skipped, upstream_failed"),
            ("nothing", "`nothing` has no output: unfinished"),
            ("rows", "`rows` has its output by reference, which was not read: the run"),
        ):
            with self.assertRaisesRegex(LookupError, re.escape(words)):
                _ = run.tasks[name].output
        with self.assertRaisesRegex(ValueError, "`perhaps`.*expected list"):
            _ = run.tasks["perhaps"].output

    def test_an_output_of_a_task_that_the_module_does_not_have_here_is_an_error(self):
        run = self.told(succeeded(0, {"inline": 1}), tasks=["other"])
        with self.assertRaisesRegex(LookupError, "`other`.*in this process"):
            _ = run.tasks["other"].output

    def test_what_a_task_printed_is_its_own(self):
        lines = [
            "note: every feature",
            "a#1 | one",
            "a#1 | b#1 | not of b",
            "b.x-y_2#1 | mine",
            "a#1 failed after 0.10 s: b.x-y_2#1 | a reason",
            "runner | a#1 is no task's",
            "a#2 | three",
            "a#1 | two, which was found late",
            "a#2 | ",
        ]
        run = self.told(lines=lines, tasks=["a", "b.x-y_2"])
        one = ["one", "b#1 | not of b", "two, which was found late", "three", ""]
        self.assertEqual(run.tasks["a"].printed, one)
        self.assertEqual(run.tasks["b.x-y_2"].printed, ["mine"])
        self.assertEqual(run.text, "\n".join(lines))

    def test_only_a_run_that_the_limit_cancelled_is_out_of_time(self):
        for end, late in (("succeeded", True), ("failed", True), ("cancelled", False)):
            self.assertEqual(self.told(end=end, late=late).end, end)
        with self.assertRaisesRegex(TimeoutError, "(?s)`every_type` .* 60 s.*so far\nand more"):
            self.told(end="cancelled", late=True, lines=["so far", "and more"])

    def test_a_flow_by_name_has_the_same_types(self):
        for name in (f"{__name__}:every_type", every_type):
            run = self.told(succeeded(1, {"inline": "2026-12-17"}), flow=name)
            self.assertEqual(run.tasks["day_of"].output, date(2026, 12, 17))


class Asking(test_local.Stage):
    """What it asks `execute` for."""

    # Far more than is kept.
    LOG = "".join(f"line {n:06} {'x' * 80}\n" for n in range(60_000))

    def test_only_the_end_of_a_long_text_is_kept_and_what_is_left_out_is_counted(self):
        facts = [*test_local.STARTED, test_local.SUCCEEDED, test_local.finished("succeeded")]
        self.play(facts=facts, log=self.LOG)
        run = testing.run(every_type)
        first, *lines = run.text.split("\n")
        found = re.fullmatch(r"earlier lines left out: (\d+)", first)
        self.assertIsNotNone(found, first)
        # Besides them: the note, the run, that the task started, and the ends of both.
        self.assertEqual(int(found[1]) + len(lines), 60_000 + 5)
        size = len("\n".join(lines))
        self.assertLessEqual(size, testing.KEPT)
        self.assertGreater(size, testing.KEPT - 200)
        self.assertEqual(lines[-1], "run succeeded after 3.50 s: 1 succeeded")
        printed = run.tasks["total"].printed
        self.assertEqual(len(printed), len(lines) - 2)
        self.assertEqual(printed[-1], f"line 059999 {'x' * 80}")

    def test_an_error_has_the_last_lines_and_the_number_of_those_before(self):
        cancelled = [test_local.CANCELLED, test_local.finished("cancelled")]
        self.play(facts=test_local.STARTED, cancelled=cancelled, log=self.LOG)
        with self.assertRaises(TimeoutError) as caught:
            testing.run(every_type, timeout=3)
        _, count, *lines = str(caught.exception).split("\n")
        self.assertEqual(len(lines), 200)
        self.assertEqual(lines[-1], "ending the core")
        # Besides those above: that it is cancelled, and that the worker and the core are stopped.
        self.assertEqual(count, f"earlier lines left out: {60_000 + 8 - 200}")

        def execute(*args, **_more):
            for n in range(1000):
                args[4](f"line {n}")
            raise local.LocalError("lost")

        with (
            mock.patch.object(testing, "execute", execute),
            self.assertRaises(testing.LocalError) as lost,
        ):
            testing.run(every_type)
        _, count, *lines = lost.exception.__notes__[0].split("\n")
        self.assertEqual(count, "earlier lines left out: 800")
        self.assertEqual(lines, [f"line {n}" for n in range(800, 1000)])

    def test_a_flow_by_name_is_the_same_flow(self):
        for by_name in (every_type, f"{__name__}:every_type"):
            self.assertEqual(testing.run(by_name).end, "succeeded")
            self.assertEqual(self.events()[-4], "core: started local every_type")
        # A module's name alone is that of its flow, as for the command.
        with self.assertRaisesRegex(testing.LocalError, "`tests.flows.sales` has no flow `sales`"):
            testing.run("tests.flows.sales")

    def test_a_run_out_of_time_raises_with_its_text(self):
        cancelled = [test_local.CANCELLED, test_local.finished("cancelled")]
        self.play(facts=test_local.STARTED, cancelled=cancelled, log="the last words\n")
        with self.assertRaises(TimeoutError) as caught:
            testing.run(every_type, timeout=3)
        said = str(caught.exception)
        self.assertIn("`every_type` was not over in 3 s", said)
        self.assertIn("\ntotal#1 started\ntotal#1 | the last words\nnot over in 3 s: ", said)

    def test_a_lost_run_has_its_text_as_a_note(self):
        self.play(facts=test_local.STARTED, dies=True)
        with self.assertRaisesRegex(testing.LocalError, "the worker ended") as caught:
            testing.run(every_type)
        (note,) = caught.exception.__notes__
        self.assertRegex(note, "^Before that the run said:\nnote: (?s:.*)\ntotal#1 started")

    def test_parameters_may_be_python_values_and_are_not_in_the_text(self):
        given = {"day": "2026-12-18", "secret": "zq9977"}
        facts = [test_local.created(params=given), test_local.finished("succeeded")]
        self.play(facts=facts)
        params = {"day": date(2026, 12, 18), "secret": "zq9977"}
        run = testing.run(every_type, params=params, partition="2026-12-17")
        request = json.loads((self.bin / "request").read_text())
        self.assertEqual(request, {"params": given, "partition": "2026-12-17"})
        self.assertIn("day (not shown), secret (not shown)", run.text)
        self.assertNotIn("zq9977", run.text)
        self.assertNotIn("zq9977", repr(run))

    def test_a_parameter_that_is_not_json_is_named_before_anything_starts(self):
        for value in ({1, 2}, float("nan"), object(), 2**63, [{"n": -(2**63) - 1}]):
            with (
                mock.patch.object(testing, "execute") as execute,
                self.assertRaisesRegex(testing.LocalError, "parameter `secret`"),
            ):
                testing.run(every_type, params={"day": date(2026, 12, 17), "secret": value})
            execute.assert_not_called()

    def test_a_flow_of_the_script_itself_is_refused(self):
        script = self.bin / "script.py"
        script.write_text(
            "from ostro import flow, task, testing\n@task\ndef t() -> None:\n    pass\n"
            "@flow(namespace='x')\ndef f() -> None:\n    t()\ntesting.run(f)\n"
        )
        environment = {**os.environ, "PYTHONPATH": str(Path.cwd())}
        ran = subprocess.run(
            [sys.executable, script],
            env=environment, capture_output=True, text=True, timeout=30, check=False,
        )  # fmt: skip
        self.assertRegex(ran.stderr, "LocalError: the flow `f` is in the script being run")
        self.assertEqual(self.events(), [])

    def test_the_children_find_modules_where_this_process_does_but_for_its_packages(self):
        packages = sysconfig.get_path("purelib")
        # The library by another name, as an interpreter that is installed through links has it.
        link = self.bin / "link"
        link.symlink_to(sysconfig.get_path("stdlib"))
        own = [str(link), f"{link}/lib-dynload", packages, f"{packages}/inside"]
        parent = Path(__file__).parent.parent
        path = ["", *own, "/one", "tests/../tests", "/with:colon", str(parent)]
        with mock.patch.object(sys, "path", path):
            testing.run(every_type)
        environment = json.loads((self.bin / "worker.env").read_text())
        expected = [str(Path.cwd()), "/one", str(Path.cwd() / "tests"), str(parent)]
        self.assertEqual(environment["PYTHONPATH"].split(":"), expected)

    def test_every_directory_of_packages_is_left_to_the_children(self):
        path = ["/one", "/site/packages", "/user/packages/inside", "/two"]
        with (
            mock.patch.object(sys, "path", path),
            mock.patch.object(site, "getsitepackages", return_value=["/site/packages"]),
            mock.patch.object(site, "getusersitepackages", return_value="/user/packages"),
        ):
            self.assertEqual(testing._path(), ["/one", "/two"])

    def by_reference(self, objects, sizes=None):
        """A run whose tasks answered references to `objects`, texts by task."""
        tasks = ["rows", "days", "gone", "no_file", "link", "cut", "unfit", "no_json"]
        sizes = {name: len(text or "") for name, text in objects.items()} | (sizes or {})
        done = [
            succeeded(at, reference(f"artifacts/{name}", sizes[name]))
            for at, name in enumerate(tasks)
            if name in sizes
        ]
        self.play(
            facts=[test_local.created(), *done, test_local.finished("succeeded")],
            objects={object_name(f"artifacts/{name}"): text for name, text in objects.items()},
        )
        run = testing.run(by_reference)
        self.assertEqual((run.end, list(run.tasks)), ("succeeded", tasks))
        self.assertEqual(list(self.temp.iterdir()), [])
        return run

    def test_a_reference_is_read_before_the_directory_goes(self):
        table = '{"n":1}\n{"n":2}\n'
        objects = {
            "rows": table,
            "days": '["2026-12-17","2026-12-18"]',
            "no_file": None,
            "link": [object_name("artifacts/rows")],
            "cut": table,
            "unfit": '{"n":1}\n{"n":"two"}\n',
            "no_json": "n\n1\n",
        }
        sizes = {"gone": 9, "link": len(table), "cut": len(table) + 1}
        run = self.by_reference(objects, sizes)
        for name, error, words in (
            ("gone", LookupError, "`gone` .*: its file is gone"),
            ("no_file", LookupError, "`no_file` .*: its file is gone"),
            ("link", LookupError, "`link` .*: its file is gone"),
            ("cut", LookupError, "`cut` .*: its file has 16 bytes, and the reference says 17"),
            ("unfit", ValueError, "the output of `unfit`, row 1, field `n`: expected int"),
            ("no_json", ValueError, "the output of `no_json`, row 0 is not JSON"),
        ):
            with self.assertRaisesRegex(error, words):
                _ = run.tasks[name].output
        self.assertEqual(run.tasks["rows"].output, [Row(n=1), Row(n=2)])
        self.assertEqual(run.tasks["days"].output, [date(2026, 12, 17), date(2026, 12, 18)])

    def test_a_reference_that_cannot_be_read_does_not_fail_the_run(self):
        with mock.patch.object(testing, "_open_regular", side_effect=PermissionError(13, "no")):
            run = self.by_reference({"rows": '{"n":1}\n'})
        with self.assertRaisesRegex(LookupError, r"`rows` .*: .*\(PermissionError\)"):
            _ = run.tasks["rows"].output

    def test_a_table_that_is_cut_while_it_is_read_is_not_taken_for_a_shorter_one(self):
        def cut(path):
            file = path.open("rb")
            file.seek(8)  # so that it gives a row less than its size says
            return file

        with mock.patch.object(testing, "_open_regular", cut):
            run = self.by_reference({"rows": '{"n":1}\n{"n":2}\n'})
        with self.assertRaisesRegex(LookupError, "`rows` .*: its file is gone"):
            _ = run.tasks["rows"].output

    def test_values_by_reference_are_kept_up_to_a_limit_for_all_of_them(self):
        row = '{"n":1}\n'
        with mock.patch.object(testing, "STORED", 3 * len(row)):
            run = self.by_reference({"rows": row * 2, "gone": row * 2, "cut": row, "unfit": row})
        self.assertEqual(run.tasks["rows"].output, [Row(n=1)] * 2)
        self.assertEqual(run.tasks["cut"].output, [Row(n=1)])  # one that still has room
        for name, size in (("gone", 16), ("unfit", 8)):
            words = f"`{name}` .*: its {size} bytes would go beyond the 24 bytes that"
            with self.assertRaisesRegex(LookupError, words):
                _ = run.tasks[name].output

    def test_ctrl_c_ends_the_run_and_then_the_test(self):
        self.play(facts=test_local.STARTED)

        def interrupt():
            for _ in range(1000):
                if (self.bin / "printed").exists():
                    break
                time.sleep(0.01)
            os.kill(os.getpid(), signal.SIGINT)

        threading.Thread(target=interrupt).start()
        with self.assertRaises(KeyboardInterrupt), mock.patch.object(local, "WORKER_WAIT", 2.0):
            testing.run(every_type)
        self.assertEqual(self.events()[-1], "core: input ended")
