"""Flows and, beside them, tests that run them for real with `ostro.testing`, as the author of a
flow would write both in one file.

They need the programs that `OSTRO_BIN` names, so the suite of this directory does not pick them up
by the file's name. `crates/server/tests/local_run.rs` runs them all; by hand it is
`python -m unittest tests.flows.kit_runs`.
"""

import os
import re
import tempfile
import threading
import time
import unittest
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import ostro
from ostro import Ref, Retry, Schema, Table, flow, local, task, testing

FOR_EVER = 600  # seconds: longer than any test waits


@dataclass(frozen=True)
class Sales:
    day: date
    amounts: list[int]


@task
def read_sales(day: date) -> Sales:
    print(f"sales of {day:%d.%m.%Y}")
    print("two of them")
    return Sales(day, [10, 20])


@task
def next_day(sales: Sales) -> date:
    return sales.day + timedelta(days=len(sales.amounts))


@flow(namespace="test")
def chain(day: date) -> None:
    next_day(read_sales(day))


@task(secrets=["crm"])
def signs_in() -> str:
    found = ostro.connection("crm")
    print(f"{found} with {found.password}")
    return found.login or ""


@task(secrets=["crm"])
def tells() -> None:
    raise RuntimeError(f"no entry with {ostro.secret('crm')}")


@task(secrets=["crm"])
def gives_away() -> str:
    return ostro.secret("crm")


@flow(namespace="test")
def with_secrets() -> None:
    signs_in()
    tells()
    gives_away()


class Order(Schema):
    order_id: int
    day: date
    amount: Decimal


@task
def read_orders(day: date, n: int) -> Ref[Table[Order]]:
    return (Order(order_id=i, day=day, amount=Decimal(i) / 4) for i in range(n))


@task
def large_orders(orders: Ref[Table[Order]]) -> Ref[list[int]]:
    return [order.order_id for order in orders if order.amount >= 1]


@flow(namespace="test")
def by_reference(day: date, n: int) -> None:
    large_orders(read_orders(day, n))


@task(retry=Retry(max_attempts=2, delay=timedelta(milliseconds=200)))
def flaky() -> int:
    attempt = ostro.context().attempt
    print(f"attempt {attempt}")
    if attempt == 1:
        raise RuntimeError("the first attempt fails on purpose")
    return attempt


@flow(namespace="test")
def retried() -> None:
    flaky()


@task
def breaks() -> int:
    raise ValueError("broken on purpose")


@task
def never(n: int) -> None:
    print(n)


@flow(namespace="test")
def broken() -> None:
    never(breaks())


@task
def sleeper() -> None:
    print(f"process {os.getpid()} of session {os.getsid(0)}")
    time.sleep(FOR_EVER)


@flow(namespace="test")
def sleeps() -> None:
    sleeper()


def directories() -> set[Path]:
    """Those of runs, whoever's."""
    return set(Path(tempfile.gettempdir()).glob("ostro-*"))


class KitRuns(unittest.TestCase):
    def check_chain(self, run: testing.Run) -> None:
        self.assertEqual(run.end, "succeeded", run.text)
        states = {name: (outcome.state, outcome.attempts) for name, outcome in run.tasks.items()}
        self.assertEqual(states, {"read_sales": ("succeeded", 1), "next_day": ("succeeded", 1)})
        self.assertEqual(run.tasks["read_sales"].output, Sales(date(2026, 12, 30), [10, 20]))
        self.assertEqual(run.tasks["next_day"].output, date(2027, 1, 1))
        steps = ["read_sales#1 started", "read_sales#1 succeeded"]
        steps += ["next_day#1 started", "next_day#1 succeeded"]
        self.assertEqual(run.path, steps)
        printed = [outcome.printed for outcome in run.tasks.values()]
        self.assertEqual(printed, [["sales of 30.12.2026", "two of them"], []])

    def test_a_chain_hands_on_values_of_their_types(self) -> None:
        self.check_chain(testing.run(chain, params={"day": date(2026, 12, 30)}))

    def test_values_by_reference_are_there_after_the_run(self) -> None:
        before, day = directories(), date(2026, 12, 30)
        run = testing.run(by_reference, params={"day": day, "n": 6})
        self.assertEqual(run.end, "succeeded", run.text)
        self.assertEqual(directories() - before, set())
        rows = [Order(order_id=i, day=day, amount=Decimal(i) / 4) for i in range(6)]
        self.assertEqual(run.tasks["read_orders"].output, rows)
        self.assertEqual(run.tasks["large_orders"].output, [4, 5])

    def test_another_thread_can_run_a_flow(self) -> None:
        runs: list[testing.Run] = []
        params = {"day": date(2026, 12, 30)}
        thread = threading.Thread(target=lambda: runs.append(testing.run(chain, params=params)))
        thread.start()
        thread.join()
        self.assertEqual(len(runs), 1, "the run raised: the thread has said what")
        self.check_chain(*runs)

    def test_a_retry_has_two_attempts_and_the_reason_of_the_first(self) -> None:
        run = testing.run(retried)
        self.assertEqual(run.end, "succeeded", run.text)
        outcome = run.tasks["flaky"]
        self.assertEqual((outcome.state, outcome.attempts, outcome.output), ("succeeded", 2, 2))
        reason = "RuntimeError: the first attempt fails on purpose"
        self.assertEqual((outcome.reason, outcome.cause), (reason, "user"))
        steps = ["flaky#1 started", "flaky#1 failed", "flaky#2 started", "flaky#2 succeeded"]
        self.assertEqual(run.path, steps)
        printed = [line for line in outcome.printed if line.startswith("attempt")]
        self.assertEqual(printed, ["attempt 1", "attempt 2"])

    def test_what_comes_after_a_failure_is_skipped(self) -> None:
        run = testing.run(broken)
        self.assertEqual(run.end, "failed", run.text)
        self.assertEqual(run.path, ["breaks#1 started", "breaks#1 failed", "never skipped"])
        self.assertEqual(run.tasks["breaks"].reason, "ValueError: broken on purpose")
        never = run.tasks["never"]
        self.assertEqual((never.state, never.attempts), ("skipped", 0))
        self.assertEqual((never.reason, never.printed), ("upstream_failed", []))
        with self.assertRaisesRegex(LookupError, "`breaks` has no output: failed, ValueError"):
            _ = run.tasks["breaks"].output

    def test_tasks_get_the_secrets_that_the_test_gives_and_no_others(self) -> None:
        run = testing.run(with_secrets, secrets={"crm": "https://ann:made%2Dup@example.com"})
        reads = run.tasks["signs_in"]
        self.assertEqual((reads.state, reads.output), ("succeeded", "ann"), run.text)
        self.assertEqual(len(reads.printed), 1, reads.printed)
        self.assertIn("login='ann'", reads.printed[0])
        self.assertTrue(reads.printed[0].endswith(" with made-up"), reads.printed)
        self.assertEqual(run.tasks["tells"].reason, "RuntimeError: no entry with ***")
        gives = run.tasks["gives_away"]
        self.assertEqual((gives.state, gives.attempts, gives.cause), ("failed", 1, "user"))
        self.assertIn("output `return` holds the secret `crm`", gives.reason or "")

        none = testing.run(with_secrets).tasks["signs_in"]
        self.assertEqual((none.reason, none.attempts), ("namespace `test` has no secret `crm`", 1))

    def test_a_run_out_of_time_ends_and_leaves_nothing(self) -> None:
        before, began = directories(), time.monotonic()
        with self.assertRaises(TimeoutError) as caught:
            testing.run(sleeps, timeout=3)
        self.assertLess(time.monotonic() - began, 15)
        said = str(caught.exception)
        found = re.search(r"^sleeper#1 \| process (\d+) of session (\d+)$", said, re.MULTILINE)
        assert found is not None, said
        process, session = map(int, found.groups())
        self.assertIn("sleeper#1 cancelled after", said)
        # The worker leads the session. It and the core are this process's own children, of which
        # there are none now.
        left = local._processes()
        self.assertNotIn(process, left)
        self.assertEqual([pid for pid in left if local._session(pid) == session], [])
        with self.assertRaises(ChildProcessError):
            os.waitpid(-1, os.WNOHANG)
        self.assertEqual(directories() - before, set())
