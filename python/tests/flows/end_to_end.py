"""Flows that the server's end-to-end test (`crates/server/tests/python.rs`) runs on three servers
and a real agent, compiled with `python -m ostro compile`.

Every task's first line prints a stamp to stdout, which lands in the agent's file of task output:
`ostro-e2e <what> <wall clock in ns> <idempotency key> <attempt> <pid>`. Every task has a timeout,
so none can hang the test. Importing this module does nothing else.
"""

import os
import signal
import time
from datetime import timedelta

import ostro
from ostro import Retry, flow, task

LONGEST = timedelta(seconds=60)
# How long `slow` runs: well beyond a takeover (a 5 s lease, then the election), so that it still
# runs after one.
SLOW_SECONDS = 20


def _stamp(what: str) -> None:
    now = time.time_ns()
    running = ostro.context()
    key, attempt, pid = running.idempotency_key, running.attempt, os.getpid()
    print(f"ostro-e2e {what} {now} {key} {attempt} {pid}", flush=True)


@task(timeout=LONGEST)
def double(n: int) -> int:
    _stamp("double")
    return n * 2


@task(retry=Retry(max_attempts=2, delay=timedelta(0)), timeout=LONGEST)
def flaky(n: int) -> int:
    _stamp("flaky")
    if ostro.context().attempt == 1:
        raise RuntimeError("the first attempt fails on purpose")
    return n + 1


@task(timeout=LONGEST)
def slow(n: int) -> int:
    _stamp("slow")
    time.sleep(SLOW_SECONDS)
    return n


@task(timeout=LONGEST)
def total(a: int, b: int) -> int:
    _stamp("total")
    return a + b


@flow(namespace="test")
def chain(n: int) -> None:
    """n -> double -> flaky (fails once) -> slow; total adds double's value and slow's."""
    doubled = double(n)
    total(doubled, slow(flaky(doubled)))


@task(timeout=timedelta(seconds=2))
def stuck() -> None:
    _stamp("stuck")
    time.sleep(600)


@task(timeout=timedelta(seconds=2))
def stubborn() -> None:
    _stamp("stubborn")
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    time.sleep(600)


@flow(namespace="test")
def hangs() -> None:
    """Two tasks that outlive their timeout: one ends on the soft signal, one only on the kill."""
    stuck()
    stubborn()


@task(timeout=LONGEST)
def warm(n: int) -> int:
    _stamp("warm")
    return n


WIDTH = 50


@flow(namespace="test", max_active_tasks=WIDTH)
def fan(n: int) -> None:
    """WIDTH tasks that only stamp: the warm-start measurement."""
    for number in range(WIDTH):
        warm.named(f"warm_{number}")(n)
