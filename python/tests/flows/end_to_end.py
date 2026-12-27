"""Flows that the server's end-to-end test (`crates/server/tests/python.rs`) runs on three servers
and a real agent, compiled with `python -m ostro compile`.

Every task's first line prints a stamp to stdout, which lands in the agent's file of task output,
or in the attempt's own log when the agent has storage:
`ostro-e2e <what> <wall clock in ns> <idempotency key> <attempt> <pid>`. Every task has a timeout,
so none can hang the test. Importing this module does nothing else.
"""

import hashlib
import json
import logging
import os
import signal
import subprocess
import time
from collections.abc import Iterable
from datetime import timedelta
from pathlib import Path

import ostro
from ostro import Limit, Ref, Retry, Schema, Table, flow, task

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
def double(n: int, factor: int) -> int:
    _stamp("double")
    return n * factor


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
def chain(n: int, factor: int = 2) -> None:
    """n -> double -> flaky (fails once) -> slow; total adds double's value and slow's. The test
    gives no `factor`, so the run has it from the default."""
    doubled = double(n, factor)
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


class Sale(Schema):
    id: int
    label: str
    amount: int


class RegionalSale(Schema):
    id: int
    label: str
    amount: int
    region: str


# Holds the reader back while the test overwrites what the writer stored: the test sets it to 0
# before the run and back to 1 after the overwrite.
GATE = Limit("e2e-ref-gate", 1)


@task(timeout=LONGEST)
def write_sales(n: int) -> Ref[Table[Sale]]:
    _stamp("write_sales")
    return (Sale(id=i, label=f"e2e-row-{i}", amount=10 * i) for i in range(n))


def _summary(rows: Iterable[Schema]) -> dict[str, object]:
    """The count of the rows and the SHA-256 of them as the runner stores them, so that the test
    can compare it with the stored object."""
    digest, count = hashlib.sha256(), 0
    for row in rows:
        line = json.dumps(vars(row), ensure_ascii=False, separators=(",", ":"))
        digest.update(line.encode() + b"\n")
        count += 1
    return {"count": count, "digest": digest.hexdigest()}


@task(timeout=LONGEST, retry=Retry(max_attempts=2, delay=timedelta(0)), limits=[GATE])
def count_sales(rows: Ref[Table[Sale]]) -> dict[str, object]:
    _stamp("count_sales")
    return _summary(rows)


@task(timeout=LONGEST)
def count_regions(rows: Ref[Table[RegionalSale]]) -> dict[str, object]:
    """In no flow: the test points `by_ref_drifted`'s reader at it in the compiled flow, as
    deployed code that drifted from what was compiled. It needs a column the writer lacks."""
    _stamp("count_regions")
    return _summary(rows)


@flow(namespace="test")
def by_ref(n: int) -> None:
    """A table passed by reference through storage."""
    count_sales(write_sales(n))


@flow(namespace="test")
def by_ref_drifted(n: int) -> None:
    count_sales(write_sales(n))


@task(timeout=LONGEST)
def leave() -> int:
    """Leaves a `sleep` that nothing ties to this task any more: its parent has ended, in a session
    the agent never saw. All it keeps of the task is its output. Returns its pid."""
    _stamp("leave")
    script = "sleep 600 2>&1 & echo $! >&2"
    left = subprocess.run(
        ["sh", "-c", script], start_new_session=True, stderr=subprocess.PIPE, check=True
    )
    return int(left.stderr)


@flow(namespace="test")
def leaves() -> None:
    leave()


@task(timeout=LONGEST, retry=Retry(max_attempts=2, delay=timedelta(0)))
def talk() -> None:
    attempt = ostro.context().attempt
    print(f"before the pause, attempt {attempt}")
    # The test makes this file once it has asked for the line above while the attempt runs.
    go, deadline = Path(os.environ["OSTRO_E2E_GO"]), time.monotonic() + 30
    while not go.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    print("after the pause")
    logging.getLogger("e2e").info("told by logging")
    raise RuntimeError("it fails on purpose, having said enough")


@flow(namespace="test")
def talks() -> None:
    """One task, whose two attempts both print, log and fail."""
    talk()
