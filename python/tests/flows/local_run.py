"""Flows that `crates/server/tests/local_run.rs` runs with `python -m ostro run`, two of them on a
cluster too.

What waits here waits for less than a second or until it is stopped. Importing this module does
nothing else.
"""

import logging
import signal
import subprocess
import time
from datetime import timedelta

import ostro
from ostro import Limit, Ref, Retry, Table, after, container, flow, task

from .end_to_end import Sale, _summary, copy_rows, write_sales

FOR_EVER = 600  # seconds: longer than any test waits
SOON = timedelta(milliseconds=200)


@task
def greet(name: str) -> str:
    print(f"greeting {name}")
    logging.getLogger("greet").info("told by logging")
    return f"hello {name}"


@task(retry=Retry(max_attempts=2, delay=SOON))
def count(text: str, times: int) -> dict[str, object]:
    if ostro.context().attempt == 1:
        raise RuntimeError("the first attempt fails on purpose")
    return {"characters": len(text) * times}


@flow(namespace="test")
def succeeds(name: str, times: int = 2) -> None:
    count(greet(name), times)


@task
def breaks() -> int:
    print("about to break")
    raise ValueError("broken on purpose")


@task
def never(n: int) -> None:
    print(n)


@flow(namespace="test")
def fails() -> None:
    never(breaks())


unlisted_command = container(command=["ostro-no-such-program"], inputs={}, name="unlisted_command")


@flow(namespace="test")
def unlisted() -> None:
    unlisted_command()


@task
def sleeper() -> None:
    print("sleeping")
    time.sleep(FOR_EVER)


@flow(namespace="test")
def sleeps() -> None:
    sleeper()


@task
def deaf() -> None:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    print("not listening")
    time.sleep(FOR_EVER)


@flow(namespace="test")
def ignores_the_soft_signal() -> None:
    deaf()


@task
def runs_a_program(captured: bool) -> None:
    """The program holds the attempt's file as its output, or, captured, nothing of the worker's."""
    pipe = subprocess.PIPE if captured else None
    with subprocess.Popen(["sleep", str(FOR_EVER)], stdout=pipe, stderr=pipe) as program:
        print("the program runs")
        program.wait()


@flow(namespace="test")
def starts_a_program(captured: bool) -> None:
    runs_a_program(captured)


# Every way for a task to end that needs no lost worker, in one run.

ONE = Limit("local-run-one", 1)


@task(limits=[ONE])
def held(n: int) -> int:
    time.sleep(0.3)
    return n


@task(retry=Retry(max_attempts=3, delay=SOON, backoff=2.0))
def flaky(n: int) -> dict[str, object]:
    attempt = ostro.context().attempt
    if attempt < 3:
        raise RuntimeError(f"attempt {attempt} fails on purpose")
    return {"n": n, "attempt": attempt}


@task(timeout=timedelta(seconds=1))
def stuck() -> int:
    time.sleep(FOR_EVER)
    return 0


@task(rule="any_failed")
def alarm() -> str:
    return "something failed"


@task(rule="any_failed")
def no_alarm() -> None:
    print("nothing failed, so this never runs")


@task(rule="all_done")
def last() -> None:
    print("whatever became of the others")


@flow(namespace="test")
def paths(n: int = 3) -> None:
    """A limit that two tasks share, a retry with its back-off, a timeout, both reasons to skip, a
    program that the worker does not run, and each rule."""
    first, second = held.named("held_1")(n), held.named("held_2")(n)
    sure = flaky(n)
    lost = stuck()
    never(lost)
    after(alarm(), lost)
    after(no_alarm(), first, second, sure)
    after(last(), lost, sure, unlisted_command())


# Values by reference: a table that a Python task writes, a command's copy of its bytes, and a list.


@task
def count_rows(rows: Ref[Table[Sale]]) -> dict[str, object]:
    return _summary(rows)


@task
def write_notes(n: int) -> Ref[list[str]]:
    return [f"note {i}" for i in range(n)]


@task
def read_notes(notes: Ref[list[str]]) -> str:
    return " ".join(notes)


@flow(namespace="test")
def references(n: int = 3) -> None:
    rows = write_sales(n)
    count_rows.named("count_written")(rows)
    count_rows.named("count_copied")(copy_rows(rows))
    read_notes(write_notes(n))
