"""Flows to try a local stack with (`compose.yaml`). Importing this module does nothing else.

What a task prints and what it tells `logging` land in a log of its attempt in the object store, not
in the container's log.
"""

import logging
import time
from datetime import date, timedelta
from decimal import Decimal

import ostro
from ostro import Ref, Retry, Schema, Table, container, every, flow, task

log = logging.getLogger("demo")


def _say(text: str) -> None:
    running = ostro.context()
    print(f"[{running.idempotency_key} attempt {running.attempt}] {text}", flush=True)


@task
def double(n: int) -> int:
    _say(f"double({n})")
    return n * 2


@task(retry=Retry(max_attempts=2, delay=timedelta(seconds=1)))
def flaky(n: int) -> int:
    _say(f"flaky({n})")
    if ostro.context().attempt == 1:
        raise RuntimeError("the first attempt fails on purpose")
    return n + 1


@task(timeout=timedelta(minutes=10))
def slow(n: int, seconds: int) -> int:
    _say(f"slow({n}) sleeps {seconds} s")
    time.sleep(seconds)
    log.info("slept %s s", seconds)
    return n


@task
def total(a: int, b: int) -> int:
    _say(f"total({a}, {b}) = {a + b}")
    return a + b


@flow(namespace="demo")
def chain(n: int, seconds: int = 20) -> None:
    """n -> double -> flaky (fails once) -> slow; total adds double's value and slow's."""
    doubled = double(n)
    total(doubled, slow(flaky(doubled), seconds))


class Order(Schema):
    order_id: int
    day: date
    amount: Decimal


@task
def extract_orders(day: date, n: int) -> Ref[Table[Order]]:
    _say(f"extract_orders({day}, {n})")
    # Rows one at a time: the runner writes each away before it takes the next.
    return (Order(order_id=i, day=day, amount=Decimal(i) / 4) for i in range(n))


@task
def order_total(orders: Ref[Table[Order]]) -> Decimal:
    amount = sum((order.amount for order in orders), Decimal(0))
    _say(f"order_total = {amount}")
    log.info("the total is %s", amount)
    return amount


@flow(namespace="demo")
def orders(day: date, n: int = 1000) -> None:
    """A table that goes through the object store: only its reference is in the journal."""
    order_total(extract_orders(day, n))


# Command tasks: programs that the pool's image holds, a compiled one and a shell script, which the
# image of the local stack builds in (`Dockerfile`).
square = container(command=["ostro-example-task"], inputs={"n": int}, output=int, name="square")
add_one = container(command=["add-one.sh"], inputs={"n": int}, output=int, name="add_one")


@task
def summary(doubled: int, squared: int, added: int) -> str:
    line = f"doubled {doubled}, squared {squared}, plus one {added}"
    _say(line)
    return line


@flow(namespace="demo")
def mixed(n: int = 7) -> None:
    """Python, a compiled program and a shell script in one flow: n is doubled in Python, squared
    by the program, and the script adds one."""
    doubled = double(n)
    squared = square(doubled)
    summary(doubled, squared, add_one(squared))


@task
def report() -> None:
    _say(f"partition {ostro.context().partition}")


@flow(namespace="demo", schedule=every(timedelta(minutes=5)), catch_up="none")
def tick() -> None:
    """Runs by itself every five minutes. Its partition is the time it was due, and none in a run
    that was triggered."""
    report()
