"""Ostro's flows for the timing comparison. `bench_dags.py` is the same work on the other side."""

import os
import time

import ostro
from ostro import cron, flow, task
from stamp import write

# The tuned configuration lifts the per-run limits. Read when the flows are compiled.
LIMITS = {"max_active_runs": 1000, "max_active_tasks": 1000} if "BENCH_TUNED" in os.environ else {}


def _stamp(event: str) -> None:
    now = time.time()
    head, _, task_id = ostro.context().idempotency_key.rsplit("/", 2)
    flow_id, run = head.split("/", 1)
    write(flow_id, run, task_id, event, now)


@task
def step(n: int) -> int:
    _stamp("begin")
    _stamp("end")
    return n + 1


@task
def hold(n: int) -> int:
    """Not empty: it stays long enough for the stamps to show how many tasks run at once."""
    _stamp("begin")
    time.sleep(2)
    _stamp("end")
    return n


@flow(namespace="bench", **LIMITS)
def chain() -> None:
    n = step(0)
    for _ in range(9):
        n = step(n)


@flow(namespace="bench", **LIMITS)
def burst() -> None:
    for i in range(20):
        step(i)


@flow(namespace="bench", **LIMITS)
def probe() -> None:
    for i in range(20):
        hold(i)


@flow(namespace="bench", schedule=cron("* * * * *"), **LIMITS)
def tick() -> None:
    step(0)
