"""Airflow's DAGs for the timing comparison. `bench_flows.py` is the same work on the other side."""

import time
from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task
from stamp import write


def _stamp(event: str) -> None:
    now = time.time()
    context = get_current_context()
    write(context["ti"].dag_id, context["run_id"], context["ti"].task_id, event, now)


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


@dag(schedule=None)
def chain() -> None:
    n = step(0)
    for _ in range(9):
        n = step(n)


@dag(schedule=None)
def burst() -> None:
    for i in range(20):
        step(i)


@dag(schedule=None)
def probe() -> None:
    for i in range(20):
        hold(i)


@dag(
    schedule="* * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    is_paused_upon_creation=True,
)
def tick() -> None:
    step(0)


chain()
burst()
probe()
tick()
