"""Tasks in Python and tasks of the example program in one flow: each reads the other's output."""

import os
from datetime import date, timedelta

from ostro import Ref, Retry, Schema, Table, container, flow, task

PROGRAM = os.environ["PIPELINE"]  # the example program, by its absolute path


class Order(Schema):
    id: int
    day: date
    city: str
    amount: float


extract = container(
    command=[PROGRAM, "ostro", "task", "extract"],
    inputs={"day": date, "count": int},
    output=Ref[Table[Order]],
    name="extract",
)
# Its first attempt fails by design, so it is given a second.
revenue = container(
    command=[PROGRAM, "ostro", "task", "revenue"],
    inputs={"orders": Ref[Table[Order]]},
    output=float,
    name="revenue",
    retry=Retry(max_attempts=2, delay=timedelta(seconds=1)),
)


@task
def written(day: date) -> Ref[Table[Order]]:
    return [Order(1, day, "Oslo", 2.5), Order(2, day, "Zürich", 4.0)]


@task
def read(orders: Ref[Table[Order]], total: float) -> str:
    rows = list(orders)
    cities = ", ".join(sorted({row.city for row in rows}))
    return f"{len(rows)} orders of {rows[0].day.isoformat()} in {cities}, {total}"


@flow(namespace="examples")
def mixed(day: date = date(2026, 1, 1)) -> None:
    revenue(orders=written(day))
    made = extract(day=day, count=3)
    read(orders=made, total=revenue(orders=made))
