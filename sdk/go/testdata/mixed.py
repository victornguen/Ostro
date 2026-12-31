"""A Python flow whose middle tasks are the Go example's: each side reads a table the other wrote.

SDK_GO_EXAMPLE names the built example program, which the worker must list in OSTRO_COMMANDS.
"""

import os
from datetime import date, timedelta

from ostro import Ref, Retry, Schema, Table, container, flow, task

PROGRAM = os.environ["SDK_GO_EXAMPLE"]


class Order(Schema):
    id: int
    day: date
    city: str
    amount: float


class Summary(Schema):
    count: int
    amount: float


go_extract = container(
    command=[PROGRAM, "ostro", "task", "extract"],
    inputs={"day": date, "count": int},
    output=Ref[Table[Order]],
    name="go_extract",
)
go_count = container(
    command=[PROGRAM, "ostro", "task", "count"],
    inputs={"orders": Ref[Table[Order]]},
    output=int,
    name="go_count",
)
go_revenue = container(
    command=[PROGRAM, "ostro", "task", "revenue"],
    inputs={"orders": Ref[Table[Order]]},
    output=float,
    name="go_revenue",
    retry=Retry(max_attempts=3, delay=timedelta(seconds=1)),  # its first attempt fails
)


def city(order_id: int) -> str:
    return "Oslo" if order_id % 2 == 0 else "Zürich"


@task
def make_orders(day: date, count: int) -> Ref[Table[Order]]:
    """The rows that the Go extract makes."""
    return (Order(id=i, day=day, city=city(i), amount=i * 0.25) for i in range(1, count + 1))


@task
def sum_orders(orders: Ref[Table[Order]], day: date) -> Summary:
    count, amount = 0, 0.0
    for order in orders:
        assert (order.id, order.day, order.city) == (count + 1, day, city(order.id)), order
        count += 1
        amount += order.amount
    return Summary(count, amount)


@task
def compare(count: int, revenue: float, by_python: Summary) -> str:
    assert (count, revenue) == (by_python.count, by_python.amount), (count, revenue, by_python)
    return f"go read {count} {revenue}, python read {by_python.count} {by_python.amount}"


@flow(namespace="sdk-go")
def mixed(day: date = date(2026, 1, 1), count: int = 1000) -> None:
    made = make_orders(day, count)
    compare(go_count(made), go_revenue(made), sum_orders(go_extract(day, count), day))
