"""The Python side of measure_test.go. SDK_GO_BENCH names the built program of bench/."""

import os
from datetime import date

from ostro import Ref, Schema, Table, after, container, flow, task


class Order(Schema):
    order_id: int
    day: date
    amount: float


@task
def noop() -> None:
    pass


@task
def squares(n: int) -> int:
    return sum(i * i for i in range(1, n + 1)) & (2**63 - 1)


@task
def make_rows(n: int) -> Ref[Table[Order]]:
    day = date(2026, 12, 31)
    return (Order(order_id=i, day=day, amount=i / 4) for i in range(n))


@task
def sum_python(orders: Ref[Table[Order]]) -> float:
    return sum(order.amount for order in orders)


sum_go = container(
    command=[os.environ["SDK_GO_BENCH"], "ostro", "task", "sum_rows"],
    inputs={"orders": Ref[Table[Order]]},
    output=float,
    name="sum_go",
)


@flow(namespace="bench")
def py_noop() -> None:
    noop()


@flow(namespace="bench")
def py_squares(n: int = 20_000_000) -> None:
    squares(n)


# One table, read by both, one after the other.
@flow(namespace="bench")
def rows(n: int = 900_000) -> None:
    made = make_rows(n)
    first = sum_python(made)
    after(sum_go(made), first)
