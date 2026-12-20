"""Values by reference as a task author writes them: plain annotations and no cast, checked by
mypy like every flow here. The runner's tests run its tasks through a stand-in store."""

from datetime import date
from decimal import Decimal

from ostro import Ref, Schema, Table, flow, task


class Order(Schema):
    order_id: int
    day: date
    amount: Decimal


@task
def extract_orders(day: date, n: int) -> Ref[Table[Order]]:
    # Rows one at a time: the runner writes each away before it takes the next.
    return (Order(order_id=i, day=day, amount=Decimal(i) / 4) for i in range(n))


@task
def total(orders: Ref[Table[Order]]) -> Decimal:
    return sum((order.amount for order in orders), Decimal(0))


@task
def order_ids(orders: Ref[Table[Order]]) -> Ref[list[int]]:
    return [order.order_id for order in orders]


@flow(namespace="examples")
def orders_by_reference(day: date, n: int) -> None:
    orders = extract_orders(day, n)
    total(orders)
    order_ids(orders)
