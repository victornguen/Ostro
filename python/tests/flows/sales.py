"""A flow that uses every part of the authoring API the IR has room for."""

from datetime import date, timedelta
from decimal import Decimal

from ostro import Limit, Ref, Retry, Schema, Table, flow, task

crm = Limit("crm-db", capacity=10)


class OrderRow(Schema):
    order_id: int
    amount: Decimal


@task(retry=Retry(max_attempts=3, delay=timedelta(seconds=1), backoff=2.0), limits=[crm])
def extract(day: date) -> Ref[Table[OrderRow]]:
    raise NotImplementedError(day)


@task
def count(rows: Ref[Table[OrderRow]]) -> int:
    raise NotImplementedError(rows)


@task(
    resources={"cpu": 4, "memory": "8Gi"}, mode="pod", timeout=timedelta(hours=1), rule="all_done"
)
def load(rows: Ref[Table[OrderRow]], day: date, n: int) -> int:
    raise NotImplementedError(rows, day, n)


@flow(namespace="sales", schedule=None, max_active_runs=1)
def sales_daily(day: date) -> None:
    rows = extract(day)
    load(rows, day, count(rows))
