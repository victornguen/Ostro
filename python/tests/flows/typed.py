"""Checked by mypy, not compiled into a fixture: a container's output passed to a typed task, and
after() on tasks that return nothing. If container() or after() stop type-checking in a flow body,
mypy fails here."""

from datetime import date

from ostro import Ref, Table, after, container, flow, task

from tests.flows.sales import OrderRow, count, extract

copy = container(
    image="registry.example/copy@sha256:2222",
    command=["copy"],
    inputs={"rows": Ref[Table[OrderRow]]},
    output=Ref[Table[OrderRow]],
    name="copy",
)


@task
def done(n: int) -> None:
    raise NotImplementedError(n)


@flow(namespace="sales")
def typed(day: date) -> None:
    rows = copy(extract(day))
    after(done(count(rows)), rows)
