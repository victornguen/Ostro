"""A scheduled flow with the parts the first example leaves out: a container task, a constant, an
order-only dependency, a catch-up window and a parameter default."""

from datetime import date, timedelta

from ostro import Ref, Table, after, container, cron, flow, task

from tests.flows.sales import OrderRow, extract

convert = container(
    image="registry.example/convert@sha256:1111",
    command=["convert", "--from", "/ostro/in", "--to", "/ostro/out"],
    inputs={"rows": Ref[Table[OrderRow]], "format": str},
    output=Ref[Table[OrderRow]],
    name="convert",
)


@task
def announce(day: date) -> None:
    raise NotImplementedError(day)


@flow(
    namespace="sales",
    schedule=cron("30 2 * * mon-fri", tz="Europe/Berlin"),
    catch_up=timedelta(days=3),
)
def nightly(day: date = date(2026, 1, 1)) -> None:
    converted = convert(extract(day), "parquet")
    after(converted, announce(day))
