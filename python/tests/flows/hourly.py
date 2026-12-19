"""A flow on a fixed interval that catches up only the latest missed run, written with postponed
annotations, with an enum default and record, list and number constants."""

from __future__ import annotations

import enum
from datetime import UTC, datetime, timedelta

from ostro import Schema, every, flow, task


class Level(enum.Enum):
    LOW = 1
    HIGH = 2


class Window(Schema):
    start_hour: int
    end_hour: int | None


@task
def sample(level: Level, window: Window, tags: list[str]) -> float:
    raise NotImplementedError(level, window, tags)


@task
def report(value: float, limit: float | None = None) -> None:
    raise NotImplementedError(value, limit)


@flow(
    namespace="ops",
    schedule=every(timedelta(hours=1), anchor=datetime(2026, 1, 1, tzinfo=UTC)),
    catch_up="latest",
)
def hourly(level: Level = Level.LOW) -> None:
    report(sample(level, Window(start_hour=0, end_hour=None), ["a", "b"]), 2)
