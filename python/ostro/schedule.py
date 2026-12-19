"""When a flow runs by itself: cron, daily and fixed intervals, and their IR.

Cron is checked with the grammar the core reads, so a schedule that compiles is one the core
accepts.
"""

import zoneinfo
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MS = timedelta(milliseconds=1)
LONGEST = 10 * 366 * 24 * 3_600_000  # ten years: the longest duration the core accepts
# What the core accepts: dates in the years 1 to 9998, intervals from a second to ten years.
TIMES = range(-62_135_596_800_000, 253_370_764_799_999 + 1)
INTERVALS = range(1000, LONGEST + 1)
MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
WEEKDAYS = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"]


@dataclass(frozen=True)
class Cron:
    expression: str
    tz: str


@dataclass(frozen=True)
class Every:
    interval: timedelta
    anchor: datetime


type Schedule = Cron | Every


def cron(expression: str, *, tz: str = "UTC") -> Cron:
    """Five-field cron in the time zone `tz`. Checked when the flow is compiled."""
    return Cron(expression, tz)


def daily(*, at: str = "00:00", tz: str = "UTC") -> Cron:
    """Every day at `at`, written `HH:MM`, in the time zone `tz`."""
    try:
        clock = time.fromisoformat(at)
    except ValueError:
        raise ValueError(f"daily(at={at!r}): write the time as HH:MM, such as '03:00'") from None
    if clock.second or clock.microsecond:
        raise ValueError(f"daily(at={at!r}): runs start on whole minutes")
    if clock.tzinfo is not None:
        raise ValueError(f"daily(at={at!r}): give the time zone as tz=..., not in the time")
    return Cron(f"{clock.minute} {clock.hour} * * *", tz)


def every(interval: timedelta, *, anchor: datetime = EPOCH) -> Every:
    """Every `interval`, counted from `anchor`. The default anchor aligns runs to whole UTC hours
    and days."""
    return Every(interval, anchor)


def ms(duration: timedelta) -> int:
    return duration // MS


def schedule_ir(schedule: object) -> tuple[dict[str, object] | None, list[str]]:
    """The schedule as the IR writes it, and what is wrong with it."""
    match schedule:
        case None:
            return None, []
        case Cron(expression, tz):
            problems = []
            if (problem := cron_problem(expression)) is not None:
                problems.append(f"cron `{expression}`: {problem}")
            # The host's time zone database may differ from the core's, which has the last word.
            try:
                zoneinfo.ZoneInfo(tz)
            except (zoneinfo.ZoneInfoNotFoundError, ValueError):
                problems.append(f"unknown time zone `{tz}`")
            return {"kind": "cron", "expression": expression, "tz": tz, "interval": False}, problems
        case Every(interval, anchor):
            return _every(interval, anchor)
    return None, [f"schedule must come from cron(), daily() or every(), not {schedule!r}"]


def _every(interval: object, anchor: object) -> tuple[dict[str, object] | None, list[str]]:
    if not isinstance(interval, timedelta) or not isinstance(anchor, datetime):
        return None, ["every() takes a timedelta and a datetime anchor"]
    problems = []
    if ms(interval) not in INTERVALS:
        problems.append("an interval must be between one second and ten years")
    if anchor.tzinfo is None:
        problems.append("the anchor of every() needs a time zone")
        anchor = anchor.replace(tzinfo=UTC)
    if (start := ms(anchor - EPOCH)) not in TIMES:
        problems.append("the anchor of every() is out of range")
    return {"kind": "every", "ms": ms(interval), "anchor": start, "interval": False}, problems


def cron_problem(expression: str) -> str | None:
    """What is wrong with a cron expression, by the grammar the core reads, or None."""
    match expression.lower().split():
        case [minutes, hours, days, months, weekdays]:
            pass
        case _:
            return "expected five fields"
    plain = []
    try:
        _field(minutes, 0, 59)
        _field(hours, 0, 23)
        # `L`: the month's last day.
        if plain_days := [day for day in days.split(",") if day != "l"]:
            _field(",".join(plain_days), 1, 31)
        _field(months, 1, 12, MONTHS)
        for part in weekdays.split(","):
            day, nth, which = part.partition("#")  # `5#3`: the third Friday
            if nth:
                _number(day, 0, 7, WEEKDAYS)
                _number(which, 1, 5)
            else:
                plain.append(part)
        if plain:
            _field(",".join(plain), 0, 7, WEEKDAYS)
    except ValueError as error:
        return str(error)
    return None


def _field(text: str, low: int, high: int, names: Sequence[str] = ()) -> None:
    """`*`, `5`, `1-5`, `22-2`, `*/15`, `10-30/5`, `5/10` and lists of them."""
    for part in text.split(","):
        values, slash, step = part.partition("/")
        if slash:
            _number(step, 1, 127)
        if values != "*":
            start, dash, end = values.partition("-")
            _number(start, low, high, names)
            if dash:
                _number(end, low, high, names)


def _number(text: str, low: int, high: int, names: Sequence[str] = ()) -> None:
    value = low + names.index(text) if text in names else None
    if value is None and text.isascii() and text.isdigit():
        value = int(text)
    if value is None or not low <= value <= high:
        raise ValueError(f"`{text}` is not understood")
