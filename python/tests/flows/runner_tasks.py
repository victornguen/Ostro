"""Tasks the runner's tests start in a real runner host, and a flow whose constants give the
compiler's own encoding of every type a value may have."""

import dataclasses
import enum
import gc
import logging
import os
import stat
import subprocess
import sys
import tempfile
import time
import types
import weakref
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import ostro
from ostro import Ref, Retry, Schema, Table, flow, task

# Module-level code: the tests check that it ran in the runner host, not in each task process.
IMPORTED_IN = os.getpid()
# A file opened at import, against the contract: it must not reach the agent's connection. Opened
# first, it takes the lowest free descriptor, the number a task process's socket would get.
LOG = tempfile.TemporaryFile("w+")  # noqa: SIM115 - kept open for the module's lifetime
LOG.write("written at import, not flushed")


class Level(enum.Enum):
    LOW = 1
    HIGH = 2


class Color(enum.StrEnum):
    RED = "red"
    BLUE = "blue"


class Window(Schema):
    start_hour: int
    end_hour: int | None


@dataclass(frozen=True)
class Point:
    x: float
    day: date
    amount: Decimal
    level: Level


def _exact[T](value: T, kind: type) -> T:
    """The value, if the runner decoded it to exactly this class."""
    if type(value) is not kind:
        raise TypeError(f"got {type(value).__name__}, expected {kind.__name__}")
    return value


@task(secrets=["db", "key"])
def reads_secrets() -> list[str]:
    key, found = ostro.secret("key"), ostro.connection("db")
    return [key, found.password or "", found.login or ""]


@task
def echo_int(value: int) -> int:
    return _exact(value, int)


@task
def echo_float(value: float) -> float:
    return _exact(value, float)


@task
def echo_str(value: str) -> str:
    return _exact(value, str)


@task
def echo_bool(value: bool) -> bool:
    return _exact(value, bool)


@task
def echo_date(value: date) -> date:
    return _exact(value, date)


@task
def echo_datetime(value: datetime) -> datetime:
    return _exact(value, datetime)


@task
def echo_decimal(value: Decimal) -> Decimal:
    return _exact(value, Decimal)


@task
def echo_level(value: Level) -> Level:
    return _exact(value, Level)


@task
def echo_color(value: Color) -> Color:
    return _exact(value, Color)


@task
def echo_window(value: Window) -> Window:
    _exact(value.start_hour, int)
    return _exact(value, Window)


@task
def echo_point(value: Point) -> Point:
    _exact(value.day, date)
    _exact(value.amount, Decimal)
    _exact(value.level, Level)
    return _exact(value, Point)


@task
def echo_windows(value: list[Window]) -> list[Window]:
    for item in value:
        _exact(item, Window)
    return _exact(value, list)


@task
def echo_mapping(value: dict[str, object]) -> dict[str, object]:
    return _exact(value, dict)


@task
def echo_optional(value: int | None) -> int | None:
    return value if value is None else _exact(value, int)


@task
def echo_days(value: dict[str, date]) -> dict[str, date]:
    for day in value.values():
        _exact(day, date)
    return _exact(value, dict)


@flow(namespace="tests")
def values() -> None:
    echo_int(2**63 - 1)
    echo_int.named("echo_least")(-(2**63))
    echo_float(1.5)
    echo_str('naïve ☃ "quoted"\n')
    echo_bool(True)
    echo_date(date(2026, 12, 19))
    echo_datetime(datetime(2026, 12, 19, 8, 30, 15, 250, tzinfo=UTC))
    echo_datetime.named("echo_naive")(datetime(2026, 1, 1))
    echo_decimal(Decimal("10.250"))
    echo_level(Level.HIGH)
    echo_color(Color.BLUE)
    echo_window(Window(start_hour=1, end_hour=None))
    echo_point(Point(x=0.25, day=date(2026, 2, 3), amount=Decimal("-1.5"), level=Level.LOW))
    echo_windows([Window(start_hour=1, end_hour=2), Window(start_hour=3, end_hour=None)])
    echo_mapping({"a": [1, None, 2.5], "b": {"c": "d"}})
    echo_optional(None)
    echo_optional.named("echo_some")(7)
    echo_days({"start": date(2026, 1, 2), "end": date(2026, 3, 4)})


@task
def positional(a: int, /, b: int = 2) -> int:
    return a * 10 + b


@task
def nothing() -> None:
    return None


@task
def fail(message: str) -> int:
    raise ValueError(message)


@task
def leave(code: int) -> int:
    sys.exit(code)


@task
def big() -> str:
    return "x" * 5000


@task
def huge() -> int:
    return 2**64


@task
def wrong() -> int:
    return "not a number"  # type: ignore[return-value]


@task
def raw() -> bytes:
    return b"raw"


@task
def gives_ref() -> Ref[list[int]]:
    return [1, 2, 3]


@task
def sums(values: Ref[list[int]]) -> int:
    return sum(values)


class Row(Schema):
    id: int
    name: str
    day: date


class Narrow(Schema):
    id: int


class Wider(Schema):
    id: int
    name: str
    day: date
    price: Decimal


# More than the core keeps of a schema: 400 columns of long names.
Huge = dataclasses.make_dataclass("Huge", [(f"column_{n:04}_{'x' * 40}", int) for n in range(400)])


def _ran(marker: str) -> None:
    """Leaves a line in `marker` for each run of a task's code."""
    with Path(marker).open("a") as file:
        file.write("ran\n")


@task
def gives_rows(n: int, marker: str) -> Ref[Table[Row]]:
    _ran(marker)
    return _one_at_a_time(n)


def _one_at_a_time(n: int) -> Iterator[Row]:
    """Rows made lazily, which fail if the runner still holds the one before the last it took:
    it must write each away before it takes the next."""
    made: list[weakref.ref[Row]] = []
    for i in range(n):
        if i >= 2 and made[i - 2]() is not None:
            raise AssertionError(f"the runner holds row {i - 2} while it takes row {i}")
        row = Row(id=i, name=f"row {i} ☃", day=date(2026, 1, i + 1))
        made.append(weakref.ref(row))
        yield row


@task
def streams(rows: Ref[Table[Row]], marker: str) -> int:
    """Leaves the marker once it has the first row: the stand-in store sends the rest only then."""
    count = 0
    for _ in rows:
        if count == 0:
            _ran(marker)
        count += 1
    return count


@task
def gives_bad_rows() -> Ref[Table[Row]]:
    # Wrong on purpose: the runner must refuse the second row.
    return [Row(id=1, name="fine", day=date(2026, 1, 1)), {"id": "one"}]  # type: ignore[list-item]


@task
def gives_huge(marker: str) -> Ref[Table[Huge]]:  # type: ignore[valid-type]
    _ran(marker)
    return []


@task
def reads_rows(rows: Ref[Table[Row]]) -> dict[str, object]:
    seen = [[_exact(row, Row).id, row.name, _exact(row.day, date).isoformat()] for row in rows]
    return {"iterator": iter(rows) is rows, "rows": seen}


@task
def records(rows: Ref[Table[Row]], marker: str) -> int:
    """Leaves the id of each row it gets in the marker, as it gets it."""
    count = 0
    for row in rows:
        with Path(marker).open("a") as file:
            file.write(f"{row.id}\n")
        count += 1
    return count


@task
def reads_json(value: Ref[dict[str, object]]) -> int:
    return len(value)


@task
def swallows(rows: Ref[Table[Row]]) -> int:
    try:
        return len(list(rows))
    except Exception:  # noqa: BLE001 - the runner's verdict on the rows must stand all the same
        return -1


@task
def reads_narrow(rows: Ref[Table[Narrow]]) -> list[int]:
    return [_exact(row, Narrow).id for row in rows]


@task
def reads_wider(rows: Ref[Table[Wider]], marker: str) -> int:
    _ran(marker)
    return len(list(rows))


@task
def joins(left: Ref[Table[Row]], right: Ref[list[int]]) -> Ref[list[int]]:
    return [row.id for row in left] + right


@task
def takes_table(rows: Table[Window]) -> int:
    raise AssertionError(rows)


@task
def surrogate() -> str:
    return "\ud800"


@task
def descriptors() -> list[str]:
    """What each open descriptor above 2 is."""
    found = []
    for entry in Path("/dev/fd").iterdir():
        fd = int(entry.name)
        if fd <= 2:  # stdin, stdout and stderr are kept
            continue
        try:
            mode = os.fstat(fd).st_mode
        except OSError:
            continue  # the listing's own descriptor, closed by now
        if stat.S_ISSOCK(mode):
            found.append("socket")
        elif stat.S_ISCHR(mode) and os.fstat(fd).st_rdev == Path(os.devnull).stat().st_rdev:
            found.append("null")
        else:
            found.append(oct(stat.S_IFMT(mode)))
    return found


@task
def talk() -> None:
    """Writes in each way that must land in the attempt's log: its own print, a subprocess's, one
    past Python as a C library writes, and `logging`."""
    print("printed by the task")
    subprocess.run(["sh", "-c", "echo a subprocess said; echo and complained >&2"], check=True)
    os.write(1, b"written to descriptor 1\n")
    logging.getLogger("tests.talk").info("told by logging")
    logging.getLogger("tests.talk").debug("too fine to keep")


@task
def leave_a_process() -> int:
    """Starts a process that outlives the task and is tied to it only by its output."""
    return subprocess.Popen(["sleep", "300"], start_new_session=True).pid


@task
def fail_within_a_line() -> None:
    print("50%", end="")
    raise ValueError("within a line")


@task
def fail_with_stderr_closed() -> None:
    sys.stderr.close()
    raise ValueError("said without a stderr")


@task
def search(head: str, tail: str) -> bool:
    """Whether this process holds `head + tail` anywhere a Python object can reach: in the
    objects the collector tracks, what they refer to, and the locals of every frame."""
    needle = head + tail
    raw = needle.encode()
    mine = {id(needle), id(raw)}

    def holds(value: object, depth: int = 0) -> bool:
        if id(value) in mine:
            return False
        if isinstance(value, str):
            return needle in value
        if isinstance(value, bytes | bytearray):
            return raw in value
        if depth < 2 and isinstance(value, dict | list | tuple | set | frozenset):
            return any(holds(item, depth + 1) for item in gc.get_referents(value))
        return False

    # The stack below holds the locals of the host that forked this process.
    frame: types.FrameType | None = sys._getframe()
    while frame is not None:
        if any(holds(value) for value in list(frame.f_locals.values())):
            return True
        frame = frame.f_back
    tracked = gc.get_objects()
    return any(holds(item) for owner in tracked for item in gc.get_referents(owner))


@task
def context_of() -> dict[str, object]:
    return dataclasses.asdict(ostro.context())


@task
def imported_in() -> list[int]:
    return [IMPORTED_IN, os.getppid(), os.getpid()]


@task
def wait() -> None:
    time.sleep(3600)


@task
def speak(marker: str) -> None:
    print(marker, end="")  # no newline: only a flush writes it


@task
def speak_and_wait(marker: str) -> None:
    print(marker)
    time.sleep(3600)


@task
def write_log(text: str) -> None:
    LOG.write(text)
    LOG.flush()


@task
def close_log() -> None:
    LOG.close()


@task
async def run_async() -> None:
    raise AssertionError("never awaited, so never run")


@task
def generate() -> None:  # type: ignore[misc]
    yield
    raise AssertionError("never iterated, so never run")


@task
def keyed(value: dict[int, str]) -> None:
    raise AssertionError(value)


@dataclass
class Derived:
    base: int
    double: int = dataclasses.field(init=False)

    def __post_init__(self) -> None:
        self.double = 2 * self.base


@dataclass
class Positive:
    n: int

    def __post_init__(self) -> None:
        if self.n <= 0:
            raise ValueError(f"{self.n} is not positive")


@task
def takes_derived(value: Derived) -> int:
    return value.double


@task
def takes_positive(value: Positive) -> int:
    return value.n


class Unprintable(Exception):  # noqa: N818 - named for what the test needs of it
    def __str__(self) -> str:
        raise RuntimeError("cannot print")


@task
def fail_unprintably() -> None:
    raise Unprintable


def tripled(n: int) -> int:
    return 3 * n


# Not decorated: the compiler writes the entrypoint of the function itself.
triple = task(tripled)


def not_a_task(n: int) -> int:
    """Annotated and plain, as a task's function is, and never made a task."""
    return n


@task(retry=Retry(max_attempts=2))
def with_options(n: int) -> int:
    return n


class Jobs:
    @task
    def method(n: int) -> int:  # noqa: N805 - a task in a class is called without one
        return n

    @staticmethod
    @task
    def static(n: int) -> int:
        return n
