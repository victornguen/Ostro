"""Records what the Python SDK writes, for the Rust tests to compare against, into ../fixtures.

From the repository's root:
    PYTHONPATH=python python/.venv/bin/python sdk/rust/tests/python/record.py
"""

import enum
import json
import math
import random
import struct
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from ostro import Limit, Ref, Retry, Schema, Table, after, container, cron, every, flow
from ostro.__main__ import write
from ostro.compiler import compile_flow
from ostro.runner import _json_text, _scalar, _schema, _UnfitError
from ostro.types import describe, mismatch

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures"


class Color(enum.Enum):
    Red = "red"
    DarkBlue = "dark_blue"


class Line(Schema):
    sku: str
    qty: int


class Order(Schema):
    order_id: int
    day: date
    at: datetime
    amount: Decimal
    rate: float
    paid: bool
    note: str | None
    color: Color
    lines: list[Line]
    extra: dict[str, int]


ROWS = [
    Order(
        1,
        date(2026, 1, 2),
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        Decimal("9.50"),
        0.25,
        True,
        None,
        Color.Red,
        [Line("a-1", 2)],
        {"b": 2},
    ),
    Order(
        -7,
        date(1999, 12, 31),
        datetime(2026, 7, 8, 9, 10, 11, 120000, tzinfo=UTC),
        Decimal("-0.001"),
        3.0,
        False,
        'Zürich "quoted"\n\ttab',
        Color.DarkBlue,
        [],
        {},
    ),
]

DATABASE = Limit("database", 4)


class Sale(Schema):
    """A record of the flow `golden`: an `Order` without the enum, which not every SDK describes."""

    order_id: int
    day: date
    at: datetime
    amount: Decimal
    rate: float
    paid: bool
    note: str | None
    lines: list[Line]
    extra: dict[str, int]


# A float without a fraction, which must be written `1.0`.
SALE = Sale(
    1,
    date(2026, 1, 2),
    datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
    Decimal("9.50"),
    1.0,
    True,
    None,
    [Line("a-1", 2)],
    {"b": 2},
)


def command(name: str) -> list[str]:
    return ["pipeline", "ostro", "task", name]


extract = container(
    command=command("extract"),
    inputs={"day": date, "n": int},
    output=Ref[Table[Sale]],
    name="extract",
    retry=Retry(
        max_attempts=3, delay=timedelta(seconds=10), backoff=2.0, max_delay=timedelta(minutes=10)
    ),
    timeout=timedelta(minutes=2),
    lease=timedelta(minutes=1),
    limits=[DATABASE.use(2)],
)
count = container(
    command=command("count"),
    inputs={"orders": Ref[Table[Sale]]},
    output=int,
    name="count",
    limits=[DATABASE],
)
ids = container(
    command=command("ids"), inputs={"orders": Ref[Table[Sale]]}, output=Ref[list[int]], name="ids"
)
report = container(
    command=command("report"),
    inputs={
        "count": int,
        "ids": Ref[list[int]],
        "tag": str | None,
        "order": Sale,
        "ratio": float,
        "eps": float,
    },
    output=None,
    name="report",
    rule="all_done",
)
ping = container(command=command("ping"), inputs={}, output=None, name="ping")


# The likeness flow: each SDK writes it in its own language, and its compile step must give
# golden.json byte for byte.
@flow(
    namespace="examples",
    schedule=cron("30 6 * * mon-fri", tz="Europe/Berlin"),
    catch_up=timedelta(days=1),
    max_active_runs=1,
    max_active_tasks=4,
)
def golden(day: date = date(2026, 1, 2), n: int = 10) -> None:
    rows = extract(day=day, n=n)
    total = count(rows)
    listed = ids(rows)
    done = report(count=total, ids=listed, tag="Zürich \x7f 😀", order=SALE, ratio=n, eps=1e-05)
    first = ping()
    ping.named("ping_last")()
    ping()
    after(first, done, total, total)


@flow(
    namespace="examples",
    schedule=every(timedelta(minutes=5), anchor=datetime(2026, 1, 1, tzinfo=UTC)),
    catch_up="latest",
)
def tick() -> None:
    ping()


def floats() -> list[str]:
    """Floats as `repr` writes them: the edges of its two forms, then the same random ones."""
    edges = [
        0.0,
        -0.0,
        1.0,
        100.0,
        0.1 + 0.2,
        0.0001,
        0.00012,
        0.00001,
        -0.00001,
        2.5e-7,
        1e15,
        1e16,
        -1.5e16,
        123456789012345678.0,
        1.5e300,
        5e-324,
        2.2250738585072014e-308,
        1.7976931348623157e308,
        # Halfway between two shortest forms: Python takes the even one.
        1059438285926254.2,
    ]
    some = random.Random(1)
    bits = [struct.unpack("<d", struct.pack("<Q", some.getrandbits(64)))[0] for _ in range(200)]
    near = [
        some.randrange(1, 10 ** some.randrange(1, 18)) * 10.0 ** some.randrange(-22, 8)
        for _ in range(200)
    ]
    return [repr(value) for value in edges + bits + near if math.isfinite(value)]


def takes(kind: type, value: str) -> bool:
    try:
        _scalar(kind, value, "x")
    except _UnfitError:
        return False
    return True


def forms() -> dict[str, dict[str, bool]]:
    """Which texts the runner takes as a date, a datetime and a decimal."""
    dates = [
        "2026-12-31",
        "2024-02-29",
        "2026-02-29",
        "0001-01-01",
        "0000-01-01",
        "9999-12-31",
        "10000-01-01",
        "2026-13-01",
        "2026-04-31",
        "2026-1-01",
        "20261231",
        "2026-W53-1",
        "2026-12-31T00:00:00",
        " 2026-12-31",
        "2026-12-31 ",
        "banana",
        "",
    ]
    at = "2026-12-31T06:00:00"
    # No offsets with microseconds: Python takes some of them, the SDKs take none.
    offsets = [
        "",
        "+00:00",
        "-00:00",
        "+05:30",
        "-03:30",
        "+05:30:00",
        "+05:30:15",
        "-00:00:15",
        "-00:00:00",
        "Z",
        "+0000",
        "+00",
        "+23:59",
        "+23:59:59",
        "+24:00",
        "+25:00",
        "+05:75",
        "+05:30:60",
    ]
    times = [at + offset for offset in offsets] + [
        "0001-01-01T00:00:00",
        "0000-12-31T06:00:00",
        "2026-12-31T23:59:59.000001",
        at + ".000000",
        at + ".1",
        at + ".123",
        at + ",000001",
        at + ".123456+05:30",
        "2026-12-31 06:00:00",
        "2026-12-31t06:00:00",
        "2026-12-31T06:00",
        "2026-12-31T06",
        "2026-12-31",
        "2026-12-31T24:00:00",
        "2026-12-31T06:60:00",
        "2026-12-31T06:00:60",
        "2026-02-29T06:00:00",
        "banana",
        "",
    ]
    numbers = [
        "9.50",
        "1E+3",
        "NaN",
        "9,50",
        "1e3",
        "007",
        "0",
        "-0",
        "-0.00",
        "00",
        "0.0",
        "1000",
        "1.5E+3",
        "15E+2",
        "1E+03",
        "1E3",
        "1.0E+1",
        "1E+0",
        "0E+0",
        "0E+3",
        "1E-7",
        "0.0000001",
        "0.000001",
        "1E-6",
        "0E-7",
        "0.0000000",
        "0.000000",
        "+1",
        "1.",
        ".5",
        "1_000",
        " 1",
        "-NaN",
        "sNaN",
        "NaN123",
        "NaN0",
        "NaN012",
        "nan",
        "Infinity",
        "-Infinity",
        "inf",
        "--1",
        "1E",
        "E+1",
        "1.2.3",
        "banana",
        "",
    ]
    some = random.Random(1)
    for _ in range(150):
        digits = tuple(some.randrange(10) for _ in range(some.randrange(1, 12)))
        number = Decimal((some.randrange(2), digits, some.randrange(-15, 6)))
        # As str writes it, and in two other forms, which are the same text only now and then.
        numbers += [str(number), number.to_eng_string(), format(number, "f")]
    return {
        "date": {value: takes(date, value) for value in dates},
        "datetime": {value: takes(datetime, value) for value in times},
        "decimal": {value: takes(Decimal, value) for value in numbers},
    }


def text(value: object) -> str:
    return json.dumps(value, sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def main() -> None:
    limits: dict[str, int] = {}
    for target in (golden, tick):
        compiled = compile_flow(target, image="none", pool="default")
        limits |= compiled.limits
        write(FIXTURES / f"{compiled.ir['id']}.json", compiled.ir)
    write(FIXTURES / "limits.json", limits)
    (FIXTURES / "floats.json").write_text(text(floats()))
    (FIXTURES / "forms.json").write_text(text(forms()))

    table = _schema(Table[Order])
    row = {"kind": "record", "fields": table["type"]["columns"]}
    rows = b"".join(_json_text(row, item, "row") + b"\n" for item in ROWS)
    (FIXTURES / "orders.jsonl").write_bytes(rows)
    value = _schema(list[int])
    (FIXTURES / "schemas.json").write_text(text({"table": table, "value": value}))

    # No space: a worker lists programs separated by spaces, so the compile step refuses one.
    odd = container(command=['/opt/jobs/prög\x7f"\\😀', "ostro", "task", "x"], inputs={}, name="x")

    @flow(namespace="examples")
    def escaped() -> None:
        odd()

    task = compile_flow(escaped, image="none", pool="default").ir["tasks"][0]
    (FIXTURES / "escaped.json").write_text(
        text({key: task[key] for key in ("entrypoint", "code_hash")})
    )

    class Writer(Schema):
        a: int
        b: str

    class Reader(Schema):
        a: float
        c: str

    pairs = {
        "int into float": (float, int),
        "float into int": (int, float),
        "wider record": (Line, Order),
        "missing field": (Reader, Writer),
        "item": (list[str], list[int]),
        "into optional": (int | None, int),
        "from optional": (int, int | None),
        "anything into dict": (dict, list[int]),
    }
    said = {}
    for name, (reader, writer) in pairs.items():
        said[name] = {
            "reader": describe(reader),
            "writer": describe(writer),
            "why": mismatch(describe(reader), describe(writer)),
        }
    (FIXTURES / "mismatch.json").write_text(text(said))


if __name__ == "__main__":
    main()
