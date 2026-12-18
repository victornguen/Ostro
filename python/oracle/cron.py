"""Records what Airflow's own cron code answers, for the Rust port to be tested against.

cd python && uv run python -m oracle.cron > ../crates/core/tests/fixtures/cron.json
"""

import contextlib
import json
import sys
from datetime import UTC, datetime

from airflow._shared.timezones.timezone import coerce_datetime
from airflow.timetables.trigger import CronTriggerTimetable

CRONS = [
    "* * * * *",
    "*/15 * * * *",
    "30 * * * *",
    "0 3 * * *",
    "30 2 * * *",
    "30 1 * * *",
    "0 */2 * * *",
    "0 0,12 * * *",
    "15 1-3 * * *",
    "0 9 * * 1-5",
    "0 0 1 * *",
    "0 0 29 2 *",
    "0 0 13 * 5",
    "0 6 * * 0",
    "0 6 * * 7",
    "45 23 31 12 *",
    "0 2 * 3,10 sun",
    "5 4 * * mon,wed",
    "0 0 */10 * *",
    "59 1 * * *",
    "5/10 * * * *",
    "10-30/5,50 */3 * * *",
    "0 0 L * *",
    "0 8 * * 5#3",
    "0 8 * * 1#1,3#2",
    "0 8 */10 * 1",
    "0 0 * JAN-mar *",
    "0 9 * * 5-7",
    "0 0 * * */2",
    "0 12 1-7 * 1",
    "0 4 L * 2",
    "0 4 1,L 2 *",
    "0 4 * * 0-7/3",
    "7 1-23/4 * * *",
    "0 22-2 * * *",
    "0 5 * * fri-mon",
    "0 5 * nov-feb *",
    "0 0 31 * *",
    "0 0 */2 * 1",
]
ZONES = [
    "UTC",
    "Europe/Amsterdam",
    "America/New_York",
    "Australia/Lord_Howe",
    "Asia/Kolkata",
    "America/Sao_Paulo",
]
# Ordinary days, both European and American clock changes of 2026, Lord Howe's half hour, a leap year.
STARTS = [
    "2026-01-15T10:20:30",
    "2026-03-28T22:00:00",
    "2026-03-29T00:30:00",
    "2026-03-29T01:00:00",
    "2026-10-24T22:00:00",
    "2026-10-25T00:30:00",
    "2026-10-25T01:30:00",
    "2026-03-08T06:30:00",
    "2026-03-08T07:00:00",
    "2026-11-01T04:00:00",
    "2026-11-01T05:30:00",
    "2026-11-01T06:15:00",
    "2026-04-04T14:00:00",
    "2026-04-04T15:10:00",
    "2026-10-03T15:00:00",
    "2027-12-31T23:59:59",
    "2028-02-28T12:00:00",
]


def ms(value):
    return int(value.timestamp() * 1000)


def record():
    cases = []
    for expression in CRONS:
        for zone in ZONES:
            timetable = CronTriggerTimetable(expression, timezone=zone)
            for start in STARTS:
                current = coerce_datetime(datetime.fromisoformat(start).replace(tzinfo=UTC))
                following, cursor = [], current
                for _ in range(4):
                    cursor = timetable._get_next(cursor)
                    following.append(ms(cursor))
                cases.append(
                    [expression, zone, ms(current), following, ms(timetable._get_prev(current))]
                )
    return cases


def main():
    with contextlib.redirect_stdout(sys.stderr):  # Airflow logs warnings to stdout
        cases = record()
    print("[\n" + ",\n".join(json.dumps(case) for case in cases) + "\n]")


if __name__ == "__main__":
    main()
