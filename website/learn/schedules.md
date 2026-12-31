---
title: Schedules
description: What cron, daily and every mean, how a scheduled run is created once, what a missed time does, and pausing.
---

# Schedules

A flow that has to run every night needs someone to start it, once for each night. That has to hold when the leader dies at three in the morning, and when nobody led for an hour.

## Three ways to say when

```python
from datetime import UTC, datetime, timedelta

from ostro import cron, daily, every, flow, task


@task
def tick() -> None:
    pass


@flow(namespace="tutorial", schedule=cron("30 6 * * mon-fri", tz="Europe/Amsterdam"))
def weekday_mornings() -> None:
    tick()


@flow(namespace="tutorial", schedule=daily(at="03:00", tz="America/New_York"), catch_up="latest")
def nightly() -> None:
    tick()


@flow(
    namespace="tutorial",
    schedule=every(timedelta(hours=6), anchor=datetime(2026, 1, 1, 2, tzinfo=UTC)),
    catch_up=timedelta(days=2),
)
def four_times_a_day() -> None:
    tick()
```

| Schedule | Due |
| --- | --- |
| `cron(expression, tz="UTC")` | When the five fields match: minute, hour, day of month, month, day of week. |
| `daily(at="00:00", tz="UTC")` | Every day at `at`. It is a cron schedule. |
| `every(interval, anchor=...)` | At the anchor plus or minus whole intervals. |

A cron field takes `*`, numbers, ranges, steps and lists. Months and weekdays also have names. `L` is the last day of the month, and `5#3` is the third Friday. If both the day of month and the day of week are restricted, either one is enough. Time zones are IANA names.

An interval is between one second and ten years. The default anchor is 1 January 1970 UTC, so hourly and daily intervals fall on whole UTC hours and days. The anchor only places the due times. An anchor in the future does not delay the first run.

A schedule covers time from the first publication of the flow. A new version with the same schedule keeps its place. A changed schedule starts from the time it was published, and so does a flow that is published again after it was deactivated.

## When the clocks change

`every` counts elapsed time, so clock changes do not touch it. Cron works on the wall clock of its zone, and follows Airflow's rules.

| Hour field | The hour that is repeated | The hour that is skipped |
| --- | --- | --- |
| `*` or `*/1` | A run for each of the two passes | No run |
| Anything else | One run, at the later pass | The run moves forward, past the gap |

## The run that a schedule creates

Each scheduled run has a key: the text of its due time in UTC, such as `2026-12-17T06:00:00Z`. The same text is the run's partition, which a task reads as `ostro.context().partition`.

A scheduled run is given no parameters, so every parameter of a scheduled flow needs a default. The compiler refuses one without.

A scheduled run is not created twice.

- The leader writes the run and the fact that the due time is handled in one batch. Either both are in the journal or neither is.
- A flow has at most one run for a key. Postgres holds each pair of flow and key, and refuses the same pair again.
- A trigger by hand cannot take a key in this form. It is refused.

<TimeLine of="leader" />

## Missed times

A due time is missed when no leader handled it in time. `catch_up` on `@flow` says what happens then.

| `catch_up` | After several due times were missed |
| --- | --- |
| `"none"` (default) | None of them gets a run. The schedule goes on with the next. |
| `"latest"` | The most recent one gets a run. |
| a `timedelta` | Every one within that long before now gets a run, oldest first. Older ones are dropped. |

::: info A single late time still runs
With `"none"`, if exactly one due time has passed unhandled, the leader still creates its run, however late. Nothing is dropped until a second one passes.
:::

Runs beyond `max_active_runs` of the flow are queued.

## Pause and resume

A paused schedule creates no runs. Runs that exist go on, and triggers by hand are accepted. Publishing the flow again does not resume it.

On a resume, the next run is for the first due time after the resume. Nothing is made up for the pause, whatever `catch_up` says. A pause needs the feature `schedule-pause` to be enabled on the cluster. [Pause a schedule](/guides/pause-a-schedule) has the steps.
