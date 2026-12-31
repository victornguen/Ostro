---
title: Pause a schedule
description: Stop a flow's schedule for a while and resume it, and know what happens to the times in between.
---

# Pause a schedule

A paused flow gets no runs from its [schedule](/learn/schedules) until you resume it. Use this during an incident or a migration, when you want to keep the flow and go on triggering it by hand.

::: info
%product% is an early prototype, not usable yet.
:::

## Before the first pause

Pausing is a feature that a cluster enables once, when every node runs a build that knows it. It cannot be undone:

```sh
ostro-server enable-feature schedule-pause
```

Until then a pause is refused with `the feature schedule-pause is not enabled on this cluster`. The local stack enables it when it starts.

## From the console

Open the flow's page and select **Pause schedule**. The button does not ask first: the same button, now **Resume schedule**, takes it back. The list of flows marks the flow `Paused`, and its next due time reads `paused`.

The button is there only for a flow that has a schedule.

## From the command line

```sh
ostro-server pause tick
ostro-server resume tick
```

On the [local stack](/guides/local-stack), where `tick` runs every five minutes:

```sh
docker compose run --rm cli pause tick
docker compose run --rm cli resume tick
```

A command prints nothing when it succeeds. Pausing a paused flow changes nothing. A name that was never published is refused.

## While the flow is paused

- The schedule creates no runs.
- Triggers by hand are accepted.
- Queued runs start, and running runs go on and are retried.
- Publishing the flow again does not resume it, also with another schedule. Only a resume does.

A pause is not the same as `deactivate`, which also refuses triggers by hand, and which a publish undoes.

## When you resume

The next run is for the first due time after the resume. No run is made for a time that passed during the pause, whatever the flow's catch-up policy is. A due time equal to the time of the resume counts as part of the pause.

<TimeLine of="pause" />

To do the work of a missed time, [trigger a run by hand](/guides/publish-and-run#trigger-a-run), with a key of your own. Such a run has no partition: neither `trigger` nor the console lets you give one. A task that reads `ostro.context().partition` gets none.

## Times close to the pause

A pause takes effect when the leader records it.

- A due time from before the pause has a run only if the leader created the run first. A pause close to a due time may or may not have that time's run.
- A new leader may be catching up on times it missed. A pause then stops the rest of that catch-up for good.

## What a pause does not do

- It does not end by itself. A forgotten pause stays.
- The flow does not show who paused it, when or why.
- There is no command that pauses all flows, or a flow's queued runs.

The record behind this is `docs/adr/0021-pausing-a-schedule.md`.
