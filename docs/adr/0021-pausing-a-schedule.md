# 0021. Pausing a flow's schedule

Status: accepted, 2026-12-27.

An operator needs to stop a schedule for a while, during an incident or a migration, without losing the flow. Until now
the only way was to deactivate the flow. That also refuses triggers by hand, and publishing the flow again, which a
deployment does without a thought, activates it.

## Decision

**A pause is a flag of its own.** `SetPaused(flow, paused)`, or `ostro-server pause FLOW` and `ostro-server resume
FLOW`, records the fact `SchedulePaused { at, flow, paused }`, which sets `paused` on the flow. The schedule creates
runs only while the flow is active and not paused. Asking for the state it is in records nothing. A flow that was never
published is refused.

**Publishing never resumes.** No other fact touches the flag: not a new version, not one with another schedule, not the
same version again. Whoever paused the schedule did it for a reason that a deployment does not know, so only a resume
ends it.

**It is independent of whether the flow is active.** Deactivating and activating leave the flag alone, and an inactive
flow can be paused, which holds once it is active again. The two answer different questions: an inactive flow takes no
new runs at all, a paused one takes none from its schedule. While paused, triggers by hand are accepted, queued runs
start, running ones go on and are retried.

**Nothing is made up for the pause.** On a resume the schedule's cursor moves to the time of the resume, as it does when
an inactive flow is activated: a schedule only covers time in which it ran. The next run is for the first due time after
the resume, whatever the flow's catch-up policy. That policy is about time in which nobody led, and an operator who
paused for a day does not expect the day's runs at once. What was missed can be triggered by hand. A due time equal to
that of the resume counts as part of the pause.

**A pause takes effect when the leader decides it.** A due time from before the pause has a run only if the leader
created that run before it recorded the pause. So a pause while a new leader catches up on a backlog stops the rest of
the catch-up for good. A pause close to a due time, within the timer's resolution or longer while the leader is behind,
may or may not have that time's run. The resume starts from its own instant and makes up for none of these.

**The feature is `schedule-pause`.** The fact is a new kind and the flag a new field of a snapshot, which an older
binary refuses, so both wait for the feature (0012). Enable it only once every node runs a binary that knows it: a node
that does not stops following and never leads. Until then `SetPaused` is refused as FAILED_PRECONDITION, "the feature
schedule-pause is not enabled on this cluster", and a snapshot keeps the bytes it has. It keeps them after that too, but
for the feature's name, while no flow is paused. The fourth golden pair (`pause-*`) pins the new form.

## What holds it

- `crates/core/tests/pause.rs`: the rules of the core above, and a leader that takes over a state with a paused flow.
- The simulator pauses and resumes at random. Its own account of the journal fails when a paused schedule creates a run
  or handles a due time, when one makes up for a pause, and when the state's flag differs from the last such fact. After
  every decision it also checks that the leader wakes no later than the next due time of each schedule that runs: a
  schedule that a resume forgot to arm leaves nothing in the journal to judge.
- `a_schedule_paused_at_a_standbys_console_stays_paused_until_it_is_resumed`: three servers, the console and the command
  line. The upgrade test sees the call refused while nodes of two builds run.

## Not built

- Who paused a schedule, when, and why: the journal has the time, the state does not keep it, and there is no sign-in.
- A pause that ends by itself. One that is forgotten stays, so the console has to show it plainly.
- Pausing all flows at once, or a flow's queued runs.
