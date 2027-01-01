# 0017. What a task is given and what it returned, in the console's service

Status: accepted, 2026-12-26.

The console's service tells a task's declared inputs and outputs with the pages, and in a call of its own the values
that one task of a run was given and returned, for runs that go on and runs that ended.

## Decision

**Declarations travel with the pages.** `TaskSpec` has a task's inputs, each with where it comes from (a parameter, an
output of another task, a constant), and its outputs with their types. A run's page has the specs and the parameters of
the run's own version, which may be older than the flow's current one. A run that was cancelled before it started has no
tasks on its page and has the specs all the same.

**A reader that has a run's declarations is not sent them again.** They never change, they are most of a large flow's
page, and the app asks for that page every second. So `GetRun` takes `specs_of`, the version whose specs and parameters
the caller has. If it is the run's, the node neither builds nor sends them; the page still names its version. Without
it, or with another version, they are there, so a client that does not know the field gets what it did. `GetPastRun` is
asked once for a page and always sends them.

**Values travel in `GetTaskData`, one task at a time.** On a page of 4,000 tasks they would not fit a message.

- A run that is unfinished is answered for from the node's own state, in the node's loop as a page is, and by the same
  two turns of the listener. The call reads no lease and names no leader: any node says the same.
- A run that ended is answered for from history. A node keeps the tasks of the latest ended runs, but not what they
  returned, which can be a megabyte a task (0015). So for a run that ended it does not answer from what it kept, which
  would read as a task that returned nothing. Without history the call is refused with FAILED_PRECONDITION.
- Between the end of a run and the moment history has read it, the call is answered UNAVAILABLE, with a message that
  says so, and not NOT_FOUND.
- The node has 1 s to say whether the run is among its unfinished ones, the wait for a turn included. If it says nothing
  or refuses, as while it loads its state again with the journal's database away, history is asked all the same. If that
  has no such run that ended, or the node keeps no history, the answer is UNAVAILABLE and not NOT_FOUND: the run may be
  one that goes on.
- History's part follows `GetPastRun` (0016): one limit of 3 s for the wait and the reads, the same two places, the work
  on the rows off the async threads. It is two reads: the run's version and parameters, from which it follows which
  tasks the inputs come from, and then the outputs of all those tasks at once.

**The inputs are computed by the leader's own code.** `ostro_core::leader::inputs` tells what each input of a task is
given; the leader makes an agent's assignment of it, and the console's service its answer. A test compares the two.
Where there is no value the agent is sent null, and the console is told that there is none: the task that makes it did
not succeed (under `all_done` and `any_failed` the reader runs all the same), or the run has no such parameter. The
default of a parameter is recorded with the run when it is created, so it is among the run's own. For a run from before
that was so, no default is made up: its tasks were sent null.

**History keeps outputs from now on.** `task.outputs_json`, added by the second migration, has the outputs of the fact
as JSON text, written by the projector with the task's other columns. Text for the reason the flow's graph is: jsonb
refuses an escaped zero character. No query of a page or a list reads the column, so what those were measured to cost
([history-cost.md](../evidence/history-cost.md)) stands for them.

**The values of one answer take 2 MiB at most.** The outputs come first, then the inputs, each in their order. From the
first value that does not fit on none is given: each of these is marked `left_out`, and the answer counts them. Names
are always given and are not in the 2 MiB: the size of a flow's description, 4 MiB, bounds them.

History reads 16 MiB of outputs at most for one answer, the task's own first, since a task may read from thousands of
others. This counts all that those tasks returned, not only the outputs that are asked for: a task that reads one small
output of each of 17 tasks, which returned 1 MiB each, has inputs left out although their values are small. Inputs from
tasks that were not read are marked and counted as the others.

## What is not recorded

| In the answer | When it is missing | How the answer says so |
| --- | --- | --- |
| a task's outputs | it has not succeeded, or it succeeded before history had the column (null there) | `outputs_recorded` is false |
| an input's value | the task that makes it has not succeeded or its outputs are not recorded; the run has no such parameter | the datum has no value |
| a value that did not fit | the bounds above | the datum has no value and is marked `left_out` |

A task that succeeded and returned nothing has `outputs_recorded` true and no outputs; history keeps an empty list.

## What it costs

**History's writes: not measured.** The outputs add to what history writes, once for each task that succeeds, and to its
size: at most 1 MiB a task, the limit of a result.

**The declarations on a run's page: measured, and the reason for `specs_of`.** Sizes are those of the encoded messages.
"Without" is a row for each task (id, state, attempt, agent, time) and the edges.

| Flow | Page without | Specs add | To build the specs |
| --- | --- | --- | --- |
| 4,000 tasks, two inputs, one `int` output | 452 kB | 708 kB | 1.1 ms (one run) |
| 2,500 tasks, each output a table of 20 columns | 282 kB | 3,132 kB | 9.9 to 10.6 ms |
| 2,500 tasks, each with a constant of 900 bytes | 282 kB | 2,725 kB | 1.4 to 1.6 ms |

So a page with them is about 2.6 times as large for a plain large flow, and about 12 times at the 4 MiB that a flow's
description may take. That would be built every second for each open tab, in the loop that also schedules on the leader.
A client that sends `specs_of` has it built once for each page that is opened. What the larger page does to the start of
tasks was not measured.

Measured on 2026-12-26 on an Apple M4 Pro (14 cores), macOS 27.2.1, rustc 1.100.0, in a release build, with a program
that is not kept: a copy of the function that makes a spec, the real `Flow` and the real messages. The flows are made
up: a chain of tasks `load_partition_of_000000` and up, with an input from a parameter and one from the task before; the
columns are decimals named `column_name_00` and up. Its output, the first three cases once with 4,000 tasks and then
three times with 2,500. The second and the third with 4,000 tasks are over the limit of a flow, so the table has
those with 2,500.

```text
int output: IR 2252116, tasks+edges 451946, specs 707956, built in 1.107292ms
20-column table output: IR 6548116, tasks+edges 451946, specs 5011956, built in 16.95625ms
900-byte constant: IR 6004116, tasks+edges 451946, specs 4359956, built in 2.717417ms
int output: IR 1407616, tasks+edges 282446, specs 442456, built in 850.334µs
20-column table output: IR 4092616, tasks+edges 282446, specs 3132456, built in 10.516416ms
900-byte constant: IR 3752616, tasks+edges 282446, specs 2724956, built in 1.445833ms
int output: IR 1407616, tasks+edges 282446, specs 442456, built in 445.875µs
20-column table output: IR 4092616, tasks+edges 282446, specs 3132456, built in 10.56775ms
900-byte constant: IR 3752616, tasks+edges 282446, specs 2724956, built in 1.504583ms
int output: IR 1407616, tasks+edges 282446, specs 442456, built in 461.125µs
20-column table output: IR 4092616, tasks+edges 282446, specs 3132456, built in 9.927167ms
900-byte constant: IR 3752616, tasks+edges 282446, specs 2724956, built in 1.56875ms
```

## Limits known

- **Outputs from before the column stay unrecorded.** History can be built anew from the facts that the journal still
  has (0016), which brings back those of the last 30 days, or of as many as the journal is kept (0035), and loses the
  runs that are older.
- **During an upgrade** a server of before the second migration cannot take over the writing of history once a newer one
  has migrated it, since sqlx refuses a database with a migration that it does not know. The newer ones go on. Until a
  newer server has migrated it, `GetTaskData` of a run that ended is told that history did not answer. Reasoned from the
  code, not run with an older binary.
- **After a return to the older version** no server writes history until the migration is undone by hand, once no newer
  server runs, since one would migrate again. Scheduling does not wait for it. In the history database, and with the
  outputs lost that were kept there:

  ```sql
  alter table history.task drop column outputs_json;
  delete from history._sqlx_migrations where version = 2;
  ```

  History then goes on where it stopped, with a gap if the journal has let go of facts by then. A test of the store runs
  both statements; the older binary was not run after them.
- **The migration waits 2 s at most for the table**, which a dump of the history database holds for as long as it lasts.
  It is then tried again every 5 s, and history waits. Reads of `task` that come during a try queue behind it.
- **A run that just ended can be answered NOT_FOUND by a node that has started since**, from a snapshot of after the
  end: it does not know of the run, and history has not read the end yet. `GetPastRun` does the same.

## Not built

- Previews of stored tables: a stored value is told by its address, version, checksum, size and schema. Tasks' logs and
  their source were not built here either; they came after (0019, 0018).
- Redaction, and sign-in: whoever reaches the console reads the values, as they already read a run's parameters (0015).
