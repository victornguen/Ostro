# 0014. The agent's spool writes in batches

Status: accepted, 2026-12-20.

## Why

With real agents and 1,000 tasks per second asked, one agent started no more than 466 per second on the shared test
machine, with 50 slots or 200, and four agents together no more than 646 (`docs/evidence/gate-start-rate.md`). The
cap was the spool's writer thread: it did one write after another, each a whole file synced, renamed and its
directory synced, six syncs per attempt (two for the record, three for the result and the removal of the record, one
for the removal of the settled result). At 466 started per second the thread was busy 99% of the time, and a record
waited behind every write queued before it, so the start line went out about 30 ms after `Start`. With the agent's
directory on a memory file system, the same code started 982 to 1,000 tasks per second with one agent: nothing else
held it back at that rate.

## Decision

The writer thread takes every write queued at the moment it is free (`Spool::apply`). It cuts them, in the order
asked for, into batches in which no attempt comes twice and the epoch at most once: a write that touches an attempt
already in the batch, or a second epoch, starts the next batch. So no two writes of a batch touch one file. Each
batch is done in turn:

1. Each file of the batch is written whole to its side file and synced, on up to 16 threads at once (a batch with
   one file syncs it on the writer thread): the file system commits syncs that wait together in one go, where one
   after another each waits for a commit of its own. All of them are done before the next step.
2. Each side file is renamed into place, in the order the writes were asked for.
3. Each directory that took a file is synced once. A write whose directory sync fails fails.
4. Only then is anything removed: the record of an attempt whose result the batch put on disk, and the files that
   `Unrecord` and `Forget` name. The records' directory is synced once more if anything was removed.

When every batch is done, the writes are answered: `Recorded` for each record, `Finished` for each result, in order.

The format on disk, the file names and what a restarted agent reads are unchanged. A batch of one write does what a
write did before.

## Why it is still safe

- **A record is on disk before its start line.** The agent writes the start line only on `Recorded`, which comes
  after step 3: the record's content was synced before its rename, and the rename by the directory sync.
  `a_batch_is_on_disk_before_any_of_it_is_answered` checks the order of what the disk did against the answers, and
  fails when the directory sync is left out.
- **A result is on disk before it is told.** `Finished` comes after step 3 in the same way.
- **A record never goes before its result is on disk.** The removal in step 4 comes after the results' directory
  was synced in step 3; the same test fails when the removals are moved before the syncs. A result the disk refused
  keeps its record, as before.
- **Writes of one attempt keep their order.** Batches run one after another, and a batch holds at most one write of
  each attempt and one epoch, so putting every file before removing any changes nothing that one write after another
  would have left. This does not rest on how the agent queues its writes: a removal and then a put of one attempt
  ends with the put on disk, two results of one attempt with the second whole, and of several epochs the last wins
  (`a_removal_then_a_put_of_one_attempt_in_one_batch_keeps_the_put`,
  `two_results_of_one_attempt_in_one_batch_leave_the_second_whole`, `a_batch_of_several_epochs_keeps_the_last`; the
  first two fail on the batch without the cut). A record and its result fall in two batches. They queue together only
  when a process ends before its start line: a task's own result waits for the record's answer.
- **A crash in the middle of a batch.** Nothing of the batch was answered, so no start line went out and no result
  was sent for it. Each file is there whole or not at all, as before: side files are removed when the spool opens. A
  record that made it to disk without a start line is reported by the next agent as a failure that may be retried,
  as a crash between a record and its start line always was.
- **Threads.** The syncing threads are joined before any rename; one that cannot be started leaves its files to the
  writer thread itself. No lease timer waits for them: the writer thread was already apart from the agent's loop.

## Cost

A write now waits for the batch it falls in: under load a record waited for its batch's syncs instead of for every
write queued before it, which is shorter: `Start` to the record on disk, at 1,000 asked, 30 ms at p50 before, 4.5 ms
after (`docs/evidence/gate-start-rate.md`). Up to 16 short-lived threads per batch of more than one file.

## Not changed

The kill path, the process table reads and the runner host, though measured (same document). The runner host forks
one task process at a time and was what limited one agent in those runs. The gate's rate was met in 4 of 5 runs with
two agents and 3 of 3 with four, on a busy machine, with this batch before its per-attempt cut and on `98eea1f`,
without the runner commits this change sits on; more agents were not run.
