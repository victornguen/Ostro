# 0004. One statement per batch, fenced by the lease

Status: describes the earlier design; replaced by 0008 (leader, fence, takeover) and 0007 (batches and limits). It stood
as: accepted, 2026-12-17.

## Decision

- A batch is **one SQL statement** (`crates/store/src/commit.sql`). Every part reads from a CTE that selects the lease row
  with the core's epoch `for share`. If another core has taken over, that CTE is empty and nothing is written. One
  statement is one transaction and one round trip.
- A takeover updates the same row, so it waits for a batch that is being written and then reads a complete journal.
- A failed or doubtful commit is never repeated. The core steps down and the next one rebuilds its state from the
  journal, which shows whether the batch was stored.
- Messages that follow from a batch leave only from `Leader::deliver`, after the commit. Batches without changes, such as
  answers to heartbeats, leave only while the lease is valid by the node's own monotonic clock.
- All cores take the time from the database at the takeover and then count with a monotonic clock. Clocks of different
  nodes cannot disagree, and a clock correction cannot end leases early.
- The lease is renewed every 3 s, lasts 10 s, and standbys ask for it every second. A node that led for less than a
  minute waits twice as long before it takes the lease again, up to 64 s: a batch that the journal refuses comes back
  with every takeover, and the pause leaves time for a fix or for another node. Such a batch is logged by its ids only.
- The active core has database connections of its own. Reads for the gateway cannot hold up a commit or the renewal of
  the lease, which would cost the leadership.
- A batch has at most 5,000 rows and 16 MiB of XCom values. A core that holds as much stops reading requests until it
  has written them, so the gateway and the agents wait and no single write becomes long enough to cost the lease.
- The schema is migrated by the node that has just taken the lease, before it reads the journal: nobody else writes
  then. A node that starts as a standby changes nothing, so a new version cannot lock tables under the active core.
- A node ends when its core's task ends for any reason, also a panic, so that whatever supervises it starts it again.
  On SIGTERM it closes the agents' streams and stops. It does not hand the lease over, see below.
- Times are `timestamptz` and rows travel as JSON. That is slower than binary arrays, but short. The load test shows
  whether it matters.

- The journal refuses whole batches, so input is checked at the gateway: names, keys, JSON, times and sizes. A result that
  cannot be stored counts as a failed attempt. Sending it back would only make the agent repeat it to every new core.
  A message from an agent that cannot be read gets an answer that makes the agent stop sending it; it does not end the
  stream. Numbers that the core keeps in 16 or 32 bits have range checks in the schema.
- A read of the journal that fails while a trigger is checked fails that one request. It does not depose the core.

- A trigger for a logical date that has a run already is refused, as in Airflow: `ExternalTaskSensor` expects exactly one
  run for a date and would wait for ever with two. The leader asks the journal before it creates the run. The journal has no
  constraint for it, because a violation would stop the core instead of one request. **Gap:** if somebody triggers a run by
  hand for a date that the schedule reaches later, both are created, where Airflow would skip the scheduled one.

## An agent that restarts

Attempts of an agent that died would keep their slots for 12 minutes. A restarted agent finds the results and markers of
its predecessor in its directory, hands them in, and then confirms that the predecessor is gone. A file lock makes sure
that the directory has one user. A new agent elsewhere cannot know this: then the 12 minutes apply, unless something
calls `WorkerGone`. A watcher that does so when Kubernetes confirms the end of a pod is not built.

## Not built

- **Authentication and TLS.** Anyone who reaches the port can act as an agent or administrator, and an agent can report on
  attempts of others or declare another agent dead. The server refuses any address but localhost unless
  `OSTRO_NO_AUTH=yes` is set. Both are needed before any shared use; the worker name must then come from the
  authenticated identity.
- **Outbox and history database.** Nothing reads an outbox yet, so there is none. Finished runs stay in `run`.
- **XCom values over 64 KiB**, which need object storage. The agent must fail the task with a clear message.
- A core that is shut down on purpose does not give its lease back, so a planned restart also takes about 10 s.
- A graph is checked again when the journal is read. A check that is made stricter later would keep the core from
  starting if a published DAG fails it, so such a change needs a migration. No journal is older than the checks so far.
