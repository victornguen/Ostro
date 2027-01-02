# 0025. What an agent says of itself when it connects

Status: accepted, 2026-12-30; amended by 0037, for the feature `secrets` and for what the runner host can do.

Agents and the control plane are not replaced at the same moment, so for a while agents of two builds serve one pool.
Until now the leader could not tell them apart. It gave every task to the least loaded agent with room, whether or not
that agent could run it.

## Decision

**`Up` carries the number of the protocol and a list of features.** The number is 2 for every agent from this build on;
an agent from before sends none, which reads as 0. The leader logs it and tells it in `GetAgents`, and decides nothing
by it. A feature is a short lower-case name of something the agent can do beyond what every agent
can. The leader takes at most 100 of them, each as long as any name. One that it does not know is kept and changes
nothing.

**Features are strings, not an enum or a set of bits.** Agents are often newer than the leader, and a leader must be
able to keep, log and show a name that it does not know. A number would need a table that both sides share, and in a log
it would say nothing. There is no register of features either: the names there are, `code` and since 0037 `secrets`,
stand beside the code that asks for them (`Flow::needs` in `crates/core/src/ir.rs`).

**Work that needs a feature goes only to an agent that said it.** A flow whose image begins with `code:`, which is
packed code, needs `code`; a task that declares secrets needs `secrets` (0037). An agent says `code` where its operator
allows it (0026), and `secrets` where its operator says where they are. One from before `code` would not fail such a
task: it would run whatever its own runner host has under the same entrypoint. So the rule fails closed.

- A task that no connected agent of its pool can take stays ready. It takes no slot, reserves no limit, and the tasks
  behind it in the pool go out past it. It goes out when an agent with the feature connects.
- The same holds where such agents are connected and full: the task waits for one of them, and the others go on with
  other work.
- The console says which feature is missing, in which pool and how many agents are connected there (`FeatureMissing`),
  and says it before any limit: no limit that gets free helps such a task. Where agents with the feature are connected,
  `PoolWait` counts only those. Where no agent of the pool is connected at all it stays the `PoolWait` it was.
- Such a run ranks as `READY`, with those that wait for an agent, and not as `NEVER_FITS`, with those that wait for
  something only a person can change. The one agent with the feature may be reconnecting, and then the wait ends by
  itself. The leader cannot always tell that from a feature that no agent will ever have: after a takeover it knows
  only the agents that have come back. Within a rank the longest wait comes first, so one that does need a person rises.

**The feature is checked three times**, each time against the agent's latest `Up`, because an agent may come back under
its name with an older build while an assignment to it is open.

1. When the task is assigned.
2. When an open assignment would be sent again to an agent that came back. It is not sent to one without the feature,
   and ends at its accept deadline, as one that nobody accepted.
3. When an agent accepts, or asks again for the start. An agent without the feature gets `Abandon`, and no user code has
   run.

**What was decided for one stream of an agent never goes to a later stream of that name.** A message waits for its
commit, and by then the name may belong to another build. So the server keeps, for each agent, the number of the stream
whose `Up` the core has been given, puts it on each message when that is decided, and drops the message if the agent has
another stream when the commit is through. The number is not that of the newest stream: the `Up` of that one may still
wait for its turn, and the core has not decided anything for it yet. With the checks above it follows that an agent
that did not say the feature is neither sent such work nor told to start it.

Nothing is lost with a dropped message, because the later stream's `Up` comes to the core after what was decided, and is
answered from the state that this left. An open assignment is sent again, if the agent can run it. An attempt that is no
longer the task's is abandoned or killed again, and one that is being cancelled is killed again. After its `Up` an agent
asks for the start of what it has prepared, sends its results again and renews its leases, so `Start`, `Settled` and
`Renewed` come again too.

After an `Abandon` the slot and the limits are free at once and the task is ready again, without a retry spent. That
is safe for the same reason as with any abandoned assignment: no start was given for that token, and none will be, as
the next attempt has another. Only an attempt that is already recorded as running, say by a leader from before this
record, is treated otherwise: it is not started without the feature either, but it may run, so it keeps its slot until
its lease and the margin are over.

**Nothing of it is in the journal.** Agents never were, so there is no new fact and no feature of the journal (0012). A
new leader learns it from the agents as they connect.

**The runner host says a number too**: `{"host": {"protocol": 1}}`. The agent takes a host that says 1, or none, which
is 1: a host from before the field. An agent that runs published code takes none that says no number, as it may not know
packed code (0026). The agent refuses any other number, says in its log both numbers and which side is older,
and closes the connection. The host then exits and is started again after a pause that doubles up to 10 s, and each
time the log says the same. The agent has no room meanwhile (0010), so no task is lost to it. An agent reads the number
even if a later host says more beside it.

Both sides of this changed at once. An agent from before this record refuses a host that says a number, as it refuses
any field it does not know: it closes the connection and logs that its first line does not parse, without the reason.
The two are installed separately, so that pair, an older agent with a newer `ostro` package, can come about. It is not
carried, because no agent is deployed yet.

## Limits

- **A console beside an older leader.** While the leader is of an older build and this node is not, the leader gives any
  task to any agent. It does not say `by_feature` in `GetAgents`, and the page then counts every agent of the pool and
  names no feature. A console of an older build beside a new leader does not know the reason, and says that agents have
  room.
- **An older leader does not ask.** After a roll-back of the control plane packed code goes to any agent again, so a
  flow of packed code is published only once a roll-back to a build before this one is ruled out. An agent that knows
  packed code and may not run it refuses such work by itself, at the platform's cost (0026); one from before 0026 runs
  what its own runner host has.
- **The other direction is only logged.** An agent that gets a message of a kind it does not know logs a warning and
  goes on; the leader is not told. If it was an assignment, the leader sees one that nobody accepts, takes it back
  after 10 s and gives it out again, perhaps to the same agent. A new field in a known message is not noticed at all.
  So a change that an older agent must not miss comes with a feature, and the leader does not send it to an agent that
  lacks that.

## Not built

- Any negotiation. The agent states, and the leader chooses.
- A hello of the control plane, by which an agent could see which leader it talks to.
- A page of the console that lists the features of each agent. `GetAgents` has them, and the leader's log at each
  connection.
- Agents of an older build in the upgrade test. An agent that says nothing is played in
  `packed_code_waits_for_an_agent_with_the_feature_and_the_console_says_so` (`crates/server/tests/console.rs`); the
  binary of an older agent was not run against this control plane.

## Checked by

`crates/core/tests/features.rs`; the server test above;
`a_host_is_taken_if_it_speaks_the_agents_runner_protocol_and_refused_in_words_if_not` in
`crates/agent/tests/agent.rs`. In `crates/server/tests/leader.rs`,
`work_that_was_on_its_way_to_an_agent_does_not_reach_the_one_that_took_its_name` and
`a_start_that_was_on_its_way_to_an_agent_does_not_reach_the_one_that_took_its_name` hold up commits while the agent is
replaced; `what_an_agent_did_not_hear_is_said_again_after_its_next_up` in `crates/core/tests/facts.rs` has the rest.
In `crates/core/tests/wait.rs`, a property test compares what the console says of each task with what the pass did,
with packed code among the flows and agents with and without the feature.

In four of ten random plans of the simulator some versions of the flows are packed code and some agents lack the
feature, or have it or lack it after a crash; some of those that lack it say nothing at all. Now and then an agent is
replaced under its name by one without the feature just as it is assigned packed code. The simulator checks each
assignment against what the agent said last, by an account of its own, and each assignment that arrives and each start
against what that agent can do, and it replays each pass
(`inv2_work_that_needs_a_feature_goes_only_to_agents_that_said_it`).
