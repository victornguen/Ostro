# 0012. New journal content behind a feature, and a failure's cause

Status: accepted, 2026-12-19. Two points marked provisional below are not yet confirmed by the owner.

## Decision

**New content is written in two steps.** A binary first learns to read it; an operator enables it, once every node
runs such a binary, with `EnableFeature` (`ostro-server enable-feature NAME`). That records one `FeatureEnabled
{ at, feature }` fact, and from then on the leader writes the new content. Until then a node writes exactly the
bytes the binaries before the feature write, journal and snapshots alike: `crates/core/tests/golden.rs` compares them
with files written before the feature existed, and its second pair (`feature-*`) pins the new form. A roll-back is
safe until the feature is enabled, and not after.

- Provisional: `fact::Feature` is an enum of the features this binary knows. A name it does not know is refused where
  it is read: in
  `EnableFeature` (`INVALID_ARGUMENT`), in a fact (`fact::decode`, like an unknown kind) and in a snapshot. The node
  then stops and never leads (`a_standby_that_meets_an_unknown_feature_stops_and_never_leads`,
  `a_node_that_meets_a_snapshot_with_an_unknown_feature_stops_and_never_leads`). So `fold` is never handed an unknown
  name; it refuses a feature enabled twice. If reversed: a name as text, checked by `decide`, `fold` and snapshot
  loading each.
- The state's features, and any other new state, are left out of a snapshot while empty. A binary that knows no
  feature refuses a snapshot with a field it does not know, so it stops at a newer snapshot too.
- A feature cannot be disabled. Enabling one twice records one fact.
- Upcasters for old facts are not built: no fact has changed its form.

**The first feature, `failure-cause`.** A failure an agent reports carries `infra` and `reason`.

- `infra` is set by the agent only, never by a task process: when it failed the attempt for a reason that is not the
  task's (it restarted under the attempt, its runner host was lost, it could not prepare the attempt or record its
  start, it had no random id for it). Provisional: "the runner host was lost" means its connection is closed when the
  task's closes. The two close in either order when the host dies, and a task, which runs as the agent's user, could
  end the host before it exits. A task's own failure, its timeout, a task that cannot run as declared, and a
  task process that ends without an answer while the runner host is connected are the task's: otherwise user code
  could choose its budget by exiting.
- An infrastructure failure of a running attempt is recorded as `TaskFailed { cause: infra }`, the fact an attempt
  lost with its agent already writes, so `fold` did not change for it and no kind was added for it. It spends the
  platform's budget (`INFRA_ATTEMPTS`), never the task's retries, and `retry` is ignored for it. A late one for a
  suspected attempt changes nothing.
- `reason` is text for people: the task's exception type and message, or the agent's own words. The server keeps at
  most 1,000 bytes, cut between characters; `TaskFailed` carries it (`reason`, left out when empty) and the state
  keeps the latest of each task, which `GetRun` shows. Nothing in the core reads it, and no server logs a reason an agent sent.
- Before the feature, every failure is the task's own and has no reason, as before.

## Not built

The simulator does not run nodes of two versions, so a standby that does not know a feature is not one of its faults;
the server tests cover it. The upgrade test between two builds is not part of this record.
