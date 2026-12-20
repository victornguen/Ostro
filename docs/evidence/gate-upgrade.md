# Gate: a rolling upgrade with a new fact kind, under load

**Result: passed.** Three server processes on one Postgres were replaced one by one, an older build by this one,
while runs went on; rolled back to the older build; rolled forward again; then the new journal content was switched on
(`EnableFeature failure-cause`), and a node of the older build that met it stopped following and did not lead. Every
run succeeded, each task once, and no attempt was lost to the platform. Measured on 2026-12-20 (12:59 to 13:01 UTC) on
commit `8b3c01e` with a clean tree, release build, against an older server built from `b11d361`, a commit of this
branch that knows neither the new fact kind nor the reason of a failure. One run. [Raw output](raw/gate-upgrade.txt).

| | |
| --- | --- |
| Runs, all succeeded | 247 |
| Tasks, each succeeded once | 1,482 |
| Attempts that ran | 1,540 |
| Facts in the journal | 6,907 |
| Leading build, by journal position | older from 0, this from 1,069, older from 2,017, this from 2,752 |
| The feature | `FeatureEnabled` at seq 2,792 |
| Task failures (the flow fails on purpose) | 21 without a reason before the feature (13 under the older build, 8 under this), 37 with a reason after it |
| Takeovers | 9 |
| Attempts suspected | 0 |
| Assignments abandoned | 1, across a takeover (it never ran) |
| Attempts longer than their lease that succeeded first time | 7; 6 across a change of the leading build, 7 across the activation |
| A stopped standby to the next commit | 5 to 111 ms (7 stops) |
| A stopped leader, handing over, to the next commit | 108, 111 and 175 ms |
| A killed leader to the next commit (5 kills, lease 5 s) | min 5,002, p50 5,050, max 5,078 ms |

**What the older node did after the activation.** Still running, it logged `stopped following the journal and will
not lead: seq 2792: unknown fact kind `feature_enabled``. Restarted, it met a snapshot written by this build and
logged `the snapshot at seq 3176 cannot be read: unknown field `reason``, and again did not lead. With both nodes of
this build stopped and only the older one up, nobody led (12.1 s, until a node of this build was started again).

**Each roll started from the build before.** In all three rolls the nodes of the incoming build started from a
snapshot written by the outgoing one (seq 985, 1,941 and 2,714; written 103 ms and 81 ms before the roll began, and in
the third 5 ms after it began, before any incoming node had started), and one of them took the lease on what the other
build had journaled.

## Method

`scripts/old_binary.sh b11d361c1a322afba7fb000f751935644c741cdd DIR release`, then
`UPGRADE_OLD_SERVER=DIR/ostro-server cargo test --release -p ostro-server --locked --test upgrade -- --nocapture`
under `nice -n 10`, on an Apple M4 Pro (14 cores, 24 GB, macOS 27.2.1, rustc 1.100.0), with Postgres 17 in a local
container. The host's 1-minute load average was 11.3 before the test and 6.2 after; kill-timing runs had ended three
minutes before. The test (`crates/server/tests/upgrade.rs`) says in its head what it checks and how it tells which
build wrote a snapshot. The load is the failover campaign's flow, a run every 250 ms, with agents played by the test.

## What this does not show

- One run. The same test passed in release earlier in the day, on an earlier commit against a later older build, and
  passed 6 of 7 times in the debug profile against this older build; the one debug failure, on a machine at a load
  above 100, was at the test's own check of where a node started from, and its message was not kept. The order of two
  reads in that check was corrected afterwards (`e0a6a81`): the test read the node's log, then asked the node how far
  it had folded, and took the snapshot's line from the log it had read before the answer. Tried later with a pause of
  200 ms put between the two: with the old order the test failed at that check in the first roll, 11 s in (`node 1
  started from [(1, None), (2, None)], not from 985`); with the corrected order and the same pause it passed (119 s).
  So the old order could fail in just this way when the machine was slow. That the one failure was this is likely
  and cannot be shown: its message is gone.
- Agents of the older build: the test's agents speak this build's protocol to the servers of both.
- A synchronous standby: one Postgres.
- `EnableFeature` sent to an older node, and the bytes each build writes (`crates/core/tests/golden.rs` compares
  those).
- An upgrade across more than one feature, or one where the older build is more than a few commits back.
- CI runs this test in the debug profile against the same older commit; that workflow has not run yet for this branch.
