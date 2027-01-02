//! A rolling upgrade under load, on three real server processes and a real Postgres. Nodes of an older build are
//! replaced one by one by nodes of this build while runs go on; a roll-back to the older build works while the new
//! journal content is still off, which refuses the call that would write it (`SetPaused`); the content is switched on
//! (`EnableFeature failure-cause`); and a node of the older build that then meets it, in the journal or in a snapshot,
//! stops following and never leads.
//!
//! This build also changes the journal's schema in a way that the older build does not know (`fact_archive`). Its first
//! node makes the change while an older node leads; older nodes then follow with it in place, and in the roll-back lead
//! with it in place.
//!
//! Runs only with `UPGRADE_OLD_SERVER`, the older `ostro-server` as `scripts/old_binary.sh` builds it, in the profile
//! of this test, and with `TEST_DATABASE_URL`:
//!
//! ```sh
//! scripts/old_binary.sh COMMIT DIR        # prints DIR/ostro-server
//! UPGRADE_OLD_SERVER=DIR/ostro-server cargo test --release -p ostro-server --test upgrade -- --nocapture
//! ```
//!
//! Without `UPGRADE_OLD_SERVER` it says SKIPPED, and fails when `CI` is set. CI builds the older server in the debug
//! profile (`OLD_SERVER_COMMIT` in `.github/workflows/ci.yml`) and the server's suite runs this test against it.
//!
//! Not shown here: agents of the older build (the test agents speak this build's protocol to the servers of both, so
//! an older agent against a newer server is not tried); a synchronous Postgres standby (there is one Postgres);
//! `EnableFeature` sent to an older node (its protocol has no such call, and the kit's `ask` gives up on any refusal
//! but a standby's); the bytes each build writes, which `crates/core/tests/golden.rs` compares.
//!
//! Who wrote a snapshot is not recorded anywhere: it is inferred from when it was written (see `SNAPSHOT_SECS`), which
//! assumes that a roll takes less than one snapshot interval. A slower roll fails the test rather than passing it.
//!
//! An attempt lost to the platform is retried and passes the kit's checks, so the journal is searched for the facts
//! that end an attempt for a reason of the platform's. `TaskFailed` with cause `Infra` fails the test. An
//! `AssignmentAbandoned` is allowed only across a takeover: it ends an attempt that never ran, whose acceptance the
//! leader that assigned it did not commit. An `AttemptSuspected` is allowed only in the one spell in which nobody leads
//! for longer than the test agent keeps a prepared attempt (10 s), and only for an attempt assigned at most `AGAIN`
//! and a second before that spell began. A leader that dies between committing `TaskRunning` and sending `Start`
//! leaves the attempt prepared on its agent; a leader alive `AGAIN` later would have answered the agent's `AskStart`
//! with `Start`, and with nobody leading the agent discards the attempt before any leader can answer; the next leader
//! then suspects it after the lease and its margin. Anywhere else, a suspected attempt is one the system lost.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout)]

mod cluster;

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use ostro_core::fact::{Cause, Fact};
use ostro_proto::v2::{self as proto, GetStateRequest, LeaderRequest};
use tokio::time::{Instant, sleep};

use crate::cluster::{
    AGAIN, Cluster, LIMIT, Load, ON_PURPOSE, SERVER, TASKS, TestAgent, client, enable_feature, ends, flow, percentiles,
    put_flow, set_limit, settle, skip,
};

/// Every follower writes a snapshot this often. Short, so that each roll finds a fresh one, and longer than a roll
/// takes: a node writes its first snapshot one interval after it starts, so a snapshot written less than an interval
/// after the first node of a build started was written by the build before.
const SNAPSHOT_SECS: u64 = 10;
/// The failover campaign's rate.
const EVERY: Duration = Duration::from_millis(250);
/// The lease (5 s) and a margin, as `standby.rs` waits for it.
const LEASE_AND_MARGIN: Duration = Duration::from_secs(12);
const KILLS: u64 = 5;

/// Every 16th run has a task that runs longer than a takeover takes, so attempts run while the leader changes. The
/// next `LONG_LEFT` first attempts run longer than their lease (20 s, see the kit's `flow`): the test agent ends an
/// attempt itself, as failed, once its lease runs out, and only a `Renewed` answer moves that deadline. The test makes
/// them long just before a change of the leading build and before the activation.
fn work(token: &proto::Token) -> Duration {
    let long = token.attempt == 1
        && !fails(token)
        && LONG_LEFT.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok();
    if long {
        LONG.lock().unwrap().push((token.run, u16::try_from(token.task).unwrap()));
        return Duration::from_secs(25);
    }
    Duration::from_millis(if token.task == 1 && token.run % 16 == 1 { 10_000 } else { 150 })
}

/// `work` is a plain function: the test tells it through these how many attempts to make long, and hears which.
static LONG_LEFT: AtomicU32 = AtomicU32::new(0);
static LONG: Mutex<Vec<(i64, u16)>> = Mutex::new(Vec::new());

/// The next `count` attempts to start run longer than their lease; returns once they have started.
async fn lengthen(count: u32) {
    LONG_LEFT.store(count, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(10);
    while LONG_LEFT.load(Ordering::SeqCst) > 0 {
        assert!(Instant::now() < deadline, "no attempt started for 10 s");
        sleep(Duration::from_millis(10)).await;
    }
}

/// The one task allowed a second attempt: in every 4th run its first fails, with retry and a reason. Any other failure
/// fails its run, or is caught at the end as one the test did not plan.
const FAILING: u16 = 2;

fn planned(run: i64, task: u16) -> bool {
    task == FAILING && run % 4 == 0
}

fn fails(token: &proto::Token) -> bool {
    token.attempt == 1 && u16::try_from(token.task).is_ok_and(|task| planned(token.run, task))
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Build {
    Old,
    New,
}

struct Upgrade {
    cluster: Cluster,
    old: String,
    builds: [Build; 3],
    /// Where the log of each node's current process starts.
    logs: [usize; 3],
    /// Time from each stop or kill to the next commit by a node that is still up.
    steps: Vec<(String, Duration)>,
    /// From which seq on the leaders of a build wrote, in order.
    terms: Vec<(i64, Build)>,
}

impl Upgrade {
    fn start(&mut self, node: usize, build: Build) {
        self.logs[node] = self.cluster.log(node).len();
        let binary = if build == Build::Old { self.old.as_str() } else { SERVER };
        self.cluster.servers[node] = self.cluster.server_from(node, binary);
        self.builds[node] = build;
    }

    /// What the node's current process logged.
    fn log(&self, node: usize) -> String {
        self.cluster.log(node).get(self.logs[node]..).unwrap_or_default().to_owned()
    }

    fn see(&self) -> String {
        format!("see {}", self.cluster.directory.display())
    }

    /// Waits until the node has folded the journal as far as it reached when this was asked, and returns the seq of
    /// the snapshot it started from, if it started from one. Fails at once if the node stopped following.
    async fn follows(&self, node: usize) -> Option<i64> {
        let target = self.cluster.last_seq().await;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let log = self.log(node);
            if let Some(line) = log.lines().find(|line| line.contains("will not lead")) {
                panic!("node {node} ({:?}) stopped following: {line}\n{}", self.builds[node], self.see());
            }
            let reply = client(&self.cluster.addresses()[node]).get_state(GetStateRequest {}).await;
            if reply.is_ok_and(|reply| reply.into_inner().seq >= target) {
                // Read again: the node may have logged the line after the log above was read and before it answered.
                return field(&self.log(node), "loaded the snapshot", "seq");
            }
            assert!(Instant::now() < deadline, "node {node} does not follow, {}", self.see());
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// Stops the node, with SIGTERM or SIGKILL, and records the time until the next commit by a node still up.
    /// Returns the node that leads then.
    async fn stop(&mut self, node: usize, kill: bool, what: &str) -> usize {
        let (epoch, before) = lease_row(&self.cluster).await;
        let led = self.cluster.lease().await.is_some_and(|(holder, _)| holder == node);
        let from = Instant::now();
        if kill {
            self.cluster.servers[node].kill();
        } else {
            self.cluster.servers[node].terminate();
        }
        let deadline = from + Duration::from_secs(60);
        let leader = loop {
            let (now, last) = lease_row(&self.cluster).await;
            // After a leader's stop, the next leader's first batch: past where the journal was when it took the lease.
            if let Some((leader, _)) = self.cluster.lease().await
                && if led {
                    now > epoch && took_lease(&self.log(leader), now).is_some_and(|taken| last > taken)
                } else {
                    last > before
                }
            {
                break leader;
            }
            assert!(Instant::now() < deadline, "{what}: no commit for 60 s, {}", self.see());
            sleep(Duration::from_millis(5)).await;
        };
        self.steps.push((what.to_owned(), from.elapsed()));
        if !kill {
            let status = self.cluster.servers[node].wait(Duration::from_secs(15));
            assert!(status.is_some_and(|status| status.success()), "{what}: {status:?}, {}", self.see());
        }
        if led {
            let (_, epoch) = self.cluster.lease().await.unwrap();
            let taken = took_lease(&self.log(leader), epoch).unwrap();
            if self.terms.last().is_some_and(|(_, build)| *build != self.builds[leader]) {
                self.terms.push((taken, self.builds[leader]));
            }
        }
        leader
    }

    /// Replaces every node by one of `to`: each standby in turn, then the leader, whose node comes back last. The
    /// nodes of `to` start from a snapshot that only the build they replace wrote: written after `since` (database
    /// time, ms), when the last node of `to` ended, and past `after`, the seq from which on that build led. Returns
    /// when the last node of the build replaced ended, and the seq from which on `to` leads.
    async fn roll(&mut self, to: Build, step: &str, since: i64, after: i64) -> (i64, i64) {
        let deadline = Instant::now() + Duration::from_secs(SNAPSHOT_SECS * 3);
        let waited = loop {
            let (seq, at) = latest_snapshot(&self.cluster).await;
            if at > since && seq > after {
                break seq;
            }
            assert!(Instant::now() < deadline, "{step}: no snapshot of the build running, {}", self.see());
            sleep(Duration::from_millis(100)).await;
        };
        // No node of `to` starts before this.
        let first = db_ms(&self.cluster).await;
        let (leader, _) = self.cluster.lease().await.unwrap();
        let mut loaded = Vec::new();
        for node in (0..3).filter(|&node| node != leader) {
            self.stop(node, false, &format!("{step}: standby {node} stopped")).await;
            self.start(node, to);
            loaded.push((node, self.follows(node).await));
        }
        let (first_node, first_loaded) = loaded[0];
        assert!(first_loaded >= Some(waited), "{step}: node {first_node} started from {loaded:?}, not from {waited}");
        // Besides the snapshot, the nodes of `to` fold a failure that the leader of the build before wrote.
        let from = loaded.iter().filter_map(|(_, seq)| *seq).max().unwrap();
        let sql = "select count(*) from fact where kind = 'task_failed' and seq > $1";
        let deadline = Instant::now() + Duration::from_secs(30);
        while sqlx::query_scalar::<_, i64>(sql).bind(from).fetch_one(&self.cluster.db).await.unwrap() == 0 {
            assert!(Instant::now() < deadline, "{step}: no attempt failed, {}", self.see());
            sleep(Duration::from_millis(100)).await;
        }
        for (node, _) in &loaded {
            self.follows(*node).await;
        }
        lengthen(2).await;
        let next = self.stop(leader, false, &format!("{step}: leader {leader} stopped")).await;
        let ended = db_ms(&self.cluster).await;
        assert_eq!(self.builds[next], to, "{step}: node {next} leads");
        // The leader started from the snapshot waited for or a later one, which the check below shows to be the
        // outgoing build's.
        let led_from = loaded.iter().find(|(node, _)| *node == next).and_then(|(_, seq)| *seq);
        assert!(led_from >= Some(waited), "{step}: node {next} leads, but started from {loaded:?}, not from {waited}");
        let (seq, at) = latest_snapshot(&self.cluster).await;
        let written = at - first;
        assert!(
            at > since && written < i64::try_from(SNAPSHOT_SECS * 1000).unwrap(),
            "{step}: when node {next} led, the latest snapshot (seq {seq}, written {written} ms after the roll began, \
             before any node of {to:?} started) may not be one the build before wrote, {}",
            self.see()
        );
        let taken = self.terms.last().unwrap().0;
        println!(
            "{step}: nodes of {to:?} started from snapshots {loaded:?} (node, seq); node {next} took the lease at seq \
             {taken}; the latest snapshot then, seq {seq}, was written {written} ms after the roll began (before it, \
             if negative); no node of {to:?} started earlier"
        );
        self.start(leader, to);
        self.follows(leader).await;
        (ended, taken)
    }

    /// Waits until the node stops following, and returns why it says it did.
    async fn parked(&self, node: usize) -> String {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(line) = self.log(node).lines().find(|line| line.contains("will not lead")) {
                return line.to_owned();
            }
            assert!(Instant::now() < deadline, "node {node} goes on following, {}", self.see());
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// A node that stopped following stays up as a gateway, names the leader, refuses a change as a standby that
    /// names it too, has stopped once and logged nothing since, and has never led.
    async fn gateway(&mut self, node: usize) {
        assert!(self.cluster.servers[node].wait(Duration::from_millis(1)).is_none(), "node {node} exited");
        let addresses = self.cluster.addresses();
        let (leader, _) = self.cluster.lease().await.unwrap();
        let named = client(&addresses[node]).leader(LeaderRequest {}).await.unwrap().into_inner();
        assert_eq!(named.address, addresses[leader], "node {node} names another leader");
        let request =
            proto::TriggerRequest { flow: "f".into(), key: "to_a_gateway".into(), params_json: String::new() };
        let refused = client(&addresses[node]).trigger(request).await.unwrap_err();
        let named = refused.metadata().get(ostro_proto::LEADER).map(|value| value.to_str().unwrap().to_owned());
        assert!(ostro_proto::is_standby(&refused) && named.as_ref() == Some(&addresses[leader]), "{refused:?}");
        let log = self.log(node);
        let stopped = log.lines().filter(|line| line.contains("will not lead")).count();
        let last = log.lines().last().unwrap_or_default();
        assert!(stopped == 1 && last.contains("will not lead"), "node {node} did more than stop once:\n{log}");
        assert!(!log.contains("took the lease"), "node {node} ({:?}) led:\n{log}", self.builds[node]);
    }
}

/// `(epoch, last_seq)` of the lease row.
async fn lease_row(cluster: &Cluster) -> (i64, i64) {
    sqlx::query_as("select epoch, last_seq from core_lease").fetch_one(&cluster.db).await.unwrap()
}

/// The seq of the latest snapshot and when it was written, in ms of the database's clock.
async fn latest_snapshot(cluster: &Cluster) -> (i64, i64) {
    let sql = "select seq, to_ms(created_at) from snapshot order by seq desc limit 1";
    sqlx::query_as(sql).fetch_optional(&cluster.db).await.unwrap().unwrap_or((0, 0))
}

async fn db_ms(cluster: &Cluster) -> i64 {
    cluster.count("select to_ms(clock_timestamp())").await
}

/// How many changes the schema has that the older build does not know, or `None` if it never had one. The table that
/// each build looks into is as the older build made it.
async fn later_changes(cluster: &Cluster) -> Option<i64> {
    assert_eq!(cluster.count("select sum(version)::bigint from _sqlx_migrations").await, 1);
    let sql = "select to_regclass('schema_change') is not null and to_regclass('fact_archive') is not null";
    let there: bool = sqlx::query_scalar(sql).fetch_one(&cluster.db).await.unwrap();
    if there { Some(cluster.count("select count(*) from schema_change").await) } else { None }
}

/// The number `name=` in the last line of `log` that says `what`.
fn field(log: &str, what: &str, name: &str) -> Option<i64> {
    let line = log.lines().rev().find(|line| line.contains(what))?;
    line.split_whitespace().find_map(|word| word.strip_prefix(name)?.strip_prefix('=')?.parse().ok())
}

/// A flow whose task names a secret. No run of it is started: the agents of this test have no secrets.
fn confidential() -> String {
    let mut ir: serde_json::Value = serde_json::from_str(&flow("confidential", &[("a", &[])], None)).unwrap();
    ir["tasks"][0]["secrets"] = serde_json::json!(["crm"]);
    ir.to_string()
}

/// Where the journal ended when the node took the lease in `epoch`.
fn took_lease(log: &str, epoch: i64) -> Option<i64> {
    let line = log.lines().find(|line| line.contains("took the lease") && line.contains(&format!("epoch={epoch} ")))?;
    field(line, "took the lease", "last_seq")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rolling_upgrade_under_load_a_roll_back_and_an_old_node_after_activation() {
    let Ok(old) = std::env::var("UPGRADE_OLD_SERVER") else {
        skip("UPGRADE_OLD_SERVER is not set (see the header of crates/server/tests/upgrade.rs)");
        return;
    };
    // Times of the two builds are compared: both are built in one profile.
    let built = std::fs::read_to_string(Path::new(&old).with_file_name("built")).unwrap_or_default();
    let (profile, commit) = built.trim().split_once(' ').unwrap_or_default();
    let ours = if cfg!(debug_assertions) { "debug" } else { "release" };
    assert_eq!(profile, ours, "{old} is not a {ours} build of scripts/old_binary.sh, as this test is");
    let Ok(admin) = std::env::var("TEST_DATABASE_URL") else {
        skip("TEST_DATABASE_URL is not set");
        return;
    };
    println!("old server: {old}, commit {commit}\nnew server: {SERVER}");

    // 1. Three old nodes lead and follow; runs end.
    let snapshots = SNAPSHOT_SECS.to_string();
    let cluster = Cluster::start_on(&admin, &old, "upgrade", &[("OSTRO_SNAPSHOT_SECS", &snapshots)]).await;
    let addresses = cluster.addresses();
    set_limit(&addresses, "shared", LIMIT).await;
    let mut ir: serde_json::Value = serde_json::from_str(&flow("f", &TASKS, Some("shared"))).unwrap();
    ir["tasks"][usize::from(FAILING)]["retry"]["max_attempts"] = 2.into();
    put_flow(&addresses, ir.to_string()).await;
    let agents: Vec<TestAgent> = (0..2)
        .map(|n| TestAgent::start_failing(&format!("agent{n}"), 10, addresses.clone(), work, fails, cluster.db.clone()))
        .collect();
    let load = Load::start(&addresses, EVERY);
    let mut upgrade = Upgrade {
        cluster,
        old,
        builds: [Build::Old; 3],
        logs: [0; 3],
        steps: Vec::new(),
        terms: vec![(0, Build::Old)],
    };
    for node in 0..3 {
        upgrade.follows(node).await;
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    while ends(&upgrade.cluster.journal().await).len() < 10 {
        assert!(Instant::now() < deadline, "runs do not end, {}", upgrade.see());
        sleep(Duration::from_millis(200)).await;
    }
    let disrupted = Instant::now();
    let (_, first_epoch) = upgrade.cluster.lease().await.unwrap();

    // 2. The old nodes are replaced by new ones, the leader last. The feature is off. The new ones change the schema.
    assert_eq!(later_changes(&upgrade.cluster).await, None);
    let (since, after) = upgrade.roll(Build::New, "2 upgrade", 0, 0).await;
    let changes = later_changes(&upgrade.cluster).await;
    assert!(changes > Some(0), "{changes:?}");
    let sql = "select to_ms(max(installed_on)) from schema_change";
    let changed = upgrade.cluster.count(sql).await;
    assert!(changed < since, "the schema was changed at {changed}, after the last old node ended at {since}");
    load.burst(&addresses, "upgraded").await;

    // 3. Back to old nodes, which read what the new ones wrote, and forward again.
    let (since, after) = upgrade.roll(Build::Old, "3 roll-back", since, after).await;
    assert_eq!(upgrade.terms.last().unwrap().1, Build::Old);
    assert_eq!(later_changes(&upgrade.cluster).await, changes, "an old node led with the changes in place");
    println!("3: an old node leads from seq {after} on, with {changes:?} later schema changes in place");
    load.burst(&addresses, "rolled_back").await;
    upgrade.roll(Build::New, "3 forward again", since, after).await;
    load.burst(&addresses, "forward").await;

    // 4. Activation, with one old standby still following: it stops at the fact.
    let (leader, _) = upgrade.cluster.lease().await.unwrap();
    let old = (leader + 1) % 3;
    upgrade.stop(old, false, "4 a new standby stopped for an old one").await;
    upgrade.start(old, Build::Old);
    upgrade.follows(old).await;
    let new: Vec<String> = (0..3).filter(|&node| node != old).map(|node| addresses[node].clone()).collect();
    // A pause would be a fact of a kind that the old node does not know, so the leader refuses to record one.
    let pause = proto::SetPausedRequest { flow: "f".into(), paused: true };
    let refused = client(&addresses[leader]).set_paused(pause).await.unwrap_err();
    let off = (tonic::Code::FailedPrecondition, "the feature schedule-pause is not enabled on this cluster");
    assert_eq!((refused.code(), refused.message()), off);
    // So would a task's `secrets` be a field it does not know.
    let confidential = confidential();
    let request = proto::PutFlowRequest { ir_json: confidential.clone() };
    let refused = client(&addresses[leader]).put_flow(request).await.unwrap_err();
    let off = (tonic::Code::FailedPrecondition, "the feature secrets is not enabled on this cluster");
    assert_eq!((refused.code(), refused.message()), off);
    lengthen(1).await;
    enable_feature(&new, "failure-cause").await;
    let enabled = upgrade.cluster.count("select seq from fact where kind = 'feature_enabled'").await;
    let why = upgrade.parked(old).await;
    assert!(why.contains(&format!("seq {enabled}: unknown fact kind `feature_enabled`")), "{why}");
    upgrade.gateway(old).await;
    println!("4: FeatureEnabled at seq {enabled}; old node {old}: {why}");

    // 5. The old node, restarted once a new node wrote a snapshot with the feature in it, stops at the snapshot.
    let deadline = Instant::now() + Duration::from_secs(SNAPSHOT_SECS * 3);
    while latest_snapshot(&upgrade.cluster).await.0 < enabled {
        assert!(Instant::now() < deadline, "no snapshot after the feature, {}", upgrade.see());
        sleep(Duration::from_millis(100)).await;
    }
    upgrade.stop(old, false, "5 the stopped old node restarted").await;
    upgrade.start(old, Build::Old);
    let why = upgrade.parked(old).await;
    let refused = why.split("the snapshot at seq ").nth(1).and_then(|rest| rest.split(' ').next()?.parse::<i64>().ok());
    assert!(refused.is_some_and(|seq| seq >= enabled) && why.contains("cannot be read"), "{why}");
    // What made it unreadable is the feature's: the snapshot holds it.
    let sql = "select body from snapshot where seq = $1";
    let body: Vec<u8> = sqlx::query_scalar(sql).bind(refused).fetch_one(&upgrade.cluster.db).await.unwrap();
    let body = String::from_utf8(body).unwrap();
    assert!(body.contains(r#""features":["failure-cause"]"#), "the snapshot at seq {refused:?} lacks the feature");
    assert!(why.contains("unknown field `features`") || why.contains("unknown field `reason`"), "{why}");
    upgrade.gateway(old).await;
    println!("5: old node {old} restarted: {why}");

    // With the next feature on, a flow that names secrets goes through every takeover below, and through a snapshot.
    enable_feature(&new, "secrets").await;
    put_flow(&new, confidential).await;
    let holds = "select count(*) from snapshot where convert_from(body, 'UTF8') like '%\"secrets\":[\"crm\"]%'";
    let deadline = Instant::now() + Duration::from_secs(SNAPSHOT_SECS * 3);
    while upgrade.cluster.count(holds).await == 0 {
        assert!(Instant::now() < deadline, "no snapshot with the flow that names a secret, {}", upgrade.see());
        sleep(Duration::from_millis(100)).await;
    }

    // The leader is killed again and again: the other new node takes the lease each time, never the old one.
    let mut takeovers = Vec::new();
    for kill in 0..KILLS {
        let (leader, _) = upgrade.cluster.lease().await.unwrap();
        let other = 3 - leader - old;
        // Somewhere inside a batch, at a different moment each time.
        sleep(Duration::from_millis(500 + kill * 137 % 1000)).await;
        let next = upgrade.stop(leader, true, &format!("5 kill {kill}: leader {leader} killed")).await;
        assert_eq!(next, other, "kill {kill}: node {next} took the lease, {}", upgrade.see());
        takeovers.push(upgrade.steps.last().unwrap().1.as_secs_f64() * 1000.0);
        upgrade.start(leader, Build::New);
        upgrade.follows(leader).await;
        load.burst(&addresses, &format!("kill{kill}")).await;
    }
    upgrade.gateway(old).await;

    // With both new nodes down nobody leads; the first new node back leads.
    let (leader, epoch) = upgrade.cluster.lease().await.unwrap();
    let other = 3 - leader - old;
    upgrade.cluster.servers[other].kill();
    let down = Instant::now();
    // The attempts this spell may lose (see the header), by when they were assigned, in ms of the leaders' clock.
    let spell_from =
        db_ms(&upgrade.cluster).await - i64::try_from((AGAIN + Duration::from_secs(1)).as_millis()).unwrap();
    upgrade.cluster.servers[leader].kill();
    let spell = spell_from..=db_ms(&upgrade.cluster).await;
    while down.elapsed() < LEASE_AND_MARGIN {
        assert_eq!(lease_row(&upgrade.cluster).await.0, epoch, "a node took the lease, {}", upgrade.see());
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(upgrade.cluster.lease().await, None, "someone leads with both new nodes down");
    upgrade.start(other, Build::New);
    let (next, _) = upgrade.cluster.leader(epoch).await;
    assert_eq!(next, other);
    println!("5: nobody led for {:?} with both new nodes down; node {other} leads after its restart", down.elapsed());
    load.burst(&addresses, "back").await;
    upgrade.gateway(old).await;

    // 6. Every run ends, and the kit's checks hold over the whole journal.
    let runs = load.stop().await;
    let journal = settle(&upgrade.cluster, &runs, &agents, disrupted).await;
    upgrade.gateway(old).await;
    let build = |seq: i64| upgrade.terms.iter().rev().find(|(from, _)| *from < seq).unwrap().1;
    let (mut before, mut after, mut failed) = (HashMap::<Build, usize>::new(), 0, HashSet::new());
    for (seq, fact) in &journal {
        if let Fact::TaskFailed { run, task, cause, reason, .. } = fact {
            // A running task that did not survive a change of leader or build would be retried and pass `settle`.
            let ours = *cause == Cause::User && planned(*run, *task) && failed.insert(*run);
            assert!(ours, "seq {seq}: a failure the test did not plan: {fact:?}, {}", upgrade.see());
            if *seq < enabled {
                assert_eq!(*reason, None, "seq {seq}: a reason before the feature was enabled");
                *before.entry(build(*seq)).or_default() += 1;
            } else {
                assert_eq!(reason.as_deref(), Some(ON_PURPOSE), "seq {seq}: after the feature was enabled");
                after += 1;
            }
        }
    }
    assert!(before.get(&Build::Old) > Some(&0) && before.get(&Build::New) > Some(&0), "failures before: {before:?}");
    assert!(after > 0, "no failure after the feature was enabled");
    // The platform's own ends of an attempt. A `TaskFailed` of the platform is refused above, and a cancelled or
    // skipped task would have failed `settle`, which wants every task to succeed once.
    let logs: String = (0..3).map(|node| upgrade.cluster.log(node)).collect();
    let took: Vec<i64> = logs.lines().filter_map(|line| field(line, "took the lease", "last_seq")).collect();
    let (mut assigned, mut suspected, mut abandoned) = (HashMap::new(), 0, 0);
    let (mut started, mut first) = (HashMap::new(), HashMap::new());
    for (seq, fact) in &journal {
        match fact {
            Fact::TaskAssigned { at, token, .. } => {
                assigned.insert((token.run, token.task), (*seq, *at));
            }
            Fact::TaskRunning { run, task, .. } => {
                started.entry((*run, *task)).or_insert(*seq);
            }
            Fact::TaskSucceeded { token, .. } if token.attempt == 1 => {
                first.insert((token.run, token.task), *seq);
            }
            Fact::AttemptSuspected { run, task, .. } => {
                let (_, at) = assigned[&(*run, *task)];
                assert!(
                    spell.contains(&at),
                    "seq {seq}: an attempt assigned at {at} was suspected, outside the spell {spell:?}: {fact:?}, {}",
                    upgrade.see()
                );
                suspected += 1;
            }
            Fact::AssignmentAbandoned { run, task, .. } => {
                let (from, _) = assigned[&(*run, *task)];
                let across = took.iter().any(|took| (from..*seq).contains(took));
                assert!(
                    across,
                    "seq {seq}: an assignment of seq {from} was abandoned by the leader that made it: {fact:?}, {}",
                    upgrade.see()
                );
                abandoned += 1;
            }
            _ => {}
        }
    }
    // The long attempts succeeded in their first attempt, across what they were started before.
    let (mut across_builds, mut across_activation) = (0, 0);
    let long = LONG.lock().unwrap().clone();
    for key in &long {
        let (Some(&from), Some(&to)) = (started.get(key), first.get(key)) else {
            panic!("{key:?}: a long attempt did not succeed in its first attempt, {}", upgrade.see());
        };
        across_builds += usize::from(upgrade.terms.iter().any(|(seq, _)| (from..to).contains(seq)));
        across_activation += usize::from((from..to).contains(&enabled));
    }
    assert!(long.len() == 7 && across_builds == 6 && across_activation >= 1, "{long:?}, {}", upgrade.see());
    let (last_epoch, _) = lease_row(&upgrade.cluster).await;
    // One takeover for each roll's leader, one for each kill, and one after both new nodes were down: standbys stop
    // without one, and another would be a leader that lost its lease.
    assert_eq!(last_epoch - first_epoch, i64::try_from(3 + KILLS + 1).unwrap(), "takeovers, {}", upgrade.see());
    let executions: usize = agents.iter().map(|agent| agent.executions().len()).sum();
    println!(
        "{} runs, {} tasks, {executions} attempts ran, {} facts; failures without a reason before the feature, by \
         the build that led: {before:?}; with a reason after it: {after}; {} takeovers; leaders by seq: {:?}",
        runs.len(),
        runs.len() * TASKS.len(),
        journal.len(),
        last_epoch - first_epoch,
        upgrade.terms,
    );
    println!(
        "{suspected} attempts suspected, all assigned in the spell {spell:?} ms; {abandoned} assignments abandoned, \
         each across a takeover; {} attempts longer than their lease succeeded first time, {across_builds} of them \
         across a change of the leading build, {across_activation} across the activation",
        long.len(),
    );
    for (what, took) in &upgrade.steps {
        println!("{what}: next commit after {} ms", took.as_millis());
    }
    println!("ms from a leader's kill to the next commit: {}", percentiles(takeovers));
    std::fs::remove_dir_all(&upgrade.cluster.directory).unwrap();
}
