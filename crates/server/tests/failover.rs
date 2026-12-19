//! Three real server processes on a real Postgres while the leader is killed, deposed, cut off in the middle of a
//! commit or handed off. The agents are played by the test and speak the real protocol.
//!
//! `KILLS=20 cargo test --release -p ostro-server --test failover -- --nocapture` gives fuller evidence.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout)]

mod cluster;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ostro_core::fact::{Fact, RunEnd};
use ostro_proto::v2::{self as proto, FromAgent, from_agent};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use tonic::Code;

use crate::cluster::{
    Cluster, FakeAgent, TestAgent, check_executions, client, ends, flow, percentiles, put_flow, set_limit, trigger,
};

/// Every task of the flow holds one slot of it.
const LIMIT: u32 = 8;
/// extract -> four in parallel -> load
const TASKS: [(&str, &[&str]); 6] = [
    ("extract", &[]),
    ("t1", &["extract"]),
    ("t2", &["extract"]),
    ("t3", &["extract"]),
    ("t4", &["extract"]),
    ("load", &["t1", "t2", "t3", "t4"]),
];
/// Runs triggered together after each disruption: their tasks are more than `LIMIT`, so the limit binds while the
/// next leader works from what it read in the journal.
const BURST: usize = 8;

/// Triggers a run every `every` until stopped, and remembers the runs.
struct Load {
    stop: Arc<AtomicBool>,
    runs: Arc<Mutex<Vec<i64>>>,
    task: JoinHandle<()>,
}

impl Load {
    fn start(addresses: &[String], every: Duration) -> Self {
        let (stop, runs) = (Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(Vec::new())));
        let task = tokio::spawn({
            let (stop, runs, addresses) = (stop.clone(), runs.clone(), addresses.to_vec());
            async move {
                let mut number = 0;
                while !stop.load(Ordering::Relaxed) {
                    let reply = trigger(&addresses, "f", &format!("run{number}")).await;
                    runs.lock().unwrap().push(reply.run);
                    number += 1;
                    sleep(every).await;
                }
            }
        });
        Self { stop, runs, task }
    }

    async fn burst(&self, addresses: &[String], name: &str) {
        let runs = burst(addresses, name).await;
        self.runs.lock().unwrap().extend(runs);
    }

    async fn stop(self) -> Vec<i64> {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await.unwrap();
        self.runs.lock().unwrap().clone()
    }
}

/// Triggers `BURST` runs at once.
async fn burst(addresses: &[String], name: &str) -> Vec<i64> {
    let triggers: tokio::task::JoinSet<i64> = (0..BURST)
        .map(|n| {
            let (addresses, key) = (addresses.to_vec(), format!("{name}_{n}"));
            async move { trigger(&addresses, "f", &key).await.run }
        })
        .collect();
    triggers.join_all().await
}

/// In the first run of each term one task runs longer than a takeover takes, so attempts are running while the
/// leader changes: a leader that started them again would make two attempts of one task overlap. The others are short.
fn work(token: &proto::Token) -> Duration {
    Duration::from_millis(if token.task == 1 && token.run & 0xffff_ffff == 1 { 10_000 } else { 150 })
}

async fn setup(name: &str, env: &[(&str, &str)]) -> Option<(Cluster, Vec<TestAgent>)> {
    let cluster = Cluster::start(name, env).await?;
    let addresses = cluster.addresses();
    set_limit(&addresses, "shared", LIMIT).await;
    put_flow(&addresses, flow("f", &TASKS, Some("shared"))).await;
    let agents = (0..2)
        .map(|n| TestAgent::start(&format!("agent{n}"), 10, addresses.clone(), work, cluster.db.clone()))
        .collect();
    Some((cluster, agents))
}

/// Waits until every run has finished, then checks invariants 5, 6, 7 and 9. Returns the journal.
async fn settle(cluster: &Cluster, runs: &[i64], agents: &[TestAgent], disrupted: Instant) -> Vec<(i64, Fact)> {
    let deadline = Instant::now() + Duration::from_secs(120);
    let journal = loop {
        let journal = cluster.journal().await;
        let ends = ends(&journal);
        if runs.iter().all(|run| ends.contains_key(run)) {
            break journal;
        }
        assert!(Instant::now() < deadline, "runs are stuck, see {}", cluster.directory.display());
        sleep(Duration::from_millis(500)).await;
    };
    let ends = ends(&journal);
    for run in runs {
        assert_eq!(ends[run], RunEnd::Succeeded, "run {run}, see {}", cluster.directory.display());
    }
    // Invariant 7: one accepted result per task.
    let mut succeeded: HashMap<(i64, u16), usize> = HashMap::new();
    for (_, fact) in &journal {
        if let Fact::TaskSucceeded { token, .. } = fact {
            *succeeded.entry((token.run, token.task)).or_default() += 1;
        }
    }
    assert!(succeeded.values().all(|&count| count == 1), "invariant 7: a task succeeded twice");
    assert_eq!(succeeded.len(), runs.len() * TASKS.len(), "a task got lost");

    let executions: Vec<_> = agents.iter().flat_map(TestAgent::executions).collect();
    // Running tasks survive a leader's loss: no attempt is started twice.
    assert_eq!(executions.len(), succeeded.len(), "attempts ran again, see {}", cluster.directory.display());
    let (after, most) = check_executions(&journal, &executions, disrupted);
    assert!(most <= LIMIT as usize, "invariant 9: {most} tasks ran in {LIMIT} slots");
    assert_eq!(after, LIMIT as usize, "the limit was never full after the disruption, so it was not tested");
    journal
}

fn kills() -> u32 {
    std::env::var("KILLS").map_or(3, |kills| kills.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn inv5_inv6_inv7_inv9_runs_survive_leader_kills() {
    let Some((mut cluster, agents)) = setup("kills", &[]).await else { return };
    let addresses = cluster.addresses();
    let load = Load::start(&addresses, Duration::from_millis(50));
    let (mut takeovers, mut first) = (Vec::new(), None);
    for kill in 0..kills() {
        let (node, epoch) = cluster.leader(0).await;
        // Somewhere inside a batch, at a different moment each time.
        sleep(Duration::from_millis(500 + u64::from(kill) * 137 % 1000)).await;
        let killed = Instant::now();
        first.get_or_insert(killed);
        cluster.servers[node].kill();
        cluster.servers[node] = cluster.server(node);
        cluster.leader(epoch).await;
        takeovers.push(killed.elapsed().as_secs_f64() * 1000.0);
        load.burst(&addresses, &format!("burst{kill}")).await;
    }
    let runs = load.stop().await;
    let journal = settle(&cluster, &runs, &agents, first.unwrap()).await;
    let (dropped, self_kills) = agents.iter().fold((0, 0), |(d, s), agent| {
        let log = agent.log.lock().unwrap();
        (d + log.dropped, s + log.self_kills)
    });
    println!(
        "{} kills; {} runs, {} facts; {dropped} messages of an old epoch dropped, {self_kills} self-kills; ms from \
         kill to the next lease: {} ({takeovers:.0?})",
        takeovers.len(),
        runs.len(),
        journal.len(),
        percentiles(takeovers.clone()),
    );
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// The test ends the leader's database session while it waits in `COMMIT`: the leader cannot know whether the batch
/// is in the journal, steps down, and the next leader goes on from what the journal says.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_with_an_unknown_outcome_makes_the_leader_step_down() {
    let Some((cluster, agents)) = setup("unknown", &[]).await else { return };
    let addresses = cluster.addresses();
    let load = Load::start(&addresses, Duration::from_millis(50));
    let (node, epoch) = cluster.leader(0).await;
    sleep(Duration::from_secs(2)).await;
    // The next batch waits at `COMMIT` for an advisory lock the test holds.
    sqlx::raw_sql(
        "create function wait_at_commit() returns trigger language plpgsql as
             $$ begin perform pg_advisory_xact_lock(7); return null; end $$;
         create constraint trigger wait_at_commit after update on core_lease deferrable initially deferred
             for each row execute function wait_at_commit();",
    )
    .execute(&cluster.db)
    .await
    .unwrap();
    let mut gate = cluster.db.acquire().await.unwrap();
    sqlx::query("select pg_advisory_lock(7)").execute(&mut *gate).await.unwrap();
    // Only the leader's session of this test's database, and only while it waits in `COMMIT`.
    let at_commit = "select pg_terminate_backend(a.pid) from pg_stat_activity a, core_lease l
                     where a.datname = current_database() and a.application_name = l.holder
                       and a.query = 'COMMIT' and a.wait_event_type = 'Lock'";
    let deadline = Instant::now() + Duration::from_secs(10);
    let disrupted = loop {
        let ended: Vec<bool> = sqlx::query_scalar(at_commit).fetch_all(&cluster.db).await.unwrap();
        if !ended.is_empty() {
            break Instant::now();
        }
        assert!(Instant::now() < deadline, "no commit waited");
        sleep(Duration::from_millis(2)).await;
    };
    sqlx::query("select pg_advisory_unlock(7)").execute(&mut *gate).await.unwrap();
    drop(gate);
    sqlx::raw_sql("drop trigger wait_at_commit on core_lease; drop function wait_at_commit()")
        .execute(&cluster.db)
        .await
        .unwrap();

    let (next, next_epoch) = cluster.leader(epoch).await;
    let log = cluster.log(node);
    assert!(log.contains("stepped down") && log.contains("unknown"), "{log}");
    load.burst(&addresses, "after").await;
    let runs = load.stop().await;
    settle(&cluster, &runs, &agents, disrupted).await;
    println!("node {node} stepped down in epoch {epoch}; node {next} leads in epoch {next_epoch}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// Invariant 3 at the server: a takeover that the leader does not know of (the test raises the epoch) fences the
/// batch it is writing. It steps down without writing, what waited behind that batch never leaves, and nothing ever
/// carries the epoch it did not take.
#[tokio::test(flavor = "multi_thread")]
async fn inv3_a_deposed_leader_writes_nothing_more() {
    let Some((cluster, agents)) = setup("deposed", &[]).await else { return };
    let addresses = cluster.addresses();
    let load = Load::start(&addresses, Duration::from_millis(50));
    let (node, epoch) = cluster.leader(0).await;
    sleep(Duration::from_secs(1)).await;
    let mut runs = load.stop().await;
    // Only the first run's long task is left in flight, across the takeover.
    let deadline = Instant::now() + Duration::from_secs(30);
    while ends(&cluster.journal().await).len() + 1 < runs.len() {
        assert!(Instant::now() < deadline, "runs are stuck, see {}", cluster.directory.display());
        sleep(Duration::from_millis(100)).await;
    }
    let watcher = FakeAgent::attach(&addresses, "watcher", 0).await;
    let to_core = watcher.to_core.clone();
    let heard = tokio::spawn(watcher.until_end());

    // While the test holds the lease row, the leader's next batch waits for it, and every output decided after waits
    // behind that batch.
    let mut lock = cluster.db.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *lock).await.unwrap();
    // A run with facts and a key to write, decided by the leader that is about to be deposed.
    let request = proto::TriggerRequest { flow: "f".into(), key: "deposed".into(), params_json: String::new() };
    let mut deposed = client(&addresses[node]);
    let triggered = tokio::spawn(async move { deposed.trigger(request).await });
    sleep(Duration::from_millis(200)).await;
    // A `Renew` of an attempt the core does not know: its `Kill` writes nothing, but it was decided after the run.
    let token = proto::Token { run: 1, task: 0, attempt: 1, nonce: 1 };
    let renew = from_agent::Message::Renew(proto::Renew { token: Some(token), seq: 1 });
    to_core.send(FromAgent { message: Some(renew) }).await.unwrap();
    sleep(Duration::from_millis(200)).await;
    let sql = "update core_lease set epoch = epoch + 1, expires_at = clock_timestamp() + interval '3 seconds'
               returning last_seq";
    let fenced_at: i64 = sqlx::query_scalar(sql).fetch_one(&mut *lock).await.unwrap();
    lock.commit().await.unwrap();
    let disrupted = Instant::now();
    while disrupted.elapsed() < Duration::from_millis(2500) {
        assert_eq!(cluster.last_seq().await, fenced_at, "invariant 3: the deposed leader wrote");
        sleep(Duration::from_millis(20)).await;
    }
    let log = cluster.log(node);
    assert!(log.contains("stepped down") && log.contains(&format!("epoch {epoch} cannot write")), "{log}");
    let (_, next) = cluster.leader(epoch + 1).await;
    let refused = triggered.await.unwrap().unwrap_err();
    assert!(refused.code() == Code::Unavailable && refused.message().contains("may or may not"), "{refused}");
    let heard = heard.await.unwrap();
    assert!(heard.is_empty(), "invariant 3: the deposed leader sent what waited behind its fenced batch: {heard:?}");

    runs.extend(burst(&addresses, "after").await);
    settle(&cluster, &runs, &agents, disrupted).await;
    let key = "select count(*) from run_key where run_key = 'deposed'";
    assert_eq!(cluster.count(key).await, 0, "invariant 3: the deposed leader's run got a key");
    for agent in &agents {
        let epochs = agent.log.lock().unwrap().epochs.clone();
        assert!(!epochs.contains(&(epoch + 1)), "a message carried the epoch nobody took: {epochs:?}");
        assert!(epochs.windows(2).all(|pair| pair[0] < pair[1]) && epochs.contains(&next), "{epochs:?}");
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// SIGTERM: the leader commits what it decided, releases the lease and exits; a standby leads at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_planned_hand_off_takes_under_a_second() {
    let Some((mut cluster, agents)) = setup("hand_off", &[]).await else { return };
    let addresses = cluster.addresses();
    let load = Load::start(&addresses, Duration::from_millis(50));
    let (node, epoch) = cluster.leader(0).await;
    sleep(Duration::from_secs(2)).await;
    let asked = Instant::now();
    cluster.servers[node].terminate();
    let (next, _) = cluster.leader(epoch).await;
    let leased = asked.elapsed();
    trigger(&addresses, "f", "after_hand_off").await;
    let answered = asked.elapsed();
    assert_ne!(next, node);
    load.burst(&addresses, "after").await;
    let status = cluster.servers[node].wait(Duration::from_secs(10));
    assert!(status.is_some_and(|status| status.success()), "{status:?}");
    assert!(cluster.log(node).contains("handed the lease off"));
    println!("hand-off: the next leader had the lease after {leased:?} and committed a trigger after {answered:?}");
    assert!(leased < Duration::from_secs(1) && answered < Duration::from_secs(1), "{leased:?} {answered:?}");
    let mut runs = load.stop().await;
    runs.push(trigger(&addresses, "f", "after_hand_off").await.run);
    settle(&cluster, &runs, &agents, asked).await;
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}
