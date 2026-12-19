//! Three real server processes on a real Postgres while the leader is killed, deposed, cut off in the middle of a
//! commit or handed off. The agents are played by the test and speak the real protocol.
//!
//! `KILLS=20 cargo test --release -p ostro-server --test failover -- --nocapture` gives fuller evidence.
//!
//! `FAILOVERS=N` also fails Postgres itself over N times, on a primary and standby in Docker
//! (`scripts/pg_pair.sh`); `FAILOVER_STANDBY=async` does the same with an asynchronous standby. It is here because it
//! needs the same load and the same checker as the leader kills.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout)]

mod cluster;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ostro_core::fact::{Fact, RunEnd};
use ostro_proto::v2::{self as proto, FromAgent, from_agent};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, sleep_until};
use tonic::Code;

use crate::cluster::{
    Cluster, FakeAgent, Forwarder, Pair, TestAgent, check_executions, client, ends, flow, percentiles, put_flow,
    set_limit, trigger,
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

/// A run key and the run id its trigger was answered with.
type Triggered = (String, i64);

/// Triggers a run every `every` until stopped, and remembers the runs.
struct Load {
    stop: Arc<AtomicBool>,
    runs: Arc<Mutex<Vec<Triggered>>>,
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
                    let key = format!("run{number}");
                    let reply = trigger(&addresses, "f", &key).await;
                    runs.lock().unwrap().push((key, reply.run));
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

    /// The runs triggered so far.
    fn runs(&self) -> Vec<Triggered> {
        self.runs.lock().unwrap().clone()
    }

    async fn stop(self) -> Vec<Triggered> {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await.unwrap();
        self.runs.lock().unwrap().clone()
    }
}

/// Triggers `BURST` runs at once.
async fn burst(addresses: &[String], name: &str) -> Vec<Triggered> {
    let triggers: tokio::task::JoinSet<Triggered> = (0..BURST)
        .map(|n| {
            let (addresses, key) = (addresses.to_vec(), format!("{name}_{n}"));
            async move {
                let run = trigger(&addresses, "f", &key).await.run;
                (key, run)
            }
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
    Some(with_agents(Cluster::start(name, env).await?, work).await)
}

async fn with_agents(cluster: Cluster, work: fn(&proto::Token) -> Duration) -> (Cluster, Vec<TestAgent>) {
    let addresses = cluster.addresses();
    set_limit(&addresses, "shared", LIMIT).await;
    put_flow(&addresses, flow("f", &TASKS, Some("shared"))).await;
    let agents = (0..2)
        .map(|n| TestAgent::start(&format!("agent{n}"), 10, addresses.clone(), work, cluster.db.clone()))
        .collect();
    (cluster, agents)
}

type Attempt = (i64, u32, u32, u64);

fn attempt(token: &proto::Token) -> Attempt {
    (token.run, token.task, token.attempt, token.nonce)
}

/// What the agents were told: every `Assign` and `Start` they heard, and every success answered `Settled`.
#[derive(Default)]
struct Told {
    assigned: Vec<proto::Token>,
    started: Vec<proto::Token>,
    settled: Vec<proto::Token>,
}

/// What a client or an agent was told is recorded but the journal lacks: the trigger answered with a run id (its
/// `RunCreated`, with that key), an `Assign` (its `TaskAssigned`), a `Start` (the `TaskRunning` of that assignment) and
/// a success answered `Settled` (its `TaskSucceeded`, for that very attempt: in these tests no attempt is ever
/// replaced, though `Settled` also answers a stale one).
fn lost(journal: &[(i64, Fact)], runs: &[Triggered], told: &[Told]) -> Vec<String> {
    let (mut created, mut assigned, mut started, mut succeeded) =
        (HashMap::new(), HashMap::new(), HashSet::new(), HashSet::new());
    let mut latest = HashMap::new();
    for (seq, fact) in journal {
        match fact {
            Fact::RunCreated { run, key, .. } => drop(created.insert(*run, key.as_str())),
            Fact::TaskAssigned { token, .. } => {
                assigned.insert((token.run, u32::from(token.task), token.attempt, token.nonce), *seq);
                latest.insert((token.run, token.task), *seq);
            }
            Fact::TaskRunning { run, task, .. } => drop(latest.get(&(*run, *task)).map(|seq| started.insert(*seq))),
            Fact::TaskSucceeded { token, .. } => {
                succeeded.insert((token.run, u32::from(token.task), token.attempt, token.nonce));
            }
            _ => {}
        }
    }
    let mut lost = Vec::new();
    for (key, run) in runs {
        if created.get(run).copied() != Some(key.as_str()) {
            lost.push(format!("the trigger of {key} was answered with run {run}"));
        }
    }
    for told in told {
        let missing = told.assigned.iter().filter(|token| !assigned.contains_key(&attempt(token)));
        lost.extend(missing.map(|token| format!("Assign {token:?} was sent")));
        let missing =
            told.started.iter().filter(|token| assigned.get(&attempt(token)).is_none_or(|at| !started.contains(at)));
        lost.extend(missing.map(|token| format!("Start {token:?} was sent")));
        let missing = told.settled.iter().filter(|token| !succeeded.contains(&attempt(token)));
        lost.extend(missing.map(|token| format!("the success of {token:?} was settled")));
    }
    lost
}

/// Fails if anything told is missing from the journal. The journal is read after what was told, so a fact missing
/// from it was lost, not late. Returns the journal.
async fn check_acknowledged(cluster: &Cluster, runs: &[Triggered], agents: &[TestAgent]) -> Vec<(i64, Fact)> {
    let told: Vec<Told> = agents
        .iter()
        .map(|agent| {
            let log = agent.log.lock().unwrap();
            Told {
                assigned: log.assigned.clone(),
                started: log.executions.iter().map(|execution| execution.token).collect(),
                settled: log.settled.clone(),
            }
        })
        .collect();
    let journal = cluster.journal().await;
    let lost = lost(&journal, runs, &told);
    assert!(lost.is_empty(), "lost: {lost:?}, see {}", cluster.directory.display());
    journal
}

#[test]
fn each_kind_of_told_fact_missing_from_the_journal_is_lost() {
    let token = proto::Token { run: 1, task: 0, attempt: 1, nonce: 7 };
    let fact_token = ostro_core::fact::Token { run: 1, task: 0, attempt: 1, nonce: 7 };
    let journal = [
        Fact::RunCreated {
            at: 0,
            run: 1,
            flow: "f".into(),
            version: "v1".into(),
            key: "k".into(),
            partition: None,
            generation: 1,
            params: serde_json::json!({}),
            trigger: ostro_core::fact::Trigger::Manual,
        },
        Fact::TaskAssigned { at: 0, token: fact_token, agent: "agent0".into() },
        Fact::TaskRunning { at: 0, run: 1, task: 0 },
        Fact::TaskSucceeded { at: 0, token: fact_token, outputs: vec![] },
    ];
    let journal: Vec<(i64, Fact)> = journal.into_iter().zip(1..).map(|(fact, seq)| (seq, fact)).collect();
    let runs = [("k".to_owned(), 1)];
    let told = [Told { assigned: vec![token], started: vec![token], settled: vec![token] }];
    assert_eq!(lost(&journal, &runs, &told), Vec::<String>::new());
    // A key answered with another run's id is lost too.
    assert_eq!(lost(&journal, &[("other".to_owned(), 1)], &told).len(), 1);
    for (removed, said) in [(0, "the trigger of k"), (1, "Assign"), (2, "Start"), (3, "the success of")] {
        let mut without = journal.clone();
        without.remove(removed);
        let lost = lost(&without, &runs, &told);
        assert!(lost.iter().any(|lost| lost.starts_with(said)), "fact {removed} removed: {lost:?}");
    }
}

/// How long `settle` waits at most for `outstanding` runs to end. 8 slots finished 1,930 tasks a minute after 100
/// leader kills, about 250 ms per task and slot (`docs/evidence/raw/gate-leader-kills-backlog.txt`). The margin is
/// twice that, because the machine may be shared and the 10 s tasks hold slots longer; plus the 120 s that the last
/// run alone may take.
fn settle_bound(outstanding: usize) -> Duration {
    let per_task = Duration::from_millis(250) * 2 / LIMIT;
    Duration::from_secs(120) + per_task * u32::try_from(outstanding * TASKS.len()).unwrap()
}

#[test]
fn the_wait_for_runs_is_bounded_by_the_work_left() {
    // The backlog the first 100-kill run left, about 1,550 runs, was worked off in about 5 minutes.
    assert!(settle_bound(1_550) > Duration::from_secs(300));
    // One run ending every 100 s keeps the "no run ended for 120 s" rule quiet, but not this one.
    for outstanding in [2, 10, 1_000, 100_000] {
        assert!(settle_bound(outstanding) < Duration::from_secs(100) * u32::try_from(outstanding).unwrap());
    }
}

/// Checks what was acknowledged, waits until every run has finished, then checks invariants 5, 6, 7 and 9 and what was
/// acknowledged meanwhile. Returns the journal.
async fn settle(
    cluster: &Cluster,
    triggered: &[Triggered],
    agents: &[TestAgent],
    disrupted: Instant,
) -> Vec<(i64, Fact)> {
    check_acknowledged(cluster, triggered, agents).await;
    let runs: Vec<i64> = triggered.iter().map(|(_, run)| *run).collect();
    // Stuck means that no run ended for two minutes, or that the runs take longer than the work left allows: after
    // many disruptions the load leaves a backlog that takes longer than two minutes to work off.
    let (mut deadline, mut ended, mut bound) = (Instant::now() + Duration::from_secs(120), 0, None);
    let journal = loop {
        let journal = cluster.journal().await;
        let ends = ends(&journal);
        let now_ended = runs.iter().filter(|run| ends.contains_key(run)).count();
        if now_ended == runs.len() {
            break journal;
        }
        let bound = *bound.get_or_insert_with(|| Instant::now() + settle_bound(runs.len() - now_ended));
        if now_ended > ended {
            (deadline, ended) = (Instant::now() + Duration::from_secs(120), now_ended);
        }
        let see = cluster.directory.display();
        assert!(Instant::now() < deadline, "runs are stuck: none ended for 120 s, see {see}");
        assert!(Instant::now() < bound, "runs are stuck: {} of {} ended in time, see {see}", now_ended, runs.len());
        sleep(Duration::from_millis(500)).await;
    };
    let ends = ends(&journal);
    for run in &runs {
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
    check_acknowledged(cluster, triggered, agents).await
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
    runs.push(("after_hand_off".into(), trigger(&addresses, "f", "after_hand_off").await.run));
    settle(&cluster, &runs, &agents, asked).await;
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// The lease's epoch and end in ms, as the last commit left it.
async fn lease_end(db: &sqlx::PgPool) -> Result<(i64, i64), sqlx::Error> {
    sqlx::query_as("select epoch, to_ms(expires_at) from core_lease").fetch_one(db).await
}

/// Every 32nd run has a task that runs longer than a failover takes, so attempts are running while the database moves.
fn now_and_then_long(token: &proto::Token) -> Duration {
    Duration::from_millis(if token.task == 1 && token.run % 32 == 1 { 10_000 } else { 150 })
}

/// Postgres itself fails over under load: the primary is killed (`docker kill`), the standby promoted, the database
/// address moved to it, and the old primary rebuilt as the new standby before the next kill. Every other time the
/// standby is cut off from the primary 200 ms before the kill. With a synchronous standby nothing that a client or an
/// agent was told is recorded may be missing on the new primary.
#[tokio::test(flavor = "multi_thread")]
async fn inv5_inv6_inv7_inv9_runs_survive_postgres_failovers() {
    let Ok(failovers) = std::env::var("FAILOVERS") else {
        eprintln!("SKIPPED: FAILOVERS is not set");
        return;
    };
    let failovers: u32 = failovers.parse().unwrap();
    let mode = if std::env::var("FAILOVER_STANDBY").is_ok_and(|mode| mode == "async") { "async" } else { "sync" };
    let pair = Pair::up(mode);
    let (mut primary, mut standby) = ("a", "b");
    let forwarder = Forwarder::start(Pair::port(primary)).await;
    let admin = format!("postgres://postgres:postgres@127.0.0.1:{}/postgres", forwarder.port);
    let (cluster, agents) = with_agents(Cluster::start_on(&admin, "pg_failover", &[]).await, now_and_then_long).await;
    let database = cluster.url.rsplit_once('/').unwrap().1.to_owned();
    let addresses = cluster.addresses();
    // Well within what the limit lets through, so that runs do not queue up over the long campaign.
    let load = Load::start(&addresses, Duration::from_millis(250));
    let (_, mut epoch) = cluster.leader(0).await;
    let (mut last, mut first, mut leased, mut alone) = (Instant::now(), None, Vec::new(), Vec::new());
    let mut takeovers = 0;
    for failover in 0..failovers {
        // A term under 60 s makes a server wait longer before it asks for the lease again (`node.rs`). Failovers of
        // the database are rare; the test does not let that back-off decide the outcome. Then somewhere inside a
        // batch, at a different moment each time.
        let offset = Duration::from_millis(u64::from(failover) * 137 % 1000);
        sleep_until(last + Duration::from_secs(60) + offset).await;
        pair.run(&["check", primary, standby, mode]);
        // Every other time the standby is cut off from the primary just before the kill, so that it is behind: a
        // synchronous primary's commits then wait for it, and the primary dies with a commit in flight; an
        // asynchronous one's are answered without it.
        let cut = failover % 2 == 1;
        if cut {
            pair.run(&["cut", standby]);
            sleep(Duration::from_millis(200)).await;
        }
        let killed = Instant::now();
        first.get_or_insert(killed);
        pair.run(&["kill", primary]);
        if cut {
            pair.run(&["join", standby]);
        }
        pair.run(&["promote", standby]);
        let promoted = killed.elapsed();
        // Nothing reaches the new primary before the address moves: this is where the last commit left the lease.
        let direct = format!("postgres://postgres:postgres@127.0.0.1:{}/{database}", Pair::port(standby));
        let direct = sqlx::PgPool::connect(&direct).await.unwrap();
        let (_, last_end) = lease_end(&direct).await.unwrap();
        direct.close().await;
        forwarder.repoint(Pair::port(standby));
        let moved = killed.elapsed();
        // The first commit on the new primary renews the lease past where the last one left it.
        let next_epoch = loop {
            if let Ok((next, end)) = lease_end(&cluster.db).await
                && end > last_end
            {
                break next;
            }
            assert!(killed.elapsed() < Duration::from_secs(60), "no commit after the failover");
            sleep(Duration::from_millis(10)).await;
        };
        let committed = killed.elapsed();
        last = Instant::now();
        takeovers += usize::from(next_epoch > epoch);
        check_acknowledged(&cluster, &load.runs(), &agents).await;
        pair.run(&["rebuild", primary, standby]);
        if mode == "sync" {
            pair.run(&["sync", standby, primary]);
        }
        let synced = killed.elapsed();
        println!(
            "failover {failover}: {primary} killed{}; {standby} promoted after {promoted:.2?}, the address moved \
             after {moved:.2?}, first commit after {committed:.2?} in epoch {next_epoch} (was {epoch}); {primary} is \
             a {mode} standby after {synced:.2?}",
            if cut { " 200 ms after its standby was cut off" } else { "" }
        );
        leased.push(committed.as_secs_f64() * 1000.0);
        alone.push((synced - promoted).as_secs_f64() * 1000.0);
        epoch = next_epoch;
        (primary, standby) = (standby, primary);
        load.burst(&addresses, &format!("burst{failover}")).await;
    }
    let runs = load.stop().await;
    let journal = settle(&cluster, &runs, &agents, first.unwrap()).await;
    pair.run(&["check", primary, standby, mode]);
    println!("{}", pair.run(&["status", primary]));
    let (dropped, self_kills) = agents.iter().fold((0, 0), |(d, s), agent| {
        let log = agent.log.lock().unwrap();
        (d + log.dropped, s + log.self_kills)
    });
    let logs = pair.logs.clone();
    drop(pair);
    // A commit whose wait for the standby was cancelled or cut is visible on the primary without being on the standby.
    let ended_waits: usize = std::fs::read_dir(&logs)
        .unwrap()
        .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
        .map(|log| log.lines().filter(|line| line.contains("wait for synchronous replication")).count())
        .sum();
    println!(
        "{} {mode} failovers; {} runs, {} facts; {dropped} messages of an old epoch dropped, {self_kills} self-kills; \
         {ended_waits} waits for the standby ended early; {takeovers} failovers with a takeover; ms from kill to the \
         first commit on the new primary: {} ({leased:.0?}); ms \
         without a standby after the promotion: {} ({alone:.0?}); Postgres logs in {}",
        leased.len(),
        runs.len(),
        journal.len(),
        percentiles(leased.clone()),
        percentiles(alone.clone()),
        logs.display(),
    );
    assert!(
        mode == "async" || ended_waits == 0,
        "a commit was visible before the standby had it, see {}",
        logs.display()
    );
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}
