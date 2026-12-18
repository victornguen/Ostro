//! Real server and agent processes against a real Postgres, killed with SIGKILL while they work. The agents only
//! pretend to run tasks, but everything else in them is real.
//!
//! `KILLS=100 cargo test --release -p ostro-server --test failover -- --nocapture` gives the full evidence.
#![allow(clippy::unwrap_used, clippy::panic, clippy::print_stdout)]

mod cluster;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ostro_proto::{PutDagRequest, SetPoolRequest, TriggerRequest, to_agent};
use serde_json::json;
use tokio::task::JoinSet;
use tokio::time::sleep;

use crate::cluster::{Cluster, FakeAgent, ask};

/// More than the steady load needs: a run every 40 ms is 75 tasks at once. With a pool that is always full, a task that
/// lost its agent waits behind the others for about as long as the agents are killed apart. One in a few thousand was
/// then started just before three kills in a row and given up, as it should be.
const SLOTS: u32 = 100;
/// Runs that are triggered together as soon as the next core is active. Their eight parallel tasks each are more than
/// `SLOTS`, so the limit binds while that core works from what it read in the journal.
const BURST: u32 = 16;
const TASKS: usize = 10;

/// extract -> eight in parallel -> load
async fn put_dag(addresses: &[String]) {
    let task = |id: String, after: Vec<String>| {
        json!({"id": id, "after": after, "pool": "p", "pool_slots": 1, "priority": 1, "retries": 0,
               "retry_delay_ms": 0, "retry_backoff": 1.0, "max_retry_delay_ms": null})
    };
    let middle: Vec<String> = (1..TASKS - 1).map(|n| format!("t{n}")).collect();
    let mut tasks = vec![task("extract".into(), vec![])];
    tasks.extend(middle.iter().map(|id| task(id.clone(), vec!["extract".into()])));
    tasks.push(task("load".into(), middle));
    let graph = json!({"format": 1, "dag_id": "d", "file": "d.py", "worker_group": "default", "schedule": null,
                       "catchup": false, "start_ms": null, "end_ms": null, "max_active_runs": 10_000,
                       "max_active_tasks": 16, "tasks": tasks});
    let pool = SetPoolRequest { name: "p".into(), slots: SLOTS };
    ask(addresses, |mut c| {
        let pool = pool.clone();
        async move { c.set_pool(pool).await }
    })
    .await;
    let dag = PutDagRequest { graph_json: graph.to_string(), version: "v1".into() };
    ask(addresses, |mut c| {
        let dag = dag.clone();
        async move { c.put_dag(dag).await }
    })
    .await;
}

/// Returns when the run is acknowledged, so it must never get lost.
async fn trigger(addresses: &[String], run_key: String) {
    let request = TriggerRequest { dag_id: "d".into(), run_key, logical_at: None, conf_json: String::new() };
    ask(addresses, |mut c| {
        let request = request.clone();
        async move { c.trigger(request).await }
    })
    .await;
}

fn now_us() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as i64
}

struct Execution {
    start: i64,
    end: Option<i64>,
    attempt: i64,
}

fn executions(directory: &Path) -> BTreeMap<(i64, i64, i64), Vec<Execution>> {
    let mut found: BTreeMap<_, Vec<Execution>> = BTreeMap::new();
    for line in std::fs::read_to_string(directory.join("executions")).unwrap().lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        let number = |at: usize| fields[at].parse::<i64>().unwrap();
        let list = found.entry((number(3), number(4), number(5))).or_default();
        match fields[1] {
            "start" => list.push(Execution { start: number(0), end: None, attempt: number(2) }),
            _ => list.iter_mut().find(|e| e.attempt == number(2)).unwrap().end = Some(number(0)),
        }
    }
    found
}

async fn scenario(name: &str, core_kills: u32, agent_kills: u32) {
    // Relative to the directory of the cluster.
    let env = [("OSTRO_STUB_MS", "300"), ("OSTRO_STUB_LOG", "executions"), ("OSTRO_CAPACITY", "100")];
    let Some(mut cluster) = Cluster::start(name, 2, &env).await else { return };
    let addresses = cluster.addresses();
    put_dag(&addresses).await;
    let (stop, triggered) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicU32::new(0)));
    let load = tokio::spawn({
        let (stop, triggered, addresses) = (stop.clone(), triggered.clone(), addresses.clone());
        async move {
            let mut number = 0;
            while !stop.load(Ordering::Relaxed) {
                trigger(&addresses, format!("run{number}")).await;
                number += 1;
                triggered.fetch_add(1, Ordering::Relaxed);
                sleep(Duration::from_millis(40)).await;
            }
        }
    });

    let began = Instant::now();
    let (mut pauses, mut dead, mut first_kill) = (Vec::new(), Vec::new(), i64::MAX);
    for kill in 0..core_kills.max(agent_kills) {
        let (active, epoch) = cluster.active(0).await;
        // Somewhere inside a batch, at a different moment each time.
        sleep(Duration::from_millis(500 + u64::from(kill) * 137 % 1000)).await;
        if kill < agent_kills {
            // Long enough for the other agent to finish what it got, or one task could be hit three times in a row and
            // be given up, as it should.
            sleep(Duration::from_secs(3)).await;
            let agent = kill as usize % 2;
            cluster.agents[agent].kill();
            dead.push(now_us());
            first_kill = first_kill.min(now_us());
            cluster.agents[agent] = cluster.agent(agent);
        }
        if kill < core_kills {
            cluster.servers[active].kill();
            let killed = now_us();
            first_kill = first_kill.min(killed);
            cluster.servers[active] = cluster.server(active);
            let (_, next) = cluster.active(epoch).await;
            let burst: JoinSet<()> = (0..BURST)
                .map(|n| {
                    let addresses = addresses.clone();
                    async move { trigger(&addresses, format!("burst{kill}_{n}")).await }
                })
                .collect();
            burst.join_all().await;
            triggered.fetch_add(BURST, Ordering::Relaxed);
            let sql = "select (extract(epoch from min(at)) * 1000000)::bigint from event where epoch = $1";
            let first: i64 = sqlx::query_scalar(sql).bind(next).fetch_one(&cluster.db).await.unwrap();
            pauses.push((first - killed) / 1000);
        }
    }
    stop.store(true, Ordering::Relaxed);
    load.await.unwrap();
    let triggered = i64::from(triggered.load(Ordering::Relaxed));
    let deadline = Instant::now() + Duration::from_secs(120);
    while cluster.count("select count(*) from run where state in ('queued', 'running')").await > 0 {
        assert!(Instant::now() < deadline, "runs are stuck, see {}", cluster.directory.display());
        sleep(Duration::from_millis(100)).await;
    }
    let took = began.elapsed();

    assert_eq!(cluster.count("select count(*) from run where state = 'success'").await, triggered, "a run got lost");
    let tasks = cluster.count("select count(*) from task where state = 'success' and accepted is not null").await;
    assert_eq!(tasks, triggered * TASKS as i64, "a task got lost");
    let losses = cluster.count("select coalesce(sum(losses), 0)::bigint from task").await;
    if agent_kills == 0 {
        assert_eq!(losses, 0, "invariant 8: running tasks survive the loss of the core");
    }

    let executions = executions(&cluster.directory);
    assert_eq!(executions.len() as i64, tasks, "every task was executed");
    let mut edges = Vec::new();
    for (key, list) in &executions {
        for (n, execution) in list.iter().enumerate() {
            let next = list.get(n + 1).map(|next| next.start);
            let end = execution.end.or_else(|| dead.iter().copied().find(|&at| at > execution.start));
            let end = end.unwrap_or_else(|| panic!("{key:?} never ended"));
            assert!(next.is_none_or(|next| next >= end), "invariant 9: {key:?} ran twice at once");
            edges.extend([(execution.start, 1), (end, -1)]);
        }
    }
    let total = edges.len() as i64 / 2;
    assert!(total <= tasks + losses, "{total} executions of {tasks} tasks with {losses} losses");
    edges.sort_unstable();
    let at_once: Vec<(i64, i64)> = edges
        .iter()
        .scan(0, |now, &(at, change)| {
            *now += change;
            Some((at, *now))
        })
        .collect();
    let most = at_once.iter().map(|&(_, tasks)| tasks).max().unwrap();
    assert!(most <= i64::from(SLOTS), "invariant 7: {most} tasks in {SLOTS} slots");
    // Before the first kill a full pool says nothing about a failover.
    let later = at_once.iter().filter(|&&(at, _)| at > first_kill).map(|&(_, tasks)| tasks).max();
    assert_eq!(later, Some(i64::from(SLOTS)), "no full pool after a kill, so invariant 7 was not tested");
    let twice = cluster.count("select count(*) from task where losses > 1").await;

    // The journal and the agents run on one clock here. A start must have been committed before it happened.
    let sql = "select attempt, (extract(epoch from min(at)) * 1000000)::bigint from event
               where state = 'running' and task is not null group by attempt";
    let committed: BTreeMap<i64, i64> =
        sqlx::query_as::<_, (i64, i64)>(sql).fetch_all(&cluster.db).await.unwrap().into_iter().collect();
    for execution in executions.values().flatten() {
        let at = committed.get(&execution.attempt);
        // Allowance for the clock of a database in a virtual machine.
        assert!(at.is_some_and(|&at| at <= execution.start + 50_000), "invariant 2: {} {at:?}", execution.attempt);
    }
    pauses.sort_unstable();
    println!(
        "{name}: {core_kills} core kills, {agent_kills} agent kills in {took:.0?}; {triggered} runs, {tasks} tasks, \
         {total} executions, {losses} attempts lost with their agent, {twice} tasks lost twice, at most {most} of \
         {SLOTS} slots used; \
         ms from kill to the first commit of the next core: {pauses:?}"
    );
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

fn kills(default: u32) -> u32 {
    std::env::var("KILLS").map_or(default, |kills| kills.parse().unwrap())
}

#[tokio::test]
async fn inv2_inv7_inv8_no_task_is_lost_when_the_active_core_is_killed() {
    scenario("core_kills", kills(3), 0).await;
}

#[tokio::test]
async fn inv4_inv9_tasks_of_a_killed_agent_run_again_but_never_twice_at_once() {
    scenario("agent_kills", 1, kills(10).max(10)).await;
}

#[tokio::test]
async fn inv5_a_key_has_one_run_and_so_has_a_date() {
    let Some(cluster) = Cluster::start("one_run", 1, &[("OSTRO_STUB_MS", "0")]).await else { return };
    let addresses = cluster.addresses();
    put_dag(&addresses).await;
    let trigger = async |run_key: &str, logical_at: Option<i64>| {
        let request =
            TriggerRequest { dag_id: "d".into(), run_key: run_key.into(), logical_at, conf_json: String::new() };
        ask(&addresses, |mut client| {
            let request = request.clone();
            async move {
                match client.trigger(request).await {
                    Err(status) if status.code() == tonic::Code::AlreadyExists => Ok("date taken"),
                    answer => answer.map(|answer| if answer.into_inner().created { "created" } else { "exists" }),
                }
            }
        })
        .await
    };
    assert_eq!(trigger("a", Some(1000)).await, "created");
    assert_eq!(trigger("a", Some(1000)).await, "exists");
    assert_eq!(trigger("b", Some(1000)).await, "date taken");
    while cluster.count("select count(*) from run where state = 'success'").await < 1 {
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(trigger("b", Some(1000)).await, "date taken"); // only the journal knows the run now
    assert_eq!(trigger("b", Some(2000)).await, "created");
    assert_eq!(trigger("c", None).await, "created");
    assert_eq!(trigger("d", None).await, "created"); // runs without a date do not exclude each other
}

/// Holds the lease row so that no batch can be committed, and watches what the agent gets meanwhile.
#[tokio::test]
async fn inv2_a_start_leaves_only_after_its_commit() {
    let Some(cluster) = Cluster::start("commit_first", 0, &[]).await else { return };
    let addresses = cluster.addresses();
    put_dag(&addresses).await;
    let mut agent = FakeAgent::attach(&addresses, "fake", 10).await;
    assert!(matches!(agent.next(Duration::from_secs(10)).await, Some(to_agent::Message::Heard(_))));

    // A commit reads this row `for share`, so it waits here.
    let mut lock = cluster.db.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *lock).await.unwrap();
    let trigger = tokio::spawn(async move {
        let request =
            TriggerRequest { dag_id: "d".into(), run_key: "r".into(), logical_at: None, conf_json: "".into() };
        ask(&addresses, |mut c| {
            let request = request.clone();
            async move { c.trigger(request).await }
        })
        .await
    });
    // Well below the lock timeout of the core's connection, after which the commit would fail.
    let early = agent.next(Duration::from_secs(3)).await;
    assert!(early.is_none(), "invariant 2: {early:?} left before its batch was committed");
    assert!(!trigger.is_finished(), "the trigger was answered before it was committed");
    lock.commit().await.unwrap();

    let start = agent.next(Duration::from_secs(10)).await;
    assert!(matches!(start, Some(to_agent::Message::Start(_))), "{start:?}");
    assert!(trigger.await.unwrap().into_inner().created);
    assert_eq!(cluster.count("select count(*) from run").await, 1);
}
