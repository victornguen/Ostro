//! Real server and agent processes against a real Postgres, killed with SIGKILL while they work. The agents only
//! pretend to run tasks, but everything else in them is real.
//!
//! `KILLS=100 cargo test --release -p ostro-server --test failover -- --nocapture` gives the full evidence.
#![allow(clippy::unwrap_used, clippy::panic, clippy::disallowed_types, clippy::print_stdout)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ostro_proto::control_client::ControlClient;
use ostro_proto::{PutDagRequest, SetPoolRequest, TriggerRequest};
use serde_json::json;
use sqlx::PgPool;
use tokio::time::sleep;
use tonic::{Code, Status};

const SLOTS: u32 = 100;
const TASKS: usize = 10;

struct Process(Child);

impl Process {
    /// SIGKILL: no cleanup, no goodbye.
    fn kill(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

struct Cluster {
    directory: PathBuf,
    url: String,
    db: PgPool,
    ports: Vec<u16>,
    servers: Vec<Process>,
    agents: Vec<Process>,
}

fn agent_binary() -> PathBuf {
    let mut build = Command::new(env!("CARGO"));
    build.args(["build", "-q", "-p", "ostro-agent"]);
    if !cfg!(debug_assertions) {
        build.arg("--release");
    }
    assert!(build.status().unwrap().success());
    Path::new(env!("CARGO_BIN_EXE_ostro-server")).with_file_name("ostro-agent")
}

fn now_us() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as i64
}

impl Cluster {
    async fn start(name: &str, agents: usize) -> Option<Self> {
        let Ok(admin_url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
            return None;
        };
        let database = format!("ostro_test_{name}");
        let admin = PgPool::connect(&admin_url).await.unwrap();
        for sql in [format!("drop database if exists {database} with (force)"), format!("create database {database}")] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
        }
        let url = format!("{}/{database}", admin_url.rsplit_once('/').unwrap().0);
        let directory = std::env::temp_dir().join(format!("{database}_{}", std::process::id()));
        drop(std::fs::remove_dir_all(&directory));
        std::fs::create_dir_all(&directory).unwrap();
        let free_port = |_| std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let db = PgPool::connect(&url).await.unwrap();
        let mut cluster =
            Self { directory, url, db, ports: (0..3).map(free_port).collect(), servers: vec![], agents: vec![] };
        for server in 0..3 {
            let process = cluster.server(server);
            cluster.servers.push(process);
            // The first one creates the tables; migrations wait for each other anyway.
        }
        let binary = agent_binary();
        for agent in 0..agents {
            let process = cluster.agent(&binary, agent);
            cluster.agents.push(process);
        }
        Some(cluster)
    }

    fn log(&self, name: &str) -> Stdio {
        let path = self.directory.join(name);
        std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap().into()
    }

    fn server(&self, number: usize) -> Process {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ostro-server"));
        command.arg("serve").env("OSTRO_DATABASE_URL", &self.url);
        command.env("OSTRO_LISTEN", format!("127.0.0.1:{}", self.ports[number]));
        Process(command.stderr(self.log(&format!("server{number}.log"))).spawn().unwrap())
    }

    fn agent(&self, binary: &Path, number: usize) -> Process {
        let mut command = Command::new(binary);
        command.env("OSTRO_SERVERS", self.addresses().join(",")).env("OSTRO_CAPACITY", "100");
        command.env("OSTRO_AGENT_DIR", self.directory.join(format!("agent{number}")));
        command.env("OSTRO_STUB_MS", "300").env("OSTRO_STUB_LOG", self.directory.join("executions"));
        command.env("OSTRO_WORKER", format!("agent{number}"));
        Process(command.stderr(self.log(&format!("agent{number}.log"))).spawn().unwrap())
    }

    fn addresses(&self) -> Vec<String> {
        self.ports.iter().map(|port| format!("http://127.0.0.1:{port}")).collect()
    }

    async fn count(&self, sql: &'static str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(&self.db).await.unwrap()
    }

    /// The node that holds the lease and has written something in its epoch, which is later than `after`.
    async fn active(&self, after: i64) -> (usize, i64) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let sql = "select holder, epoch from core_lease l where expires_at > clock_timestamp() and epoch > $1
                       and exists (select from event e where e.epoch = l.epoch)";
            if let Ok(Some((holder, epoch))) =
                sqlx::query_as::<_, (String, i64)>(sql).bind(after).fetch_optional(&self.db).await
            {
                let port: u16 = holder.split(['/', ':']).nth(1).unwrap().parse().unwrap();
                return (self.ports.iter().position(|&p| p == port).unwrap(), epoch);
            }
            assert!(Instant::now() < deadline, "no core became active, see {}", self.directory.display());
            sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Repeats a request on all nodes until the active one answers.
async fn ask<T, F>(addresses: &[String], request: impl Fn(ControlClient<tonic::transport::Channel>) -> F) -> T
where
    F: Future<Output = Result<T, Status>>,
{
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        for address in addresses {
            let Ok(client) = ControlClient::connect(address.clone()).await else { continue };
            match request(client).await {
                Ok(answer) => return answer,
                Err(status) if matches!(status.code(), Code::Unavailable | Code::Unknown | Code::Cancelled) => {}
                Err(status) => panic!("{status}"),
            }
        }
        assert!(Instant::now() < deadline, "nobody answers");
        sleep(Duration::from_millis(100)).await;
    }
}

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
    let Some(mut cluster) = Cluster::start(name, 2).await else { return };
    let addresses = cluster.addresses();
    put_dag(&addresses).await;
    let (stop, triggered) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicU32::new(0)));
    let load = tokio::spawn({
        let (stop, triggered, addresses) = (stop.clone(), triggered.clone(), addresses.clone());
        async move {
            while !stop.load(Ordering::Relaxed) {
                let run_key = format!("run{}", triggered.load(Ordering::Relaxed));
                let request =
                    TriggerRequest { dag_id: "d".into(), run_key, logical_at: None, conf_json: String::new() };
                ask(&addresses, |mut c| {
                    let request = request.clone();
                    async move { c.trigger(request).await }
                })
                .await;
                triggered.fetch_add(1, Ordering::Relaxed); // acknowledged, so it must never get lost
                sleep(Duration::from_millis(40)).await;
            }
        }
    });

    let began = Instant::now();
    let (mut pauses, mut dead) = (Vec::new(), Vec::new());
    let binary = agent_binary();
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
            cluster.agents[agent] = cluster.agent(&binary, agent);
        }
        if kill < core_kills {
            cluster.servers[active].kill();
            let killed = now_us();
            cluster.servers[active] = cluster.server(active);
            let (_, next) = cluster.active(epoch).await;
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
    let most = edges
        .iter()
        .scan(0, |now, (_, change)| {
            *now += change;
            Some(*now)
        })
        .max()
        .unwrap();
    assert!(most <= i64::from(SLOTS), "invariant 7: {most} tasks in {SLOTS} slots");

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
         {total} executions, {losses} attempts lost with their agent, at most {most} of {SLOTS} slots used; \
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
