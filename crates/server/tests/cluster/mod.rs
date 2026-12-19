//! Three real server processes on a real Postgres, and agents played by the test: a manual one that says only what
//! the test makes it say, and an honest one that speaks the whole protocol and logs when user code ran.
// Not every suite uses everything.
#![allow(clippy::unwrap_used, clippy::panic, clippy::disallowed_types, dead_code)]

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ostro_core::fact::{self, Fact};
use ostro_proto::v2::control_client::ControlClient;
use ostro_proto::v2::{self as proto, FromAgent, ToAgent, from_agent, to_agent};
use serde_json::json;
use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Code, Status, Streaming};

pub struct Process(Child);

impl Process {
    /// SIGTERM, as a supervisor sends it.
    pub fn terminate(&self) {
        assert!(Command::new("kill").args(["-TERM", &self.0.id().to_string()]).status().unwrap().success());
    }

    /// How the process ended, if it did within `within`.
    pub fn wait(&mut self, within: Duration) -> Option<std::process::ExitStatus> {
        let deadline = std::time::Instant::now() + within;
        while std::time::Instant::now() < deadline {
            if let Some(status) = self.0.try_wait().unwrap() {
                return Some(status);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        None
    }

    /// SIGKILL: no cleanup, no goodbye.
    pub fn kill(&mut self) {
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

pub struct Cluster {
    pub directory: PathBuf,
    pub url: String,
    pub db: PgPool,
    ports: Vec<u16>,
    env: Vec<(String, String)>,
    pub servers: Vec<Process>,
}

impl Cluster {
    /// A database of its own, and three servers on it. `None`, after saying so, without `TEST_DATABASE_URL`.
    pub async fn start(name: &str, env: &[(&str, &str)]) -> Option<Self> {
        let Ok(admin_url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
            return None;
        };
        let database = format!("ostro_test_server_{name}");
        let admin = PgPool::connect(&admin_url).await.unwrap();
        for sql in [format!("drop database if exists {database} with (force)"), format!("create database {database}")] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
        }
        let url = format!("{}/{database}", admin_url.rsplit_once('/').unwrap().0);
        let directory = std::env::temp_dir().join(format!("{database}_{}", std::process::id()));
        drop(std::fs::remove_dir_all(&directory));
        std::fs::create_dir_all(&directory).unwrap();
        let free_port = |_| std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let mut cluster = Self {
            directory,
            db: PgPool::connect(&url).await.unwrap(),
            url,
            ports: (0..3).map(free_port).collect(),
            env: env.iter().map(|(name, value)| ((*name).into(), (*value).into())).collect(),
            servers: vec![],
        };
        for server in 0..3 {
            let process = cluster.server(server);
            cluster.servers.push(process);
        }
        Some(cluster)
    }

    pub fn server(&self, number: usize) -> Process {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ostro-server"));
        command.arg("serve").env("OSTRO_DATABASE_URL", &self.url).envs(self.env.iter().cloned());
        command.env("OSTRO_LISTEN", format!("127.0.0.1:{}", self.ports[number]));
        let log = self.directory.join(format!("server{number}.log"));
        let log = std::fs::OpenOptions::new().create(true).append(true).open(log).unwrap();
        Process(command.stderr(Stdio::from(log)).spawn().unwrap())
    }

    pub fn addresses(&self) -> Vec<String> {
        self.ports.iter().map(|port| format!("http://127.0.0.1:{port}")).collect()
    }

    pub fn log(&self, number: usize) -> String {
        std::fs::read_to_string(self.directory.join(format!("server{number}.log"))).unwrap_or_default()
    }

    pub async fn count(&self, sql: &'static str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(&self.db).await.unwrap()
    }

    /// Who holds an unexpired lease, in which epoch.
    pub async fn lease(&self) -> Option<(usize, i64)> {
        let sql = "select holder, epoch from core_lease where expires_at > clock_timestamp()";
        let row: Option<(String, i64)> = sqlx::query_as(sql).fetch_optional(&self.db).await.unwrap();
        row.map(|(holder, epoch)| (self.node(&holder), epoch))
    }

    /// Waits for a lease in an epoch after `after`.
    pub async fn leader(&self, after: i64) -> (usize, i64) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some((node, epoch)) = self.lease().await
                && epoch > after
            {
                return (node, epoch);
            }
            assert!(Instant::now() < deadline, "nobody took the lease, see {}", self.directory.display());
            sleep(Duration::from_millis(10)).await;
        }
    }

    pub async fn last_seq(&self) -> i64 {
        self.count("select coalesce(max(last_seq), 0) from core_lease").await
    }

    fn node(&self, holder: &str) -> usize {
        let port: u16 = holder.split(['/', ':']).nth(1).unwrap().parse().unwrap();
        self.ports.iter().position(|&p| p == port).unwrap()
    }

    /// Every fact in the journal, in order.
    pub async fn journal(&self) -> Vec<(i64, Fact)> {
        let sql = "select seq, kind, payload from fact order by seq";
        let rows: Vec<(i64, String, Vec<u8>)> = sqlx::query_as(sql).fetch_all(&self.db).await.unwrap();
        rows.into_iter().map(|(seq, kind, payload)| (seq, fact::decode(&kind, &payload).unwrap())).collect()
    }
}

pub fn client(address: &str) -> ControlClient<Channel> {
    let channel = Channel::from_shared(address.to_owned()).unwrap().connect_lazy();
    ControlClient::new(channel).max_decoding_message_size(ostro_proto::MAX_MESSAGE_BYTES)
}

/// Repeats a request on all nodes until the leader answers. Only for requests that may be repeated.
pub async fn ask<T, F>(addresses: &[String], request: impl Fn(ControlClient<Channel>) -> F) -> T
where
    F: Future<Output = Result<tonic::Response<T>, Status>>,
{
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        for address in addresses {
            match request(client(address)).await {
                Ok(answer) => return answer.into_inner(),
                // A standby, a leader that stepped down, or a node that is not up or was killed.
                Err(status) if matches!(status.code(), Code::Unavailable | Code::Cancelled | Code::Unknown) => {}
                Err(status) => panic!("{status}"),
            }
        }
        assert!(Instant::now() < deadline, "nobody answers");
        sleep(Duration::from_millis(50)).await;
    }
}

/// A flow's IR: `tasks` are `(id, upstream ids)`, all in pool `p`, each holding one slot of `limit` if given.
pub fn flow(id: &str, tasks: &[(&str, &[&str])], limit: Option<&str>) -> String {
    let limits = limit.map_or(json!([]), |name| json!([{"name": name, "weight": 1}]));
    let tasks: Vec<_> = tasks
        .iter()
        .map(|(id, after)| {
            json!({"id": id, "kind": "python", "entrypoint": "tests:noop", "code_hash": "h", "inputs": [],
                   "after": after, "outputs": [], "retry": {"max_attempts": 1, "delay_ms": 0, "backoff": 1.0,
                   "max_delay_ms": 0}, "timeout_ms": null, "lease_ms": 20_000, "limits": limits, "resources": {},
                   "mode": "warm"})
        })
        .collect();
    json!({"format": ostro_core::ir::FORMAT, "id": id, "namespace": "test", "version": "v1", "image": "none",
           "pool": "p", "params": {}, "schedule": null, "catch_up": "none", "max_active_runs": 10_000,
           "max_active_tasks": 16, "tasks": tasks})
    .to_string()
}

pub async fn put_flow(addresses: &[String], ir_json: String) {
    let request = proto::PutFlowRequest { ir_json };
    ask(addresses, |mut c| {
        let request = request.clone();
        async move { c.put_flow(request).await }
    })
    .await;
}

pub async fn set_limit(addresses: &[String], name: &str, capacity: u32) {
    let request = proto::SetLimitRequest { name: name.into(), capacity };
    ask(addresses, |mut c| {
        let request = request.clone();
        async move { c.set_limit(request).await }
    })
    .await;
}

/// Returns once the run is committed, so it must never get lost.
pub async fn trigger(addresses: &[String], flow: &str, key: &str) -> proto::TriggerReply {
    let request = proto::TriggerRequest { flow: flow.into(), key: key.into(), params_json: String::new() };
    ask(addresses, |mut c| {
        let request = request.clone();
        async move { c.trigger(request).await }
    })
    .await
}

/// The end of every run in the journal, by run.
pub fn ends(journal: &[(i64, Fact)]) -> HashMap<i64, fact::RunEnd> {
    let ends = journal.iter().filter_map(|(_, fact)| match fact {
        Fact::RunFinished { run, end, .. } => Some((*run, *end)),
        _ => None,
    });
    ends.collect()
}

/// An agent played by the test: it says only what the test makes it say.
pub struct FakeAgent {
    pub to_core: mpsc::Sender<FromAgent>,
    from_core: Streaming<ToAgent>,
}

impl FakeAgent {
    /// Says Up to the leader.
    pub async fn attach(addresses: &[String], agent: &str, capacity: u32) -> Self {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            for address in addresses {
                let (to_core, messages) = mpsc::channel(100);
                let up = proto::Up { agent: agent.into(), pool: "p".into(), capacity, attempts: vec![] };
                to_core.send(FromAgent { message: Some(from_agent::Message::Up(up)) }).await.unwrap();
                if let Ok(from_core) = client(address).attach(ReceiverStream::new(messages)).await {
                    return Self { to_core, from_core: from_core.into_inner() };
                }
            }
            assert!(Instant::now() < deadline, "nobody accepts an agent");
            sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn say(&self, message: from_agent::Message) {
        self.to_core.send(FromAgent { message: Some(message) }).await.unwrap();
    }

    /// Whether the leader ends the stream within `within`. Messages before the end are skipped.
    pub async fn ends(&mut self, within: Duration) -> bool {
        let end = async { while let Ok(Some(_)) = self.from_core.message().await {} };
        tokio::time::timeout(within, end).await.is_ok()
    }

    /// Every message until the stream ends, with when it arrived.
    pub async fn until_end(mut self) -> Vec<(Instant, ToAgent)> {
        let mut heard = Vec::new();
        while let Ok(Some(message)) = self.from_core.message().await {
            heard.push((Instant::now(), message));
        }
        heard
    }

    /// The next message, or `None` if none comes in time. Panics when the stream ends.
    pub async fn next(&mut self, within: Duration) -> Option<ToAgent> {
        let message = tokio::time::timeout(within, self.from_core.message()).await.ok()?;
        let Some(message) = message.unwrap() else { panic!("the leader closed the stream") };
        Some(message)
    }
}

/// The test agent drops a message of an epoch older than one it has heard: it comes from a leader that was deposed.
pub fn stale(newest: i64, message: &ToAgent) -> bool {
    message.epoch < newest
}

/// One run of an attempt's user code, as the agent saw it.
#[derive(Debug, Clone)]
pub struct Execution {
    pub token: proto::Token,
    pub start: Instant,
    pub end: Option<Instant>,
    /// The journal's `last_seq` read when `Start` arrived, before the code ran: invariant 5 needs the attempt's
    /// `TaskRunning` at or below it.
    pub committed: i64,
    /// Wall clock, in milliseconds since the Unix epoch.
    pub wall_ms: i64,
}

#[derive(Debug, Default)]
pub struct Log {
    pub executions: Vec<Execution>,
    /// Messages of an epoch older than one already seen.
    pub dropped: u64,
    /// Attempts the agent killed itself because its lease ran out.
    pub self_kills: u64,
    /// Epochs in the order they were first seen.
    pub epochs: Vec<i64>,
}

type Key = (i64, u32, u32, u64);

fn key(token: &proto::Token) -> Key {
    (token.run, token.task, token.attempt, token.nonce)
}

#[derive(PartialEq, Clone, Copy)]
enum Phase {
    Prepared,
    Running,
    Finished,
}

struct Attempt {
    token: proto::Token,
    phase: Phase,
    lease: Duration,
    /// When it is discarded if no Start came; when its lease ends while it runs.
    deadline: Instant,
    /// The last Renew, AskStart or Result sent.
    said: Instant,
    /// When each renewal not yet answered was sent, by its number.
    renewals: HashMap<u64, Instant>,
    code: Option<JoinHandle<()>>,
    execution: Option<usize>,
    result: Option<proto::result::Outcome>,
}

/// An agent that speaks the protocol honestly: it prepares on Assign, runs user code (a sleep) only on Start,
/// renews, sends its result until Settled, drops messages of an older epoch, and reconnects to the next leader.
pub struct TestAgent {
    pub log: Arc<Mutex<Log>>,
    task: JoinHandle<()>,
}

impl Drop for TestAgent {
    fn drop(&mut self) {
        self.task.abort();
    }
}

const ACCEPT: Duration = Duration::from_secs(10);
const AGAIN: Duration = Duration::from_secs(2);

impl TestAgent {
    /// `work` says how long the user code of an attempt runs.
    pub fn start(
        name: &str,
        capacity: u32,
        addresses: Vec<String>,
        work: fn(&proto::Token) -> Duration,
        db: PgPool,
    ) -> Self {
        let log = Arc::new(Mutex::new(Log::default()));
        let mut agent =
            Agent { name: name.into(), capacity, work, db, log: log.clone(), attempts: HashMap::new(), renewals: 0 };
        let task = tokio::spawn(async move { agent.run(&addresses).await });
        Self { log, task }
    }

    pub fn executions(&self) -> Vec<Execution> {
        self.log.lock().unwrap().executions.clone()
    }
}

struct Agent {
    name: String,
    capacity: u32,
    work: fn(&proto::Token) -> Duration,
    db: PgPool,
    log: Arc<Mutex<Log>>,
    attempts: HashMap<Key, Attempt>,
    renewals: u64,
}

impl Agent {
    async fn run(&mut self, addresses: &[String]) {
        let (done, mut finished) = mpsc::channel::<Key>(1000);
        let mut newest = 0;
        loop {
            let (to_core, mut from_core) = self.connect(addresses).await;
            // What the last leader may not have heard.
            for attempt in self.attempts.values_mut() {
                let message = match (attempt.phase, &attempt.result) {
                    (Phase::Finished, Some(outcome)) => from_agent::Message::Result(proto::Result {
                        token: Some(attempt.token),
                        outcome: Some(outcome.clone()),
                    }),
                    // The last leader may have missed `Accepted`: the core starts the attempt or abandons it.
                    (Phase::Prepared, _) => from_agent::Message::AskStart(attempt.token),
                    _ => continue,
                };
                attempt.said = Instant::now();
                drop(to_core.send(FromAgent { message: Some(message) }).await);
            }
            let mut tick = tokio::time::interval(Duration::from_millis(50));
            loop {
                tokio::select! {
                    message = from_core.message() => match message {
                        Ok(Some(message)) => self.heard(message, &mut newest, &to_core, &done).await,
                        _ => break, // the leader stepped down or died: find the next one
                    },
                    Some(key) = finished.recv() => {
                        let outcome = proto::result::Outcome::Success(proto::Success { outputs: vec![] });
                        self.finish(key, outcome, &to_core).await;
                    }
                    _ = tick.tick() => self.tick(&to_core).await,
                }
            }
        }
    }

    async fn connect(&self, addresses: &[String]) -> (mpsc::Sender<FromAgent>, Streaming<ToAgent>) {
        loop {
            for address in addresses {
                let (to_core, messages) = mpsc::channel(1000);
                let attempts = self.attempts.values().map(|attempt| proto::Attempt {
                    token: Some(attempt.token),
                    phase: match attempt.phase {
                        Phase::Prepared => proto::Phase::Prepared,
                        Phase::Running => proto::Phase::Running,
                        Phase::Finished => proto::Phase::Finished,
                    }
                    .into(),
                });
                let up = proto::Up {
                    agent: self.name.clone(),
                    pool: "p".into(),
                    capacity: self.capacity,
                    attempts: attempts.collect(),
                };
                to_core.send(FromAgent { message: Some(from_agent::Message::Up(up)) }).await.unwrap();
                if let Ok(from_core) = client(address).attach(ReceiverStream::new(messages)).await {
                    return (to_core, from_core.into_inner());
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn heard(
        &mut self,
        message: ToAgent,
        newest: &mut i64,
        to_core: &mpsc::Sender<FromAgent>,
        done: &mpsc::Sender<Key>,
    ) {
        if stale(*newest, &message) {
            self.log.lock().unwrap().dropped += 1;
            return;
        }
        if message.epoch > *newest {
            *newest = message.epoch;
            self.log.lock().unwrap().epochs.push(message.epoch);
        }
        let say = async |message| drop(to_core.send(FromAgent { message: Some(message) }).await);
        match message.message.unwrap() {
            to_agent::Message::Assign(assign) => {
                let token = assign.token.unwrap();
                let lease = Duration::from_millis(assign.work.unwrap().lease_ms as u64);
                let now = Instant::now();
                let attempt = self.attempts.entry(key(&token)).or_insert(Attempt {
                    token,
                    phase: Phase::Prepared,
                    lease,
                    deadline: now + ACCEPT,
                    said: now,
                    renewals: HashMap::new(),
                    code: None,
                    execution: None,
                    result: None,
                });
                if attempt.phase == Phase::Prepared {
                    say(from_agent::Message::Accepted(token)).await;
                }
            }
            to_agent::Message::Start(token) => {
                let Some(attempt) = self.attempts.get_mut(&key(&token)) else { return };
                if attempt.phase != Phase::Prepared {
                    return; // started once only
                }
                let committed: i64 =
                    sqlx::query_scalar("select last_seq from core_lease").fetch_one(&self.db).await.unwrap();
                let start = Instant::now();
                attempt.phase = Phase::Running;
                attempt.deadline = start + attempt.lease;
                let mut log = self.log.lock().unwrap();
                attempt.execution = Some(log.executions.len());
                let wall_ms =
                    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
                log.executions.push(Execution { token, start, end: None, committed, wall_ms });
                drop(log);
                let (done, work) = (done.clone(), (self.work)(&token));
                attempt.code = Some(tokio::spawn(async move {
                    sleep(work).await;
                    let _ = done.send(key(&token)).await;
                }));
            }
            to_agent::Message::Abandon(token) => {
                if self.attempts.get(&key(&token)).is_some_and(|attempt| attempt.phase == Phase::Prepared) {
                    self.attempts.remove(&key(&token));
                }
            }
            to_agent::Message::Renewed(renewed) => {
                let token = renewed.token.unwrap();
                // From when this renewal was sent, not the latest one: an answer may come late.
                if let Some(attempt) = self.attempts.get_mut(&key(&token))
                    && attempt.phase == Phase::Running
                    && let Some(sent) = attempt.renewals.remove(&renewed.seq)
                {
                    attempt.deadline = attempt.deadline.max(sent + Duration::from_millis(renewed.lease_ms as u64));
                }
            }
            to_agent::Message::Kill(token) => match self.attempts.get(&key(&token)).map(|attempt| attempt.phase) {
                Some(Phase::Running) => {
                    let outcome = proto::result::Outcome::Failure(proto::Failure { retry: true });
                    self.finish(key(&token), outcome, to_core).await;
                }
                Some(Phase::Prepared) => drop(self.attempts.remove(&key(&token))),
                _ => {}
            },
            to_agent::Message::Settled(token) => drop(self.attempts.remove(&key(&token))),
        }
    }

    /// The user code ended, or was stopped: the attempt holds its result until it is settled.
    async fn finish(&mut self, key: Key, outcome: proto::result::Outcome, to_core: &mpsc::Sender<FromAgent>) {
        let Some(attempt) = self.attempts.get_mut(&key) else { return };
        if attempt.phase != Phase::Running {
            return;
        }
        if let Some(code) = attempt.code.take() {
            code.abort();
        }
        if let Some(index) = attempt.execution {
            self.log.lock().unwrap().executions[index].end = Some(Instant::now());
        }
        attempt.phase = Phase::Finished;
        attempt.result = Some(outcome.clone());
        attempt.said = Instant::now();
        let result = proto::Result { token: Some(attempt.token), outcome: Some(outcome) };
        drop(to_core.send(FromAgent { message: Some(from_agent::Message::Result(result)) }).await);
    }

    async fn tick(&mut self, to_core: &mpsc::Sender<FromAgent>) {
        let now = Instant::now();
        let mut expired = Vec::new();
        let mut discarded = Vec::new();
        for (key, attempt) in &mut self.attempts {
            let message = match attempt.phase {
                Phase::Prepared if now >= attempt.deadline => {
                    discarded.push(*key);
                    continue;
                }
                Phase::Running if now >= attempt.deadline => {
                    expired.push(*key);
                    continue;
                }
                Phase::Running if now >= attempt.said + attempt.lease / 4 => {
                    self.renewals += 1;
                    attempt.renewals.insert(self.renewals, now);
                    from_agent::Message::Renew(proto::Renew { token: Some(attempt.token), seq: self.renewals })
                }
                Phase::Prepared if now >= attempt.said + AGAIN => from_agent::Message::AskStart(attempt.token),
                Phase::Finished if now >= attempt.said + AGAIN => from_agent::Message::Result(proto::Result {
                    token: Some(attempt.token),
                    outcome: attempt.result.clone(),
                }),
                _ => continue,
            };
            attempt.said = now;
            drop(to_core.send(FromAgent { message: Some(message) }).await);
        }
        for key in discarded {
            self.attempts.remove(&key);
        }
        for key in expired {
            self.log.lock().unwrap().self_kills += 1;
            self.finish(key, proto::result::Outcome::Failure(proto::Failure { retry: true }), to_core).await;
        }
    }
}

/// Checks the agents' logs against invariants 5, 6 and 9 and returns the most executions that ever ran at once
/// after `from`, and at all.
pub fn check_executions(journal: &[(i64, Fact)], executions: &[Execution], from: Instant) -> (usize, usize) {
    // Invariant 5: the attempt's `TaskRunning` was committed before its code started.
    let mut assigned_at = HashMap::new();
    let mut running_at: HashMap<(i64, u16), Vec<(i64, i64)>> = HashMap::new(); // (assigned seq, running seq)
    let mut latest: HashMap<(i64, u16), i64> = HashMap::new();
    for (seq, fact) in journal {
        match fact {
            Fact::TaskAssigned { token, .. } => {
                assigned_at.insert((token.run, token.task, token.attempt, token.nonce), *seq);
                latest.insert((token.run, token.task), *seq);
            }
            Fact::TaskRunning { run, task, .. } => {
                if let Some(&assigned) = latest.get(&(*run, *task)) {
                    running_at.entry((*run, *task)).or_default().push((assigned, *seq));
                }
            }
            _ => {}
        }
    }
    for execution in executions {
        let token = execution.token;
        let task = u16::try_from(token.task).unwrap();
        let assigned = assigned_at.get(&(token.run, task, token.attempt, token.nonce));
        let assigned = assigned.unwrap_or_else(|| panic!("invariant 5: {token:?} ran but was never assigned"));
        let running = running_at.get(&(token.run, task)).and_then(|list| list.iter().find(|(a, _)| a == assigned));
        let Some(&(_, running)) = running else { panic!("invariant 5: {token:?} ran but never was Running") };
        assert!(
            running <= execution.committed,
            "invariant 5: {token:?} started when the journal ended at {}, its TaskRunning is seq {running}",
            execution.committed
        );
    }

    // Invariant 6: the attempts of one task never overlap.
    let mut by_task: HashMap<(i64, u32), Vec<&Execution>> = HashMap::new();
    for execution in executions {
        by_task.entry((execution.token.run, execution.token.task)).or_default().push(execution);
    }
    for (task, list) in &mut by_task {
        list.sort_by_key(|execution| execution.start);
        for pair in list.windows(2) {
            let end = pair[0].end.unwrap_or_else(|| panic!("{task:?} never ended"));
            assert!(end <= pair[1].start, "invariant 6: two attempts of {task:?} ran at once");
        }
    }

    // How many ran at once: ends before starts at the same instant.
    let mut edges: Vec<(Instant, i64)> = Vec::new();
    for execution in executions {
        edges.push((execution.start, 1));
        edges.push((execution.end.unwrap_or_else(|| panic!("{:?} never ended", execution.token)), -1));
    }
    edges.sort();
    let (mut now, mut most, mut most_after) = (0i64, 0i64, 0i64);
    for (at, change) in edges {
        now += change;
        most = most.max(now);
        if at > from {
            most_after = most_after.max(now);
        }
    }
    (most_after as usize, most as usize)
}

/// `p50`, `p95`, ... of a list of durations, in milliseconds.
pub fn percentiles(mut values: Vec<f64>) -> String {
    values.sort_by(f64::total_cmp);
    let at = |share: f64| values[((values.len() - 1) as f64 * share) as usize];
    format!("min {:.0}, p50 {:.0}, p95 {:.0}, max {:.0}", at(0.0), at(0.5), at(0.95), at(1.0))
}
