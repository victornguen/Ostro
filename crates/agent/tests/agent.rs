//! The real agent binary, a fake leader that speaks the real protocol, and the test playing the runner over the
//! agent's socket with real processes, so that there are real pids to kill.
#![expect(clippy::unwrap_used, clippy::expect_used, clippy::panic, reason = "a test stops at the first surprise")]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ostro_blob::testing::{self, Front, bucket, closing, fetch, object, signed, store, versions};
use ostro_blob::{MOST_CODE_BYTES, code_key, sha256};
use ostro_proto::prost::Message as _;
use ostro_proto::v2::control_server::{Control, ControlServer};
use ostro_proto::v2::{self as proto, FromAgent, ToAgent, from_agent, result::Outcome, to_agent};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep, timeout};
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

const EPOCH: i64 = 5;
const WAIT: Duration = Duration::from_secs(10);
/// What an agent runs, and what it keeps and stops on, is each test's to say, not that of whoever runs it.
const OWN: [&str; 8] = [
    "OSTRO_COMMANDS",
    "OSTRO_CODE",
    "OSTRO_KEEP_LOGS",
    "OSTRO_STOP_WITH_STDIN",
    "OSTRO_LOCAL_STORAGE",
    "OSTRO_SECRETS",
    "OSTRO_SECRETS_DIR",
    "OSTRO_SECRETS_EXEC",
];
/// What ending a task's processes may take, soft signal included, with six copies of this suite on one machine.
const KILL_ALLOWANCE: Duration = Duration::from_secs(5);
/// Between the soft signal and the kill: a process that ignores the soft signal lives at least this long after it.
const KILL_AFTER: Duration = Duration::from_millis(300);

// The fake leader.

struct Link {
    /// What the agent presented as its own.
    authorization: Option<String>,
    up: proto::Up,
    from: Streaming<FromAgent>,
    to: mpsc::Sender<Result<ToAgent, Status>>,
}

impl Link {
    /// The agent's next message.
    async fn next(&mut self) -> from_agent::Message {
        let message = timeout(WAIT, self.from.message()).await.expect("the agent said nothing");
        message.expect("the stream failed").expect("the stream ended").message.expect("an empty message")
    }

    /// The next message `pick` takes, skipping others.
    async fn expect<T>(&mut self, what: &str, pick: impl Fn(from_agent::Message) -> Option<T>) -> T {
        let deadline = Instant::now() + WAIT;
        loop {
            let message = tokio::time::timeout_at(deadline, self.from.message()).await;
            let message = message.unwrap_or_else(|_| panic!("no {what}")).unwrap().expect("the stream ended");
            if let Some(found) = message.message.and_then(&pick) {
                return found;
            }
        }
    }

    /// Every message within `during`.
    async fn during(&mut self, during: Duration) -> Vec<from_agent::Message> {
        let mut heard = Vec::new();
        let until = Instant::now() + during;
        while let Ok(Ok(Some(message))) = tokio::time::timeout_at(until, self.from.message()).await {
            heard.extend(message.message);
        }
        heard
    }

    async fn say(&self, epoch: i64, message: to_agent::Message) {
        self.to.send(Ok(ToAgent { epoch, message: Some(message) })).await.unwrap();
    }

    /// Ends the stream, as a leader that steps down or a broken network does.
    fn cut(&mut self) {
        self.to = mpsc::channel(1).0;
    }

    async fn accepted(&mut self) -> proto::Token {
        self.expect("Accepted", |m| if let from_agent::Message::Accepted(t) = m { Some(t) } else { None }).await
    }

    async fn ask_start(&mut self) -> proto::Token {
        self.expect("AskStart", |m| if let from_agent::Message::AskStart(t) = m { Some(t) } else { None }).await
    }

    async fn result(&mut self) -> proto::Result {
        self.expect("a result", |m| if let from_agent::Message::Result(r) = m { Some(r) } else { None }).await
    }

    async fn renew(&mut self) -> proto::Renew {
        self.expect("a renewal", |m| if let from_agent::Message::Renew(r) = m { Some(r) } else { None }).await
    }

    /// The capacity of the next `Up` on this stream.
    async fn room(&mut self) -> u32 {
        self.expect("Up", |m| if let from_agent::Message::Up(up) = m { Some(up.capacity) } else { None }).await
    }
}

fn results(messages: &[from_agent::Message]) -> usize {
    messages.iter().filter(|m| matches!(m, from_agent::Message::Result(_))).count()
}

fn phases(up: &proto::Up) -> Vec<(i64, proto::Phase)> {
    let mut phases: Vec<_> = up.attempts.iter().map(|a| (a.token.unwrap().run, a.phase())).collect();
    phases.sort_by_key(|(run, _)| *run);
    phases
}

#[derive(Clone)]
struct Fake {
    links: mpsc::UnboundedSender<Link>,
    /// Attach waits while this is false: the network is cut.
    open: watch::Receiver<bool>,
    refuse: Arc<Mutex<Option<Status>>>,
}

type Answer<T> = Result<Response<T>, Status>;

#[tonic::async_trait]
impl Control for Fake {
    type AttachStream = Pin<Box<dyn Stream<Item = Result<ToAgent, Status>> + Send>>;

    async fn attach(&self, request: Request<Streaming<FromAgent>>) -> Answer<Self::AttachStream> {
        let refusal = self.refuse.lock().unwrap().clone();
        if let Some(refusal) = refusal {
            return Err(refusal);
        }
        drop(self.open.clone().wait_for(|open| *open).await.map(|_| ()));
        let authorization = request.metadata().get("authorization").map(|value| value.to_str().unwrap().to_owned());
        let mut from = request.into_inner();
        let Some(FromAgent { message: Some(from_agent::Message::Up(up)) }) = from.message().await? else {
            return Err(Status::invalid_argument("the first message must be Up"));
        };
        let (to, messages) = mpsc::channel(1024);
        drop(self.links.send(Link { authorization, up, from, to }));
        Ok(Response::new(Box::pin(ReceiverStream::new(messages))))
    }

    async fn put_flow(&self, _: Request<proto::PutFlowRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn deactivate(&self, _: Request<proto::DeactivateRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn set_paused(&self, _: Request<proto::SetPausedRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn set_limit(&self, _: Request<proto::SetLimitRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn trigger(&self, _: Request<proto::TriggerRequest>) -> Answer<proto::TriggerReply> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn cancel(&self, _: Request<proto::CancelRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn agent_gone(&self, _: Request<proto::AgentGoneRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn enable_feature(&self, _: Request<proto::EnableFeatureRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn get_agents(&self, _: Request<proto::GetAgentsRequest>) -> Answer<proto::Agents> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn put_role(&self, _: Request<proto::PutRoleRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn delete_role(&self, _: Request<proto::DeleteRoleRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn grant(&self, _: Request<proto::GrantRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn revoke(&self, _: Request<proto::RevokeRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn get_access(&self, _: Request<proto::GetAccessRequest>) -> Answer<proto::Access> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn get_my_access(&self, _: Request<proto::GetMyAccessRequest>) -> Answer<proto::MyAccess> {
        Err(Status::unimplemented("not in tests"))
    }

    async fn get_audit(&self, _: Request<proto::GetAuditRequest>) -> Answer<proto::Audit> {
        Err(Status::unimplemented("not in tests"))
    }

    async fn cleanup(&self, _: Request<proto::CleanupRequest>) -> Answer<proto::CleanupReply> {
        Err(Status::unimplemented("not in tests"))
    }

    async fn get_run(&self, _: Request<proto::GetRunRequest>) -> Answer<proto::GetRunReply> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn leader(&self, _: Request<proto::LeaderRequest>) -> Answer<proto::LeaderReply> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn get_state(&self, _: Request<proto::GetStateRequest>) -> Answer<proto::GetStateReply> {
        Err(Status::unimplemented("not in tests"))
    }
}

struct Leader {
    address: String,
    links: mpsc::UnboundedReceiver<Link>,
    open: watch::Sender<bool>,
    refuse: Arc<Mutex<Option<Status>>>,
}

impl Leader {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let (links, linked) = mpsc::unbounded_channel();
        let (open, opened) = watch::channel(true);
        let refuse = Arc::new(Mutex::new(None));
        let fake = Fake { links, open: opened, refuse: refuse.clone() };
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let server = tonic::transport::Server::builder().add_service(ControlServer::new(fake));
        tokio::spawn(server.serve_with_incoming(incoming));
        Self { address, links: linked, open, refuse }
    }

    async fn link(&mut self) -> Link {
        timeout(WAIT, self.links.recv()).await.expect("the agent did not attach").unwrap()
    }
}

// The agent.

struct Agent {
    child: Option<Child>,
    directory: PathBuf,
}

impl Agent {
    fn start(directory: &Path, servers: &[&str], env: &[(&str, &str)], command: &[&str]) -> Self {
        Self::start_fed(directory, servers, env, command, Stdio::null())
    }

    /// `start`, with what the agent has as its standard input.
    fn start_fed(directory: &Path, servers: &[&str], env: &[(&str, &str)], command: &[&str], stdin: Stdio) -> Self {
        let log = std::fs::OpenOptions::new().create(true).append(true).open(directory.join("agent.log")).unwrap();
        let mut agent = Command::new(env!("CARGO_BIN_EXE_ostro-agent"));
        agent.args(command).env("OSTRO_AGENT_DIR", directory.join("a")).env("OSTRO_AGENT", "a1");
        agent.env("OSTRO_SERVERS", servers.join(","));
        let kill_after = KILL_AFTER.as_millis().to_string();
        for (name, value) in [
            ("OSTRO_AGAIN_MS", "100"),
            // Preparing, identification included, takes seconds when six copies of this suite share a machine.
            ("OSTRO_ACCEPT_MS", "8000"),
            ("OSTRO_START_MS", "8000"),
            ("OSTRO_RESEND_MS", "300"),
            ("OSTRO_KILL_AFTER_MS", kill_after.as_str()),
            // A slow write on a shared machine finishes; a stop over a hung disk still ends well within `WAIT`.
            ("OSTRO_DISK_WAIT_MS", "2000"),
            ("RUST_LOG", "debug,h2=info,tower=info,hyper=info,hyper_util=info"),
        ] {
            agent.env(name, value);
        }
        // The test kit's own keys of the store: what reaches the runner host must come from the agent alone.
        for variable in ["OSTRO_TEST_S3", "OSTRO_TEST_S3_KEY", "OSTRO_TEST_S3_SECRET"] {
            agent.env_remove(variable);
        }
        for variable in OWN.iter().chain(&ostro_proto::TOKEN_VARIABLES) {
            agent.env_remove(variable);
        }
        agent.envs(env.iter().copied()).stdin(stdin).stderr(log);
        Self { child: Some(agent.spawn().unwrap()), directory: directory.to_owned() }
    }

    fn socket(&self) -> PathBuf {
        self.directory.join("a/runner/sock")
    }

    /// SIGKILL: no cleanup.
    fn crash(&mut self) {
        if let Some(mut child) = self.child.take() {
            drop(child.kill());
            drop(child.wait());
        }
    }

    /// SIGTERM, and how it ended.
    fn terminate(&mut self) -> std::process::ExitStatus {
        let id = self.child.as_ref().unwrap().id().to_string();
        assert!(Command::new("kill").args(["-TERM", &id]).status().unwrap().success());
        self.ended("SIGTERM")
    }

    /// The end of its standard input, for one started with a pipe.
    fn close_stdin(&mut self) {
        drop(self.child.as_mut().unwrap().stdin.take().expect("not started with a pipe"));
    }

    /// How it ended, once it has. Its standard input is left as it is.
    fn ended(&mut self, on: &str) -> std::process::ExitStatus {
        let mut child = self.child.take().unwrap();
        let deadline = std::time::Instant::now() + WAIT;
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status;
            }
            if std::time::Instant::now() >= deadline {
                drop(child.kill());
                drop(child.wait());
                panic!("the agent did not end on {on}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Agent {
    /// SIGTERM, so that a runner host it supervises ends with it; SIGKILL if it does not end in time.
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else { return };
        drop(Command::new("kill").args(["-TERM", &child.id().to_string()]).status());
        let deadline = std::time::Instant::now() + WAIT;
        while matches!(child.try_wait(), Ok(None)) && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        drop(child.kill());
        drop(child.wait());
    }
}

/// The processes of the runner host whose pid is written to `started`, once it has started one of its own.
async fn runner_tree(started: &Path) -> Vec<u32> {
    let deadline = Instant::now() + WAIT;
    loop {
        let runner = std::fs::read_to_string(started).unwrap_or_default();
        if let Ok(runner) = runner.trim().parse::<u32>()
            && tree(runner).len() >= 2
        {
            return tree(runner);
        }
        assert!(Instant::now() < deadline, "the runner host did not start");
        sleep(Duration::from_millis(20)).await;
    }
}

/// What the runner host wrote of its environment to `file`, once it has.
async fn dumped_environment(file: &Path) -> String {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Ok(seen) = std::fs::read_to_string(file) {
            return seen;
        }
        assert!(Instant::now() < deadline, "the runner host did not start: {}", file.display());
        sleep(Duration::from_millis(20)).await;
    }
}

/// A directory of the test's own, short enough for a socket path.
fn directory(name: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!("oa-{name}-{}", std::process::id()));
    drop(std::fs::remove_dir_all(&directory));
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

// The runner, played by the test.

struct Line {
    read: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
}

impl Line {
    async fn connect(socket: &Path) -> Self {
        let deadline = Instant::now() + WAIT;
        let stream = loop {
            match UnixStream::connect(socket).await {
                Ok(stream) => break stream,
                Err(error) => assert!(Instant::now() < deadline, "no socket at {}: {error}", socket.display()),
            }
            sleep(Duration::from_millis(20)).await;
        };
        let (read, write) = stream.into_split();
        Self { read: BufReader::new(read).lines(), write }
    }

    async fn say(&mut self, message: &Value) {
        self.raw(format!("{message}\n").as_bytes()).await;
    }

    /// For a connection the agent may have closed already.
    async fn try_say(&mut self, message: &Value) {
        drop(self.write.write_all(format!("{message}\n").as_bytes()).await);
    }

    async fn raw(&mut self, bytes: &[u8]) {
        self.write.write_all(bytes).await.unwrap();
    }

    async fn hear(&mut self) -> Value {
        let line = timeout(WAIT, self.read.next_line()).await.expect("the agent said nothing on the socket");
        serde_json::from_str(&line.unwrap().expect("the agent closed the connection")).unwrap()
    }

    /// The next line within `within`: `Some(None)` if the agent closed the connection.
    async fn hear_within(&mut self, within: Duration) -> Option<Option<Value>> {
        let line = timeout(within, self.read.next_line()).await.ok()?;
        Some(line.ok().flatten().map(|line| serde_json::from_str(&line).unwrap()))
    }

    /// Whether the agent closes the connection within `within`, skipping what it says before.
    async fn closed(&mut self, within: Duration) -> bool {
        let until = Instant::now() + within;
        loop {
            match tokio::time::timeout_at(until, self.read.next_line()).await {
                Err(_) => return false,
                Ok(Ok(Some(_))) => {}
                Ok(_) => return true,
            }
        }
    }
}

async fn host(agent: &Agent) -> Line {
    let mut host = Line::connect(&agent.socket()).await;
    host.say(&json!({"host": {"protocol": 1, "features": ["secrets"]}})).await;
    host
}

/// Processes the test started; killed when it ends, whatever happened.
#[derive(Default)]
struct Pids(Vec<u32>);

impl Drop for Pids {
    fn drop(&mut self) {
        for pid in &self.0 {
            // Most are gone already: that is the point of the tests.
            drop(Command::new("kill").args(["-9", &pid.to_string()]).stderr(Stdio::null()).status());
        }
    }
}

fn alive(pid: u32) -> bool {
    let state = Command::new("ps").args(["-o", "stat=", "-p", &pid.to_string()]).output().unwrap();
    let state = String::from_utf8(state.stdout).unwrap();
    !state.trim().is_empty() && !state.trim().starts_with('Z')
}

fn living(pids: &[u32]) -> Vec<u32> {
    pids.iter().copied().filter(|pid| alive(*pid)).collect()
}

fn tree(root: u32) -> Vec<u32> {
    let rows = Command::new("ps").args(["-A", "-o", "pid=,ppid="]).output().unwrap();
    let rows: Vec<(u32, u32)> = String::from_utf8(rows.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace().map(|field| field.parse().unwrap());
            Some((fields.next()?, fields.next()?))
        })
        .collect();
    let mut found = vec![root];
    loop {
        let more: Vec<u32> =
            rows.iter().filter(|(pid, ppid)| found.contains(ppid) && !found.contains(pid)).map(|r| r.0).collect();
        if more.is_empty() {
            return found;
        }
        found.extend(more);
    }
}

/// Waits until none of `pids` lives; false if one still does after `within`.
async fn all_dead(pids: &[u32], within: Duration) -> bool {
    let until = Instant::now() + within;
    while !living(pids).is_empty() {
        if Instant::now() > until {
            return false;
        }
        sleep(Duration::from_millis(20)).await;
    }
    true
}

/// Waits until the agent has logged `text`.
async fn logged(directory: &Path, text: &str) {
    let log = directory.join("agent.log");
    let deadline = Instant::now() + WAIT;
    while !std::fs::read_to_string(&log).unwrap().contains(text) {
        assert!(Instant::now() < deadline, "the agent never logged {text:?}");
        sleep(Duration::from_millis(20)).await;
    }
}

/// A task process: a shell running `script`, waited for until it has `count` processes.
async fn spawn(script: &str, count: usize, pids: &mut Pids) -> (u32, Vec<u32>) {
    let child = Command::new("sh").args(["-c", script]).stdin(Stdio::null()).spawn().unwrap();
    let deadline = Instant::now() + WAIT;
    let found = loop {
        let found = tree(child.id());
        if found.len() >= count {
            break found;
        }
        assert!(Instant::now() < deadline, "{script} did not start its children");
        sleep(Duration::from_millis(20)).await;
    };
    pids.0.extend(&found);
    let root = child.id();
    // A thread reaps it, as a runner host would, so that it does not stay a zombie.
    std::thread::spawn(move || drop({ child }.wait()));
    (root, found)
}

/// A shell with a child through the shell and one in a session of its own.
const FAMILY: &str = "sleep 301 & perl -MPOSIX -e 'if (!fork) { POSIX::setsid(); exec qw(sleep 302) } wait' & wait";

fn token(run: i64) -> proto::Token {
    proto::Token { run, task: 2, attempt: 1, nonce: 1000 + run.unsigned_abs() }
}

fn work(lease_ms: i64) -> proto::Work {
    proto::Work {
        flow: "f".into(),
        version: "v1".into(),
        task: "t".into(),
        kind: proto::Kind::Python.into(),
        entrypoint: "module:function".into(),
        inputs: vec![proto::Data { name: "a".into(), value: Some(proto::data::Value::InlineJson("[1,2]".into())) }],
        params_json: r#"{"p":true}"#.into(),
        partition: Some("2026-12-19".into()),
        attempt: 1,
        idempotency_key: "f/k/1/t".into(),
        lease_ms,
        timeout_ms: None,
        namespace: "n".into(),
        image: String::new(),
        outputs: vec![proto::Declared { name: "return".into(), inline: true }],
        secrets: vec![],
    }
}

fn assign(run: i64, work: proto::Work) -> to_agent::Message {
    to_agent::Message::Assign(proto::Assign { token: Some(token(run)), work: Some(work) })
}

struct Rig {
    directory: PathBuf,
    leader: Leader,
    agent: Agent,
    host: Line,
    link: Link,
    pids: Pids,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.agent.crash();
        drop(std::fs::remove_dir_all(&self.directory));
    }
}

async fn rig_with(name: &str, env: &[(&str, &str)], command: &[&str]) -> Rig {
    rig_fed(name, env, command, Stdio::null()).await
}

async fn rig_fed(name: &str, env: &[(&str, &str)], command: &[&str], stdin: Stdio) -> Rig {
    let directory = directory(name);
    let mut leader = Leader::start().await;
    let agent = Agent::start_fed(&directory, &[&leader.address], env, command, stdin);
    let mut link = leader.link().await;
    let host = host(&agent).await;
    // Without a runner host it has no room: its first `Up` goes before the host connects, the next once it has.
    assert_eq!(link.up.capacity, 0, "room before a runner host connected");
    assert_ne!(link.room().await, 0, "no room once the runner host connected");
    Rig { directory, leader, agent, host, link, pids: Pids::default() }
}

async fn rig(name: &str, env: &[(&str, &str)]) -> Rig {
    rig_with(name, env, &[]).await
}

impl Rig {
    /// A new stream after the old one ended: its `Up`.
    async fn reconnect(&mut self) -> Vec<(i64, proto::Phase)> {
        self.link.cut();
        self.link = self.leader.link().await;
        phases(&self.link.up)
    }

    /// The next agent after this one, on the same directory.
    async fn next_agent(&mut self, env: &[(&str, &str)]) {
        self.agent.crash();
        self.agent = Agent::start(&self.directory, &[&self.leader.address], env, &[]);
        self.link = self.leader.link().await;
        self.host = host(&self.agent).await;
        assert_ne!(self.link.room().await, 0);
    }

    /// Assigned and forked: the id the runner host was given.
    async fn fork(&mut self, run: i64, work: proto::Work) -> String {
        self.link.say(EPOCH, assign(run, work)).await;
        let fork = self.host.hear().await;
        assert_eq!(fork["fork"]["entrypoint"], "module:function");
        fork["fork"]["id"].as_str().unwrap().to_owned()
    }

    /// An attempt prepared in a process running `script`: assigned, forked, connected, ready, accepted. Returns the
    /// task's connection, its processes, and when `Accepted` arrived.
    async fn prepare(&mut self, run: i64, work: proto::Work, script: &str, count: usize) -> (Line, Vec<u32>, Instant) {
        let id = self.fork(run, work).await;
        let (root, pids) = spawn(script, count, &mut self.pids).await;
        self.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
        let mut task = Line::connect(&self.agent.socket()).await;
        task.say(&json!({"hello": {"id": id}})).await;
        task.say(&json!({"ready": {}})).await;
        assert_eq!(self.link.accepted().await, token(run));
        (task, pids, Instant::now())
    }

    async fn start(&mut self, run: i64, task: &mut Line) -> Value {
        self.link.say(EPOCH, to_agent::Message::Start(token(run))).await;
        task.hear().await
    }

    fn restart(&mut self) {
        self.agent.crash();
        self.agent = Agent::start(&self.directory, &[&self.leader.address], &[], &[]);
    }
}

/// `retry` and `infra` of a failure.
fn failure(result: &proto::Result) -> Option<(bool, bool)> {
    match &result.outcome {
        Some(Outcome::Failure(failure)) => Some((failure.retry, failure.infra)),
        _ => None,
    }
}

fn reason(result: &proto::Result) -> &str {
    match &result.outcome {
        Some(Outcome::Failure(failure)) => &failure.reason,
        _ => "",
    }
}

fn renewed(renew: &proto::Renew, lease_ms: i64) -> to_agent::Message {
    to_agent::Message::Renewed(proto::Renewed { token: renew.token, lease_ms, seq: renew.seq })
}

// The three-step start.

#[tokio::test]
async fn inv5_user_code_starts_only_on_start_and_an_unanswered_accept_is_asked_again() {
    let mut rig = rig("inv5", &[]).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 310", 1).await;
    assert!(task.hear_within(Duration::from_millis(400)).await.is_none(), "the task heard something before Start");
    assert_eq!(rig.link.ask_start().await, token(1));
    let start = rig.start(1, &mut task).await;
    let expected = json!({"start": {"inputs": [{"name": "a", "value": [1, 2]}], "params": {"p": true},
                                    "partition": "2026-12-19", "attempt": 1, "idempotency_key": "f/k/1/t",
                                    "outputs": [{"name": "return", "inline": true}]}});
    assert_eq!(start, expected);
}

#[tokio::test]
async fn a_prepared_attempt_with_no_start_is_discarded_in_time_and_a_late_start_is_dropped() {
    let mut rig = rig("discard", &[]).await;
    let (mut task, pids, accepted) = rig.prepare(1, work(60_000), "sleep 311", 1).await;
    assert!(all_dead(&pids, WAIT + WAIT).await, "the prepared process was not discarded");
    assert!(accepted.elapsed() >= Duration::from_millis(7_600), "discarded early: {:?}", accepted.elapsed());
    assert!(task.closed(WAIT).await, "its connection stays open");
    rig.link.during(Duration::from_millis(200)).await; // what it asked before
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let heard = rig.link.during(Duration::from_millis(400)).await;
    assert!(heard.is_empty(), "still holds it: {heard:?}");
    assert!(rig.reconnect().await.is_empty());
}

#[tokio::test]
async fn an_ask_answered_by_abandon_discards_and_the_token_stays_dead() {
    let mut rig = rig("abandon", &[("OSTRO_START_MS", "8000")]).await;
    let (mut task, pids, accepted) = rig.prepare(1, work(60_000), "sleep 312", 1).await;
    rig.link.ask_start().await;
    rig.link.say(EPOCH, to_agent::Message::Abandon(token(1))).await;
    assert!(all_dead(&pids, Duration::from_secs(3)).await, "the abandoned process lives");
    assert!(accepted.elapsed() < Duration::from_secs(5), "only the deadline discarded it");
    assert!(task.closed(WAIT).await);
    rig.link.during(Duration::from_millis(200)).await; // what it asked before
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    rig.link.say(EPOCH, assign(1, work(60_000))).await;
    let heard = rig.link.during(Duration::from_millis(500)).await;
    assert!(heard.is_empty(), "answered for an abandoned attempt: {heard:?}");
    assert!(rig.host.hear_within(Duration::from_millis(200)).await.is_none(), "prepared it again");
}

#[tokio::test]
async fn attempts_that_cannot_run_are_accepted_and_fail_on_start() {
    let mut rig = rig("cannot", &[]).await;
    let mut container = work(60_000);
    container.kind = proto::Kind::Container.into();
    container.entrypoint = r#"{"image": "registry.example/i@sha256:1", "command": ["run"]}"#.into();
    rig.link.say(EPOCH, assign(1, container)).await;
    assert_eq!(rig.link.accepted().await, token(1));
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let result = rig.link.result().await;
    assert_eq!(failure(&result), Some((false, false)), "cannot be run as declared: the task's");
    assert_eq!(
        reason(&result),
        "a task with an image of its own needs a container runtime, which this agent has not; leave `image` out to run \
         the command in the pool's image"
    );
    rig.link.say(EPOCH, to_agent::Message::Settled(token(1))).await;
    assert!(rig.host.hear_within(Duration::from_millis(100)).await.is_none(), "forked for an image of its own");

    // A kind of a newer server, which this agent does not know.
    let mut unknown = work(60_000);
    unknown.kind = proto::Kind::Unspecified.into();
    rig.link.say(EPOCH, assign(3, unknown)).await;
    assert_eq!(rig.link.accepted().await, token(3));
    rig.link.say(EPOCH, to_agent::Message::Start(token(3))).await;
    let mut result = rig.link.result().await;
    // The first result may have been sent again before its Settled arrived.
    while result.token == Some(token(1)) {
        result = rig.link.result().await;
    }
    assert_eq!((result.token, failure(&result)), (Some(token(3)), Some((false, false))));
    assert_eq!(reason(&result), "tasks of kind Unspecified are not run by this agent");
    rig.link.say(EPOCH, to_agent::Message::Settled(token(3))).await;

    let id = rig.fork(2, work(60_000)).await;
    let (root, pids) = spawn("sleep 321", 1, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    task.say(&json!({"broken": {"reason": "no module named module"}})).await;
    assert_eq!(rig.link.accepted().await, token(2));
    rig.link.say(EPOCH, to_agent::Message::Start(token(2))).await;
    let mut result = rig.link.result().await;
    // An earlier result may have been sent again before its Settled arrived.
    while result.token == Some(token(1)) || result.token == Some(token(3)) {
        result = rig.link.result().await;
    }
    assert!(living(&pids).is_empty(), "reported while its process lives");
    assert_eq!((result.token, failure(&result)), (Some(token(2)), Some((true, false))));
    assert_eq!(reason(&result), "no module named module");
}

/// A command in the pool's image is the runner's to run: it is forked, started and answered for as a Python task is.
#[tokio::test]
async fn a_command_task_in_the_pools_image_is_forked_started_and_answered_for_as_a_python_one() {
    let mut rig = rig("command", &[("OSTRO_COMMANDS", "square")]).await;
    let mut command = work(60_000);
    command.kind = proto::Kind::Container.into();
    command.entrypoint = r#"{"command": ["square", "--once"]}"#.into();
    rig.link.say(EPOCH, assign(1, command)).await;
    let fork = rig.host.hear().await;
    assert_eq!(fork["fork"]["entrypoint"], r#"{"command": ["square", "--once"]}"#);
    let id = fork["fork"]["id"].as_str().unwrap().to_owned();
    let (root, _) = spawn("sleep 323", 1, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    task.say(&json!({"ready": {}})).await;
    assert_eq!(rig.link.accepted().await, token(1));
    let start = rig.start(1, &mut task).await;
    assert_eq!(start["start"]["inputs"], json!([{"name": "a", "value": [1, 2]}]));
    assert_eq!(start["start"]["outputs"], json!([{"name": "return", "inline": true}]));
    task.say(&json!({"result": {"outputs": [{"name": "return", "value": 4}]}})).await;
    let result = rig.link.result().await;
    let Some(Outcome::Success(success)) = &result.outcome else { panic!("{result:?}") };
    let answered = proto::Data { name: "return".into(), value: Some(proto::data::Value::InlineJson("4".into())) };
    assert_eq!(success.outputs, [answered]);
}

/// Accepted, started and failed as the task's own, without retry; the runner host is asked for nothing.
async fn refused(rig: &mut Rig, run: i64, kind: proto::Kind, entrypoint: &str, expected: &str) {
    let mut command = work(60_000);
    command.kind = kind.into();
    command.entrypoint = entrypoint.into();
    rig.link.say(EPOCH, assign(run, command)).await;
    assert_eq!(rig.link.accepted().await, token(run), "{entrypoint}");
    rig.link.say(EPOCH, to_agent::Message::Start(token(run))).await;
    let mut result = rig.link.result().await;
    // An earlier result may have been sent again before its Settled arrived.
    while result.token != Some(token(run)) {
        result = rig.link.result().await;
    }
    assert_eq!((failure(&result), reason(&result)), (Some((false, false)), expected), "{entrypoint}");
    rig.link.say(EPOCH, to_agent::Message::Settled(token(run))).await;
}

fn unlisted(program: &str) -> String {
    format!(
        "this worker does not run the program `{program}`: its operator lists the programs a task may run in \
         OSTRO_COMMANDS"
    )
}

/// A worker runs the programs its operator listed, each in the very spelling listed, and no other; and a command only
/// where its entrypoint says that it runs in the pool's image. The runner goes by the entrypoint alone, so a Python task
/// has none that could be taken for a command, listed or not.
#[tokio::test]
async fn a_command_that_the_operator_did_not_list_is_refused_before_anything_is_forked() {
    use proto::Kind::{Container, Python};
    let mut rig = rig("unlisted", &[("OSTRO_COMMANDS", "square  /opt/jobs/nightly")]).await;
    let log = std::fs::read_to_string(rig.directory.join("agent.log")).unwrap();
    assert!(log.contains("a command task may run: square /opt/jobs/nightly"), "{log}");
    let older = "this task was compiled by an older SDK, which did not say where a command runs: compile and publish \
                 its flow again";
    let unwritten = "this task's entrypoint is not one that the compiler writes";
    let cases = [
        (Container, r#"{"command": ["sh", "-c", "true"]}"#, unlisted("sh")),
        (Container, r#"{"command": ["./square"]}"#, unlisted("./square")),
        (Container, r#"{"command": ["../square"]}"#, unlisted("../square")),
        (Container, r#"{"command": ["/usr/bin/square"]}"#, unlisted("/usr/bin/square")),
        (Container, r#"{"command": ["square "]}"#, unlisted("square ")),
        (Container, r#"{"command": ["SQUARE"]}"#, unlisted("SQUARE")),
        (Container, r#"{"command": ["nightly"]}"#, unlisted("nightly")),
        (Container, r#"{"command": [""]}"#, unlisted("")),
        // A `python` task with what the runner, this one or the one before, takes for a command.
        (Python, r#"{"command": ["sh", "-c", "true"]}"#, unwritten.into()),
        (Python, r#"{"command": ["square"]}"#, unwritten.into()),
        (Python, r#"["sh", "-c", "true"]"#, unwritten.into()),
        (Python, r#"{"#, unwritten.into()),
        (Container, r#"["square"]"#, older.into()),
        (Container, "module:function", unwritten.into()),
        (Container, r#" {"command": ["square"]}"#, unwritten.into()),
        (Container, r#"{"image": null, "command": ["square"]}"#, unwritten.into()),
        (Container, r#"{"image": 1, "command": ["square"]}"#, unwritten.into()),
        (Container, r#"{"image": "registry.example/i@sha256:1", "command": []}"#, unwritten.into()),
        (Container, r#"{"command": []}"#, unwritten.into()),
        (Container, r#"{"command": "square"}"#, unwritten.into()),
        (Container, r#"{"command": ["square", 1]}"#, unwritten.into()),
        (Container, r#"{"command": ["square"], "shell": true}"#, unwritten.into()),
        // Two parsers may differ in which of two they take.
        (Container, r#"{"command": ["square"], "command": ["sh"]}"#, unwritten.into()),
        (Container, r#"{"command": ["sh"], "command": ["square"]}"#, unwritten.into()),
    ];
    for (run, (kind, entrypoint, expected)) in (1..).zip(&cases) {
        refused(&mut rig, run, *kind, entrypoint, expected).await;
    }
    // The name is the flow's and may be nearly as long as a flow: at most 200 bytes of it are told, whole characters.
    let long = json!({"command": [format!("a{}", "é".repeat(150))]}).to_string();
    refused(&mut rig, 99, Container, &long, &unlisted(&format!("a{}", "é".repeat(99)))).await;
    assert!(rig.host.hear_within(Duration::from_millis(200)).await.is_none(), "forked a refused command");

    for (run, program) in (100..).zip(["square", "/opt/jobs/nightly"]) {
        let mut command = work(60_000);
        command.kind = Container.into();
        command.entrypoint = json!({"command": [program, "--once"]}).to_string();
        rig.link.say(EPOCH, assign(run, command.clone())).await;
        assert_eq!(rig.host.hear().await["fork"]["entrypoint"], command.entrypoint);
    }
}

#[tokio::test]
async fn an_agent_that_lists_no_program_runs_no_command() {
    for (name, env) in [("nolist", &[] as &[_]), ("emptylist", &[("OSTRO_COMMANDS", " ")])] {
        let mut rig = rig(name, env).await;
        let log = std::fs::read_to_string(rig.directory.join("agent.log")).unwrap();
        assert!(log.contains("no command task runs here"), "{log}");
        let command = r#"{"command": ["square"]}"#;
        refused(&mut rig, 1, proto::Kind::Container, command, &unlisted("square")).await;
        assert!(rig.host.hear_within(Duration::from_millis(100)).await.is_none(), "forked without a list");
    }
}

/// Params that are not JSON, or an input without a value, are the task's own: it fails without retry and without
/// a process.
#[tokio::test]
async fn an_attempt_whose_params_or_inputs_cannot_be_given_fails_as_the_tasks_own_on_start() {
    let mut rig = rig("badwork", &[]).await;
    let mut params = work(60_000);
    params.params_json = "{".into();
    let mut input = work(60_000);
    input.inputs[0].value = None;
    for (run, work, said) in [(1, params, "params: "), (2, input, "input a has no value")] {
        rig.link.say(EPOCH, assign(run, work)).await;
        assert_eq!(rig.link.accepted().await, token(run));
        rig.link.say(EPOCH, to_agent::Message::Start(token(run))).await;
        let mut result = rig.link.result().await;
        // The first result may have been sent again before its Settled arrived.
        while result.token != Some(token(run)) {
            result = rig.link.result().await;
        }
        assert_eq!(failure(&result), Some((false, false)), "cannot be given its data: the task's");
        assert!(reason(&result).starts_with(said), "reason {:?}", reason(&result));
        rig.link.say(EPOCH, to_agent::Message::Settled(token(run))).await;
    }
    assert!(rig.host.hear_within(Duration::from_millis(100)).await.is_none(), "forked for unusable work");
}

/// Code of the flow runs while an attempt is prepared. A process that ends before it is ready is the task's failure:
/// the attempt is accepted and fails on `Start`, with retry, so it is not assigned again for free.
#[tokio::test]
async fn an_attempt_whose_process_ends_while_it_is_prepared_fails_as_the_tasks_own_on_start() {
    let mut rig = rig("endsprepared", &[]).await;
    let id = rig.fork(1, work(60_000)).await;
    let (root, pids) = spawn("sleep 324", 1, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    drop(task);
    // The close may come before the host's pid is identified as its own child or after: a refusal before waits,
    // unaccepted, for that lookup, so what is left of its process is ended either way.
    assert_eq!(rig.link.accepted().await, token(1));
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let result = rig.link.result().await;
    assert_eq!(living(&pids), Vec::<u32>::new(), "reported while its process lives");
    assert_eq!(failure(&result), Some((true, false)), "an end while prepared is the task's doing");
    assert_eq!(reason(&result), "its process ended while it was prepared: its connection closed");
}

/// The same after `Accepted`: the attempt is not dropped, and `Start` gets the failure, only once all its processes
/// are gone. They ignore the soft signal, so a report sent before their kill would find them alive, and would come
/// sooner than the kill-after.
#[tokio::test]
async fn an_accepted_attempt_whose_process_ends_before_start_fails_as_the_tasks_own_on_start() {
    let mut rig = rig("endsaccepted", &[]).await;
    let (task, pids, _) = rig.prepare(1, work(60_000), "trap '' TERM; sleep 325 & wait", 2).await;
    drop(task);
    // The agent hears the close before `Start`: otherwise the task would start and end as a running one.
    logged(&rig.directory, "it fails on Start").await;
    let started = Instant::now();
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let result = rig.link.result().await;
    assert_eq!(living(&pids), Vec::<u32>::new(), "reported before its processes were gone");
    assert!(started.elapsed() >= KILL_AFTER, "reported before its kill: {:?} after Start", started.elapsed());
    assert_eq!(failure(&result), Some((true, false)), "an end while prepared is the task's doing");
    assert_eq!(reason(&result), "its process ended while it was prepared: its connection closed");
}

/// An identified process that is not ready within the preparing deadline (an import that hangs, say): the attempt
/// is accepted and fails on `Start` as the task's own, once its processes, which ignore the soft signal, are gone.
#[tokio::test]
async fn an_attempt_not_ready_in_time_fails_as_the_tasks_own_on_start() {
    // The suite's own preparing deadline, 8 s: long enough for the process to be identified on a busy machine. The
    // process never says it is ready, so the deadline is what ends its preparation.
    let mut rig = rig("notready", &[]).await;
    let id = rig.fork(1, work(60_000)).await;
    let (root, pids) = spawn("trap '' TERM; sleep 326 & wait", 2, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    assert_eq!(rig.link.accepted().await, token(1));
    let started = Instant::now();
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let result = rig.link.result().await;
    assert_eq!(living(&pids), Vec::<u32>::new(), "reported before its processes were gone");
    assert!(started.elapsed() >= KILL_AFTER, "reported before its kill: {:?} after Start", started.elapsed());
    assert_eq!(failure(&result), Some((true, false)), "not ready in time is the task's doing");
    assert_eq!(reason(&result), "it was not ready in 8000 ms");
}

/// With no process of it identified by the preparing deadline (here the host never says it forked one, though a
/// process said hello), the agent can neither end nor confirm one: the attempt is dropped, as before, and not
/// charged to the task.
#[tokio::test]
async fn an_attempt_with_no_identified_process_at_its_deadline_is_dropped() {
    let mut rig = rig("unidentified", &[("OSTRO_ACCEPT_MS", "1500")]).await;
    let id = rig.fork(1, work(60_000)).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    task.say(&json!({"ready": {}})).await;
    let heard = rig.link.during(Duration::from_millis(3_000)).await;
    assert!(!heard.iter().any(|m| matches!(m, from_agent::Message::Accepted(_))), "accepted: {heard:?}");
    assert!(task.closed(WAIT).await, "its connection was kept past the deadline");
}

// Kills.

#[tokio::test]
async fn kill_ends_a_prepared_or_running_attempt_and_reports_a_failure_without_retry() {
    let mut rig = rig("kill", &[]).await;
    let (_prepared, first, _) = rig.prepare(1, work(60_000), "sleep 313", 1).await;
    rig.link.say(EPOCH, to_agent::Message::Kill(token(1))).await;
    let result = rig.link.result().await;
    assert!(living(&first).is_empty(), "reported before its process was gone");
    assert_eq!((result.token, failure(&result)), (Some(token(1)), Some((false, false))));
    rig.link.say(EPOCH, to_agent::Message::Settled(token(1))).await;

    let (mut running, second, _) = rig.prepare(2, work(60_000), FAMILY, 4).await;
    rig.start(2, &mut running).await;
    rig.link.say(EPOCH, to_agent::Message::Kill(token(2))).await;
    let mut result = rig.link.result().await;
    // The first result may have been sent again before its Settled arrived.
    while result.token == Some(token(1)) {
        result = rig.link.result().await;
    }
    assert_eq!(living(&second), Vec::<u32>::new(), "reported while these live");
    assert_eq!((result.token, failure(&result)), (Some(token(2)), Some((false, false))));
}

#[tokio::test]
async fn a_kill_for_an_attempt_it_does_not_hold_keeps_a_late_assignment_from_starting() {
    let mut rig = rig("unknown", &[]).await;
    rig.link.say(EPOCH, to_agent::Message::Kill(token(9))).await;
    rig.link.say(EPOCH, assign(9, work(60_000))).await;
    assert!(rig.host.hear_within(Duration::from_millis(500)).await.is_none(), "prepared a dead attempt");
    let heard = rig.link.during(Duration::from_millis(300)).await;
    assert!(heard.is_empty(), "{heard:?}");
}

#[tokio::test]
async fn a_task_that_runs_out_of_time_is_killed_and_reported_failed() {
    let mut rig = rig("timeout", &[]).await;
    let mut slow = work(60_000);
    // It counts from `Start`, before the record is written: a write that takes longer than all of it leaves the task
    // unstarted, which is another test's case. With other tests at the disk a write takes over half a second at times.
    let limit = Duration::from_secs(2);
    slow.timeout_ms = Some(limit.as_millis() as i64);
    let (mut task, pids, _) = rig.prepare(1, slow, "trap '' TERM; sleep 316 & wait", 2).await;
    let started = Instant::now();
    rig.start(1, &mut task).await;
    let result = rig.link.result().await;
    assert_eq!(living(&pids), Vec::<u32>::new(), "reported while these live");
    assert_eq!(failure(&result), Some((true, false)), "its timeout is the task's");
    assert_eq!(reason(&result), "it ran out of time: 2000 ms");
    assert!(started.elapsed() >= limit + KILL_AFTER, "the soft signal got no grace: {:?}", started.elapsed());
}

#[tokio::test]
async fn a_task_that_ends_without_a_result_is_reported_failed() {
    let mut rig = rig("noresult", &[]).await;
    let (mut task, pids, _) = rig.prepare(1, work(60_000), "sleep 317", 1).await;
    rig.start(1, &mut task).await;
    drop(task);
    let result = rig.link.result().await;
    assert!(living(&pids).is_empty());
    assert_eq!(failure(&result), Some((true, false)), "an exit while the runner host is there is the task's doing");
    assert_eq!(reason(&result), "the task ended without a result: its connection closed");
}

/// A task can end its own runner host, so the host's loss does not make the task's end the platform's.
#[tokio::test]
async fn a_task_that_ends_without_a_result_after_its_runner_host_was_lost_is_still_the_tasks_failure() {
    let mut rig = rig("hostlost", &[]).await;
    let (mut task, pids, _) = rig.prepare(1, work(60_000), "sleep 345", 1).await;
    rig.start(1, &mut task).await;
    // The host's connection closes; the rig keeps one that never says `host`.
    let silent = Line::connect(&rig.agent.socket()).await;
    drop(std::mem::replace(&mut rig.host, silent));
    sleep(Duration::from_millis(300)).await;
    drop(task);
    let result = rig.link.result().await;
    assert!(living(&pids).is_empty());
    assert_eq!(failure(&result), Some((true, false)), "an exit after the runner host was lost is the task's doing");
    assert_eq!(reason(&result), "the task ended without a result: its connection closed, and the runner host was lost");
}

/// A measurement, not a check: how long the agent takes to end many attempts at once, each a process tree whose
/// processes ignore the soft signal, so that every one needs the kill. Runs only with `KILL_ATTEMPTS` set; also
/// `KILL_CHILDREN` (children per attempt, default 2), `KILL_BYSTANDERS` (unrelated sleeping processes that grow the
/// process table, default 0) and `KILL_AFTER_MS` (the grace, default the suite's).
///
/// The attempts are started as usual, then ended by a `Kill` each, all sent at once: the agent ends each through the
/// same `die` and `end` as when its lease runs out (leases count from each `Accepted`, so here they would not all end
/// at one instant). An attempt's time runs from the first `Kill` to its result, which the agent sends once all of
/// its processes are confirmed gone and the result is written to its spool. Table reads are not counted: they happen
/// inside the agent's binary.
#[tokio::test]
async fn measure_ending_many_attempts_at_once() {
    let setting = |name: &str, default: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default);
    let attempts = setting("KILL_ATTEMPTS", 0);
    if attempts == 0 {
        eprintln!("SKIPPED: KILL_ATTEMPTS is not set");
        return;
    }
    let (children, bystanders) = (setting("KILL_CHILDREN", 2), setting("KILL_BYSTANDERS", 0));
    let grace = Duration::from_millis(setting("KILL_AFTER_MS", KILL_AFTER.as_millis() as u64));
    let (capacity, grace_ms) = (attempts.to_string(), grace.as_millis().to_string());
    let env = [("OSTRO_CAPACITY", capacity.as_str()), ("OSTRO_KILL_AFTER_MS", grace_ms.as_str())];
    let mut rig = rig("killmany", &env).await;
    let mut bystanding: Vec<Child> =
        (0..bystanders).map(|_| Command::new("sleep").arg("900").stdin(Stdio::null()).spawn().unwrap()).collect();
    let script = format!("trap '' TERM; {}wait", "sleep 900 & ".repeat(children as usize));
    let runs: Vec<i64> = (1..=attempts as i64).collect();
    let mut tasks = Vec::new();
    for &run in &runs {
        let (mut task, _, _) = rig.prepare(run, work(600_000), &script, 1 + children as usize).await;
        rig.start(run, &mut task).await;
        // Kept: a connection that closes ends its attempt.
        tasks.push(task);
    }
    let processes = rig.pids.0.clone();
    let on_the_machine = Command::new("ps").args(["-A", "-o", "pid="]).output().unwrap().stdout;
    let on_the_machine = String::from_utf8(on_the_machine).unwrap().lines().count();

    let started = Instant::now();
    for &run in &runs {
        rig.link.say(EPOCH, to_agent::Message::Kill(token(run))).await;
    }
    // Results are sent again until settled: the first of each counts.
    let mut took: HashMap<i64, Duration> = HashMap::new();
    let deadline = started + Duration::from_secs(600);
    while took.len() < runs.len() {
        let message = tokio::time::timeout_at(deadline, rig.link.from.message()).await;
        let message = message.expect("not every attempt ended within 600 s").unwrap().expect("the stream ended");
        if let Some(from_agent::Message::Result(result)) = message.message {
            took.entry(result.token.unwrap().run).or_insert_with(|| started.elapsed());
        }
    }
    let all = started.elapsed();
    let mut took: Vec<Duration> = took.into_values().collect();
    took.sort();
    let at = |share: f64| took[((share * took.len() as f64).ceil() as usize).clamp(1, took.len()) - 1].as_millis();
    for child in &mut bystanding {
        drop(child.kill());
        drop(child.wait());
    }
    println!(
        "{attempts} attempts of {} processes ({} in all), {bystanders} bystanders, {on_the_machine} processes on the \
         machine, grace {} ms",
        1 + children,
        processes.len(),
        grace.as_millis()
    );
    println!(
        "from the Kills to each result, ms: min {}, p50 {}, p95 {}, max {}; all ended in {} ms",
        at(0.0),
        at(0.5),
        at(0.95),
        at(1.0),
        all.as_millis()
    );
    println!("table reads: not counted");
    assert!(all_dead(&processes, WAIT).await, "outlived their end: {:?}", living(&processes));
}

// Leases.

/// The lease runs from when the acknowledged renewal was sent, and only a current epoch's acknowledgement counts.
#[tokio::test]
async fn inv6_the_lease_is_extended_only_by_a_current_renewal_and_counted_from_its_sending() {
    // An 8 s lease keeps the right answer and the wrong ones seconds apart, so a slow machine cannot blur them.
    let lease = Duration::from_secs(8);
    let mut rig = rig("lease", &[]).await;
    let (mut task, pids, accepted) = rig.prepare(1, work(8_000), "sleep 314", 1).await;
    rig.start(1, &mut task).await;
    let first = rig.link.renew().await;
    let first_sent = accepted.elapsed();
    assert!(first_sent >= lease / 4 - Duration::from_millis(50), "renewed before a quarter lease: {first_sent:?}");
    // Unanswered renewals are repeated. The first one is answered late, a later one by a deposed leader.
    let mut last = first;
    while accepted.elapsed() < lease * 4 / 5 {
        last = rig.link.renew().await;
    }
    assert!(last.seq > first.seq + 3, "unanswered renewals were not repeated");
    let answered = Instant::now();
    rig.link.say(EPOCH - 1, renewed(&last, 8_000)).await;
    rig.link.say(EPOCH, renewed(&first, 8_000)).await;
    // The lease ends 8 s after the first renewal was sent: 10 s after `Accepted`, 3.6 s after the answers. Never
    // extended, it would end 8 s after `Accepted`; credited from the answer's arrival, or from the deposed leader's
    // answer to a renewal sent moments before, about 8 s after the answers.
    assert!(all_dead(&pids, WAIT).await, "the task outlived its lease");
    let died = accepted.elapsed();
    assert!(died > lease + lease / 8, "killed before its lease ended: {died:?}");
    let after_answers = answered.elapsed();
    assert!(after_answers < lease * 3 / 4, "credited from the wrong renewal or epoch: {after_answers:?}");
    // A lease self-kill reports nothing, and the attempt is gone once its processes are.
    let deadline = Instant::now() + WAIT;
    loop {
        let heard = rig.link.during(Duration::from_millis(300)).await;
        assert_eq!(results(&heard), 0, "a lease self-kill reports nothing: {heard:?}");
        if rig.reconnect().await.is_empty() {
            break;
        }
        assert!(Instant::now() < deadline, "the attempt stayed after its processes were gone");
    }
}

#[tokio::test]
async fn inv6_a_task_whose_lease_ran_out_is_killed_with_everything_it_started() {
    // The lease is long next to what ending four processes takes on a loaded machine.
    let lease = Duration::from_secs(8);
    let mut rig = rig("selfkill", &[]).await;
    let (mut task, pids, accepted) = rig.prepare(1, work(8_000), FAMILY, 4).await;
    rig.start(1, &mut task).await;
    assert!(all_dead(&pids, WAIT + lease).await, "outlived the lease: {:?}", living(&pids));
    assert!(accepted.elapsed() >= lease - Duration::from_millis(100), "killed early: {:?}", accepted.elapsed());
    // The lease, and what ending four processes may take on a loaded machine: a kill a lease late fails this.
    assert!(accepted.elapsed() < lease + KILL_ALLOWANCE, "killed late: {:?}", accepted.elapsed());
}

/// Renewing every quarter lease, a task survives an outage up to three quarters of its lease less the retry: here
/// 5.9 s of an 8 s lease. The cut lasts 3 s.
#[tokio::test]
async fn inv10_a_running_task_survives_an_outage_shorter_than_three_quarters_of_its_lease_less_a_retry() {
    let mut rig = rig("outage", &[]).await;
    let (mut task, pids, _) = rig.prepare(1, work(8_000), "sleep 315", 1).await;
    rig.start(1, &mut task).await;
    let renew = rig.link.renew().await;
    rig.link.say(EPOCH, renewed(&renew, 8_000)).await;
    // The worst moment: the network fails just as the next renewal goes out, so the lease holds only from the
    // previous one, a quarter lease earlier, and ends 6 s after the cut.
    rig.link.renew().await;
    rig.leader.open.send_replace(false);
    rig.link.cut();
    let cut = Instant::now();
    sleep(Duration::from_secs(3)).await;
    rig.leader.open.send_replace(true);
    rig.link = rig.leader.link().await;
    assert_eq!(phases(&rig.link.up), [(1, proto::Phase::Running)]);
    let renew = rig.link.renew().await;
    rig.link.say(EPOCH, renewed(&renew, 8_000)).await;
    // A second past where the lease held before the outage would have ended.
    sleep(Duration::from_secs(7).saturating_sub(cut.elapsed())).await;
    assert_eq!(living(&pids), pids, "the task did not survive the outage");
}

// Results.

#[tokio::test]
async fn a_result_is_sent_until_settled_after_a_kill_and_across_a_restart() {
    let mut rig = rig("resend", &[]).await;
    let (mut task, pids, _) = rig.prepare(1, work(60_000), FAMILY, 4).await;
    rig.start(1, &mut task).await;
    task.say(&json!({"result": {"outputs": [{"name": "x", "value": {"a": 1}}]}})).await;
    let result = rig.link.result().await;
    assert_eq!(living(&pids), Vec::<u32>::new(), "reported while the task's processes live");
    let value = Some(proto::data::Value::InlineJson(r#"{"a":1}"#.into()));
    let outputs = vec![proto::Data { name: "x".into(), value }];
    let expected = proto::Result { token: Some(token(1)), outcome: Some(Outcome::Success(proto::Success { outputs })) };
    assert_eq!(result, expected);
    assert!(results(&rig.link.during(Duration::from_millis(700)).await) >= 2, "not sent again");
    rig.link.say(EPOCH, to_agent::Message::Kill(token(1))).await;
    assert!(results(&rig.link.during(Duration::from_millis(700)).await) >= 2, "not sent again after a kill");

    rig.restart();
    rig.link = rig.leader.link().await;
    assert_eq!(phases(&rig.link.up), [(1, proto::Phase::Finished)]);
    assert_eq!(rig.link.result().await, expected);
    rig.link.say(EPOCH, to_agent::Message::Settled(token(1))).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(results(&rig.link.during(Duration::from_millis(700)).await), 0, "sent after it was settled");
}

#[tokio::test]
async fn up_lists_each_attempt_in_the_phase_of_what_was_said_about_it() {
    let mut rig = rig("phases", &[]).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 318", 1).await;
    assert_eq!(rig.reconnect().await, [(1, proto::Phase::Prepared)]);
    assert_eq!(rig.link.ask_start().await, token(1));
    rig.start(1, &mut task).await;
    assert_eq!(rig.reconnect().await, [(1, proto::Phase::Running)]);
    let renew = rig.link.next().await;
    assert!(matches!(renew, from_agent::Message::Renew(_)), "no renewal at once after reconnecting: {renew:?}");
    task.say(&json!({"failure": {"retry": false, "reason": "it had to"}})).await;
    let result = rig.link.result().await;
    assert_eq!((failure(&result), reason(&result)), (Some((false, false)), "it had to"));
    assert_eq!(rig.reconnect().await, [(1, proto::Phase::Finished)]);
    rig.link.say(EPOCH, to_agent::Message::Settled(token(1))).await;
    sleep(Duration::from_millis(200)).await;
    assert!(rig.reconnect().await.is_empty());
}

#[tokio::test]
async fn messages_of_an_older_epoch_are_dropped_also_after_a_restart() {
    let mut rig = rig("epoch", &[]).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 319", 1).await;
    rig.link.say(EPOCH - 1, to_agent::Message::Start(token(1))).await;
    assert!(task.hear_within(Duration::from_millis(400)).await.is_none(), "started by a deposed leader");
    rig.link.say(EPOCH + 1, to_agent::Message::Start(token(1))).await;
    assert!(task.hear().await.get("start").is_some());
    rig.restart();
    rig.link = rig.leader.link().await;
    rig.host = host(&rig.agent).await;
    rig.link.say(EPOCH, assign(2, work(60_000))).await;
    assert!(rig.host.hear_within(Duration::from_millis(500)).await.is_none(), "obeyed an epoch older than one it saw");
}

// The agent and its processes.

#[tokio::test]
async fn inv6_a_restarted_agent_ends_what_it_ran_before_it_reports_it_failed() {
    let mut rig = rig("restart", &[]).await;
    let (mut task, pids, _) = rig.prepare(1, work(60_000), FAMILY, 4).await;
    rig.start(1, &mut task).await;
    rig.agent.crash();
    assert_eq!(living(&pids), pids, "the test needs the task alive after the agent died");
    rig.restart();
    rig.link = rig.leader.link().await;
    assert_eq!(living(&pids), Vec::<u32>::new(), "the restarted agent spoke while these live");
    assert_eq!(phases(&rig.link.up), [(1, proto::Phase::Finished)]);
    let result = rig.link.result().await;
    assert_eq!(failure(&result), Some((true, true)), "a restart under it is not the task's doing");
    assert_eq!(reason(&result), "its agent ended while it ran");
}

#[tokio::test]
async fn sigterm_leaves_no_task_process() {
    let mut rig = rig("sigterm", &[]).await;
    let (mut task, mut pids, _) = rig.prepare(1, work(60_000), FAMILY, 4).await;
    rig.start(1, &mut task).await;
    // Its connection is kept: a prepared attempt whose connection closes is ended.
    let (_prepared_task, prepared, _) = rig.prepare(2, work(60_000), "sleep 323", 1).await;
    pids.extend(prepared);
    assert_eq!(living(&pids), pids);
    let status = rig.agent.terminate();
    assert!(status.success(), "{status}");
    assert_eq!(living(&pids), Vec::<u32>::new(), "outlived the agent");
}

/// A result the agent has, for a task whose processes are still being ended, is not lost to SIGTERM.
#[tokio::test]
async fn sigterm_keeps_a_result_whose_processes_were_still_ending() {
    let mut rig = rig("sigtermresult", &[("OSTRO_KILL_AFTER_MS", "2000")]).await;
    let signalled = rig.directory.join("signalled");
    let script = format!("trap 'touch {}' TERM; while :; do sleep 0.05; done", signalled.display());
    let (mut task, pids, _) = rig.prepare(1, work(60_000), &script, 1).await;
    rig.start(1, &mut task).await;
    task.say(&json!({"result": {"outputs": [{"name": "x", "value": 1}]}})).await;
    let deadline = Instant::now() + WAIT;
    while !signalled.exists() {
        assert!(Instant::now() < deadline, "the agent did not start ending the task");
        sleep(Duration::from_millis(20)).await;
    }
    let status = rig.agent.terminate();
    assert!(status.success(), "{status}");
    assert_eq!(living(&pids), Vec::<u32>::new(), "outlived the agent");
    rig.restart();
    rig.link = rig.leader.link().await;
    assert_eq!(phases(&rig.link.up), [(1, proto::Phase::Finished)]);
    let result = rig.link.result().await;
    assert!(matches!(result.outcome, Some(Outcome::Success(_))), "the result was lost: {result:?}");
}

#[tokio::test]
async fn sigterm_ends_the_runner_host_and_what_it_started() {
    let directory = directory("sigtermhost");
    let leader = Leader::start().await;
    let started = directory.join("runner-pid");
    let command = format!("echo $$ > {}; sleep 322 & wait", started.display());
    let mut agent = Agent::start(&directory, &[&leader.address], &[], &["sh", "-c", &command]);
    let runner = runner_tree(&started).await;
    let _pids = Pids(runner.clone());
    let status = agent.terminate();
    assert!(status.success(), "{status}");
    assert_eq!(living(&runner), Vec::<u32>::new(), "outlived the agent");
    drop(std::fs::remove_dir_all(directory));
}

#[tokio::test]
async fn the_runner_host_is_started_again_when_it_ends() {
    let directory = directory("rehost");
    let leader = Leader::start().await;
    let file = directory.join("starts");
    let command = format!("echo \"$OSTRO_RUNNER_SOCKET\" >> {}", file.display());
    let agent = Agent::start(&directory, &[&leader.address], &[], &["sh", "-c", &command]);
    let deadline = Instant::now() + WAIT;
    let starts = loop {
        let starts = std::fs::read_to_string(&file).unwrap_or_default();
        if starts.lines().count() >= 3 {
            break starts;
        }
        assert!(Instant::now() < deadline, "started {} times", starts.lines().count());
        sleep(Duration::from_millis(50)).await;
    };
    assert!(starts.lines().all(|line| Path::new(line) == agent.socket()), "{starts}");
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

// Connecting.

#[tokio::test]
async fn a_standby_sends_the_agent_to_the_leader() {
    let directory = directory("standby");
    let mut leader = Leader::start().await;
    let standby = Leader::start().await;
    *standby.refuse.lock().unwrap() = Some(ostro_proto::standby_of(&leader.address));
    let agent = Agent::start(&directory, &[&standby.address], &[], &[]);
    assert_eq!(leader.link().await.up.agent, "a1");
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

/// The server would refuse every `Up` of such an agent, for ever.
#[tokio::test]
async fn a_configuration_the_server_would_refuse_is_refused_at_start() {
    // A zero character cannot come through the environment at all.
    let long = "p".repeat(251);
    let refused = [
        ("OSTRO_CAPACITY", "1001"),
        ("OSTRO_AGENT", ""),
        ("OSTRO_POOL", long.as_str()),
        ("OSTRO_COMMANDS", "job ./here"),
    ];
    for (number, (variable, value)) in refused.into_iter().enumerate() {
        let directory = directory(&format!("refused{number}"));
        let mut agent = Agent::start(&directory, &["http://127.0.0.1:1"], &[(variable, value)], &[]);
        let status = agent.ended(&format!("{variable}, which the server refuses"));
        assert!(!status.success());
        let log = std::fs::read_to_string(directory.join("agent.log")).unwrap();
        assert!(log.contains(variable), "{log}");
        drop(std::fs::remove_dir_all(directory));
    }
}

/// Gives the directories their mode back, also when an assertion fails, so that they can be removed.
struct Writable(Vec<PathBuf>);

impl Drop for Writable {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        for directory in &self.0 {
            drop(std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)));
        }
    }
}

/// A disk that refuses writes: the start's record fails, the agent tells the leader it has no room and ignores an
/// assignment meanwhile; once the disk takes writes again, the write it tries by itself succeeds and it tells its
/// capacity again.
#[tokio::test]
async fn an_agent_whose_disk_refuses_writes_has_no_room_until_a_write_succeeds() {
    use std::os::unix::fs::PermissionsExt;
    let mut rig = rig("fulldisk", &[]).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 331", 1).await;
    let spool = rig.directory.join("a");
    let writable = Writable(["running", "results", ""].iter().map(|inner| spool.join(inner)).collect());
    for directory in &writable.0 {
        std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o500)).unwrap();
    }
    if std::fs::write(spool.join("probe"), "").is_ok() {
        eprintln!("SKIPPED: a directory without write permission can still be written here (root?)");
        return;
    }
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    assert_eq!(rig.link.room().await, 0, "no room not told");
    let result = rig.link.result().await;
    assert_eq!(failure(&result), Some((true, true)), "{result:?}");
    assert!(task.hear_within(Duration::from_millis(100)).await.is_none_or(|line| line.is_none()), "started");
    rig.link.say(EPOCH, assign(2, work(60_000))).await;
    assert!(rig.host.hear_within(Duration::from_millis(500)).await.is_none(), "an assignment was taken");
    drop(writable);
    assert_eq!(rig.link.room().await, 16, "the capacity not told again");
    rig.link.say(EPOCH, assign(3, work(60_000))).await;
    assert!(rig.host.hear().await.get("fork").is_some(), "no assignment taken once the disk took writes");
}

// Who may say what on the runner socket.

#[tokio::test]
async fn a_broken_runner_line_does_not_kill_the_agent() {
    let mut rig = rig("broken", &[]).await;
    let long = vec![b'x'; 1024 * 1024 + 10];
    rig.host.raw(b"not json\n").await;
    // What a line that does not parse holds is not logged: it may be a secret.
    rig.host.raw(b"{\"hello\": \"not-for-the-log\"}\n").await;
    rig.host.raw(&long).await;
    rig.host.raw(b"\n").await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 320", 1).await;
    task.raw(b"{\"ready\": \n").await;
    task.raw(&long).await;
    task.raw(b"\n").await;
    rig.start(1, &mut task).await;
    task.say(&json!({"result": {"outputs": []}})).await;
    assert!(matches!(rig.link.result().await.outcome, Some(Outcome::Success(_))));
    let log = std::fs::read_to_string(rig.directory.join("agent.log")).unwrap();
    assert!(log.contains("does not parse"), "the test needs the line refused");
    assert!(!log.contains("not-for-the-log"), "a line that does not parse was logged");
}

#[tokio::test]
async fn another_connection_with_an_attempts_id_gets_nothing_and_does_not_disturb_it() {
    let mut rig = rig("hijack", &[]).await;
    let id = rig.fork(1, work(60_000)).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    // Connections are read independently: the task's hello must have been taken before the second one is sent.
    logged(&rig.directory, "a task process connected").await;
    let mut thief = Line::connect(&rig.agent.socket()).await;
    thief.say(&json!({"hello": {"id": id}})).await;
    assert!(thief.closed(WAIT).await, "a second hello with a used id was taken");
    let (root, _) = spawn("sleep 324", 1, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    task.say(&json!({"ready": {}})).await;
    assert_eq!(rig.link.accepted().await, token(1), "the attempt was disturbed");
    assert!(rig.start(1, &mut task).await.get("start").is_some());
}

#[tokio::test]
async fn a_guessed_id_is_refused_and_no_id_is_logged() {
    let mut rig = rig("guess", &[]).await;
    let id = rig.fork(1, work(60_000)).await;
    assert!(id.len() >= 32, "{id} has fewer than 128 bits");
    let mut guess = Line::connect(&rig.agent.socket()).await;
    let mut wrong = id.clone().into_bytes();
    wrong[0] = if wrong[0] == b'0' { b'1' } else { b'0' };
    guess.say(&json!({"hello": {"id": String::from_utf8(wrong).unwrap()}})).await;
    assert!(guess.closed(Duration::from_millis(500)).await, "a wrong id was taken");
    let (root, _) = spawn("sleep 328", 1, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    task.say(&json!({"ready": {}})).await;
    assert_eq!(rig.link.accepted().await, token(1), "the guess took the attempt's place");
    let log = std::fs::read_to_string(rig.directory.join("agent.log")).unwrap();
    assert!(!log.contains(&id), "the id was logged");
}

/// With no feature: its operator allowed none (see `an_agent_says_the_feature_only_where_its_operator_allowed_it`),
/// whatever its runner host can do.
#[tokio::test]
async fn an_agent_says_the_number_of_its_protocol_and_its_features_when_it_connects() {
    let mut rig = rig("hello", &[]).await;
    assert_eq!((rig.link.up.protocol, &rig.link.up.features), (2, &vec![]));
    rig.reconnect().await;
    assert_eq!((rig.link.up.protocol, &rig.link.up.features), (2, &vec![]), "not said to the next leader");
}

/// One refused does not take the place of one that fits. A host from before the number says none, which is 1.
#[tokio::test]
async fn a_host_is_taken_if_it_speaks_the_agents_runner_protocol_and_refused_in_words_if_not() {
    for (name, fits) in [("hostsaid", json!({"protocol": 1})), ("hostunsaid", json!({}))] {
        let directory = directory(name);
        let mut leader = Leader::start().await;
        let agent = Agent::start(&directory, &[&leader.address], &[], &[]);
        let mut link = leader.link().await;
        for (said, words) in [
            (json!({"protocol": 9}), "protocol 9 and this agent 1: the agent is the older one"),
            // For its number, though it says more than this agent knows: not as a line that does not parse.
            (json!({"protocol": 10, "x": [1]}), "protocol 10 and this agent 1: the agent is the older one"),
            (json!({"protocol": 0}), "protocol 0 and this agent 1: the ostro package is the older one"),
        ] {
            let mut refused = Line::connect(&agent.socket()).await;
            refused.say(&json!({"host": said})).await;
            assert!(refused.closed(WAIT).await, "{said} was taken, or left waiting");
            logged(&directory, words).await;
        }
        let mut host = Line::connect(&agent.socket()).await;
        host.say(&json!({"host": fits})).await;
        assert_ne!(link.room().await, 0, "{fits} was not taken");
        drop(agent);
        drop(std::fs::remove_dir_all(directory));
    }
}

#[tokio::test]
async fn a_second_host_is_refused() {
    let mut rig = rig("twohosts", &[]).await;
    // Connections are read independently: the first host must hold its role before the second speaks.
    rig.fork(1, work(60_000)).await;
    let mut second = host(&rig.agent).await;
    assert!(second.closed(WAIT).await, "a second host was taken");
    rig.link.say(EPOCH, assign(2, work(60_000))).await;
    assert!(rig.host.hear().await.get("fork").is_some(), "the first host lost its role");
}

#[tokio::test]
async fn a_host_that_is_not_the_process_the_agent_started_is_refused() {
    let directory = directory("nothost");
    let mut leader = Leader::start().await;
    let agent = Agent::start(&directory, &[&leader.address], &[], &["sleep", "326"]);
    let _link = leader.link().await;
    let mut impostor = host(&agent).await;
    assert!(impostor.closed(WAIT).await, "a host other than the started one was taken");
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

#[tokio::test]
async fn a_message_that_does_not_fit_its_sender_closes_the_connection() {
    let mut rig = rig("roles", &[]).await;
    let (mut task, pids, _) = rig.prepare(1, work(60_000), "sleep 327", 1).await;
    task.say(&json!({"forked": {"id": "x", "pid": 1}})).await;
    assert!(task.closed(WAIT).await, "a task process was let say forked");
    assert!(all_dead(&pids, WAIT).await, "the attempt of a task that broke the protocol was not ended");
    rig.host.say(&json!({"result": {"outputs": []}})).await;
    assert!(rig.host.closed(WAIT).await, "a host was let say result");
    let mut stranger = Line::connect(&rig.agent.socket()).await;
    stranger.say(&json!({"ready": {}})).await;
    assert!(stranger.closed(WAIT).await, "a connection that said nothing about itself was let say ready");
}

#[tokio::test]
async fn the_socket_is_for_the_agents_user_only() {
    use std::os::unix::fs::PermissionsExt;
    let rig = rig("modes", &[]).await;
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(rig.agent.socket().parent().unwrap()), 0o700);
    assert_eq!(mode(&rig.agent.socket()), 0o600);
}

// What the review of the first version found.

/// The agent stopped after it kept a result and before it dropped the attempt's record: the result stands, and is
/// not replaced by the failure a record alone would bring.
#[tokio::test]
async fn a_restart_keeps_a_result_it_held_next_to_the_attempts_record() {
    let directory = directory("heldrecord");
    let spool = directory.join("a");
    let name = "1_2_1_1001";
    let success = proto::Result { token: Some(token(1)), outcome: Some(Outcome::Success(proto::Success::default())) };
    std::fs::create_dir_all(spool.join("results")).unwrap();
    std::fs::create_dir_all(spool.join("running")).unwrap();
    std::fs::write(spool.join("results").join(name), success.encode_to_vec()).unwrap();
    let record = json!({"key": [1, 2, 1, 1001], "process": {"pid": 99_998, "started": "gone", "leads_group": false}});
    std::fs::write(spool.join("running").join(name), record.to_string()).unwrap();
    let mut leader = Leader::start().await;
    let agent = Agent::start(&directory, &[&leader.address], &[], &[]);
    let mut link = leader.link().await;
    assert_eq!(phases(&link.up), [(1, proto::Phase::Finished)]);
    assert_eq!(link.result().await, success, "the result was replaced");
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

/// No kill and no renewal needs the disk, so a write that hangs holds up none of them; a result goes out only once
/// its write is done, and a task starts only once its attempt is recorded.
#[tokio::test]
async fn a_hung_disk_holds_up_no_kill_and_no_renewal() {
    let mut rig = rig("hungdisk", &[]).await;
    let (mut first, first_pids, _) = rig.prepare(1, work(60_000), "sleep 332", 1).await;
    rig.start(1, &mut first).await;
    let (mut leased, leased_pids, _) = rig.prepare(2, work(4_000), "sleep 333", 1).await;
    rig.start(2, &mut leased).await;
    let mut slow = work(60_000);
    slow.timeout_ms = Some(1_500);
    let (mut timed, timed_pids, _) = rig.prepare(3, slow, "sleep 334", 1).await;
    // Two files block whoever writes them until somebody reads them: the third attempt's record, the next write,
    // and the first one's result, in case a write the test does not see comes first.
    let fifos = [rig.directory.join("a/running/3_2_1_1003.part"), rig.directory.join("a/results/1_2_1_1001.part")];
    for fifo in &fifos {
        assert!(Command::new("mkfifo").arg(fifo).status().unwrap().success());
    }
    rig.link.say(EPOCH, to_agent::Message::Start(token(3))).await;
    // Its timeout ends it unrecorded: by then its start was handled, and its record holds every later write.
    let mut heard = Vec::new();
    let deadline = Instant::now() + WAIT;
    while !living(&timed_pids).is_empty() {
        assert!(Instant::now() < deadline, "a timeout waited for the disk");
        for message in rig.link.during(Duration::from_millis(100)).await {
            if let from_agent::Message::Renew(renew) = &message {
                rig.link.say(EPOCH, renewed(renew, 4_000)).await;
            }
            heard.push(message);
        }
    }
    first.say(&json!({"result": {"outputs": []}})).await;
    // The second attempt's renewals go unanswered from here: its lease ends while the disk hangs.
    let mut hung = Vec::new();
    while !living(&leased_pids).is_empty() || !living(&first_pids).is_empty() {
        assert!(Instant::now() < deadline + WAIT, "a kill waited for the disk");
        hung.extend(rig.link.during(Duration::from_millis(100)).await);
    }
    let renewed_meanwhile =
        hung.iter().any(|m| matches!(m, from_agent::Message::Renew(r) if r.token == Some(token(2))));
    assert!(renewed_meanwhile, "no renewal went out while the disk hung");
    assert_eq!(results(&heard) + results(&hung), 0, "a result went out before it was written");
    let line = timeout(WAIT, timed.read.next_line()).await.expect("its connection stays open");
    assert!(!matches!(line, Ok(Some(_))), "a task started before its attempt was recorded: {line:?}");
    let readers = fifos.map(|fifo| std::thread::spawn(move || std::fs::read(fifo)));
    let mut results = HashMap::new();
    while results.len() < 2 {
        let result = rig.link.result().await;
        results.insert(result.token.unwrap().run, result.outcome.unwrap());
    }
    assert!(matches!(results[&1], Outcome::Success(_)), "{results:?}");
    assert!(
        matches!(results[&3], Outcome::Failure(proto::Failure { retry: true, infra: true, .. })),
        "the timeout's failure: {results:?}"
    );
    // Both were written: a join would hang the test, and its fake leader with it, if one never was.
    let deadline = Instant::now() + WAIT;
    while !readers.iter().all(std::thread::JoinHandle::is_finished) {
        assert!(Instant::now() < deadline, "a blocked write was never done");
        sleep(Duration::from_millis(20)).await;
    }
}

/// The timeout counts from `Start` and the task's code starts once its record is written. A write that takes longer than
/// all of it is the disk's doing: the platform's failure, since nothing of the task ran.
#[tokio::test]
async fn a_task_that_ran_out_of_time_before_its_record_was_written_is_the_platforms_failure() {
    let mut rig = rig("slowrecord", &[]).await;
    let mut slow = work(60_000);
    slow.timeout_ms = Some(500);
    let (mut task, pids, _) = rig.prepare(1, slow, "sleep 349", 1).await;
    let fifo = rig.directory.join("a/running/1_2_1_1001.part");
    assert!(Command::new("mkfifo").arg(&fifo).status().unwrap().success());
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    assert!(all_dead(&pids, WAIT).await, "the timeout did not end it");
    // The disk goes on: the record's write is done, and the result's behind it.
    let reader = std::thread::spawn(move || std::fs::read(fifo));
    let result = rig.link.result().await;
    assert!(reader.is_finished(), "a result was sent before the write ahead of it was done");
    assert_eq!(failure(&result), Some((true, true)), "charged to a task that never ran");
    assert_eq!(reason(&result), "its record was not written before it ran out of time: 500 ms");
    let line = timeout(WAIT, task.read.next_line()).await.expect("its connection is closed");
    assert!(!matches!(line, Ok(Some(_))), "a task started after its time ran out: {line:?}");
}

/// Until its record is written its code has not started: it is not renewed, and it ends as a prepared attempt does
/// when no start comes in the start window, with nothing to report. `Up` says it runs: it may start once the record
/// is written, so the core must not give out another attempt meanwhile.
#[tokio::test]
async fn an_attempt_whose_record_hangs_is_not_renewed_and_ends_in_the_start_window() {
    // A preparing deadline far beyond the window: taken for the window, it would keep the attempt past `WAIT`.
    // Preparing ends on `ready`, so the long deadline costs nothing.
    let mut rig = rig("unrecorded", &[("OSTRO_START_MS", "3000"), ("OSTRO_ACCEPT_MS", "30000")]).await;
    let (mut task, pids, accepted) = rig.prepare(1, work(60_000), "sleep 337", 1).await;
    let fifo = rig.directory.join("a/running/1_2_1_1001.part");
    assert!(Command::new("mkfifo").arg(&fifo).status().unwrap().success());
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    sleep(Duration::from_millis(500)).await;
    assert_eq!(rig.reconnect().await, [(1, proto::Phase::Running)]);
    let mut heard = Vec::new();
    while !living(&pids).is_empty() {
        assert!(accepted.elapsed() < WAIT, "an attempt that never started was kept");
        for message in rig.link.during(Duration::from_millis(100)).await {
            if let from_agent::Message::Renew(renew) = &message {
                rig.link.say(EPOCH, renewed(renew, 60_000)).await;
            }
            heard.push(message);
        }
    }
    assert!(accepted.elapsed() >= Duration::from_millis(2_900), "ended early: {:?}", accepted.elapsed());
    // Its own window, not the preparing deadline.
    let late = Duration::from_millis(3_000) + KILL_ALLOWANCE;
    assert!(accepted.elapsed() < late, "ended late: {:?}", accepted.elapsed());
    heard.extend(rig.link.during(Duration::from_millis(500)).await);
    let renewals = heard.iter().filter(|m| matches!(m, from_agent::Message::Renew(_))).count();
    assert_eq!(renewals, 0, "an attempt that never started was renewed");
    assert_eq!(results(&heard), 0, "a discarded attempt reported");
    let line = timeout(WAIT, task.read.next_line()).await.expect("its connection stays open");
    assert!(!matches!(line, Ok(Some(_))), "a task started before its attempt was recorded: {line:?}");
    let reader = std::thread::spawn(move || std::fs::read(fifo));
    let deadline = Instant::now() + WAIT;
    while !rig.reconnect().await.is_empty() {
        assert!(Instant::now() < deadline, "the discarded attempt stayed");
    }
    while !reader.is_finished() {
        assert!(Instant::now() < deadline, "its record was never written");
        sleep(Duration::from_millis(20)).await;
    }
}

/// Killed while its record is being written: the record that lands afterwards starts nothing, the kill is reported,
/// and once that is settled the disk holds nothing a restart would claim.
#[tokio::test]
async fn an_attempt_killed_while_its_record_is_written_never_starts_and_leaves_nothing() {
    let mut rig = rig("killpending", &[]).await;
    let (mut task, pids, _) = rig.prepare(1, work(60_000), "sleep 344", 1).await;
    let spool = rig.directory.join("a");
    let fifo = spool.join("running/1_2_1_1001.part");
    assert!(Command::new("mkfifo").arg(&fifo).status().unwrap().success());
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    sleep(Duration::from_millis(500)).await;
    rig.link.say(EPOCH, to_agent::Message::Kill(token(1))).await;
    assert!(all_dead(&pids, WAIT).await, "the kill did not end it");
    // The record's write completes after the kill (on Linux it is refused: a FIFO cannot be synced).
    let reader = std::thread::spawn(move || std::fs::read(fifo));
    let result = rig.link.result().await;
    assert!(reader.is_finished(), "a result was sent before the write ahead of it was done");
    assert_eq!((result.token, failure(&result)), (Some(token(1)), Some((false, false))));
    let line = timeout(WAIT, task.read.next_line()).await.expect("its connection is closed");
    assert!(!matches!(line, Ok(Some(_))), "user code started after the kill: {line:?}");
    rig.link.say(EPOCH, to_agent::Message::Settled(token(1))).await;
    // A `.part` is a write that never completed: the next agent removes it unread.
    let files = |name: &str| {
        let entries = std::fs::read_dir(spool.join(name)).unwrap();
        entries.filter(|entry| entry.as_ref().unwrap().path().extension().is_none()).count()
    };
    let deadline = Instant::now() + WAIT;
    while files("running") + files("results") > 0 {
        assert!(Instant::now() < deadline, "left on disk: {} records, {} results", files("running"), files("results"));
        sleep(Duration::from_millis(20)).await;
    }
    rig.restart();
    rig.link = rig.leader.link().await;
    assert_eq!(phases(&rig.link.up), [], "the next agent claims the killed attempt");
    assert_eq!(results(&rig.link.during(Duration::from_millis(500)).await), 0, "the next agent reports it");
}

/// SIGTERM ends the agent even if a write hangs; the next agent finds on disk only what was written.
#[tokio::test]
async fn sigterm_does_not_wait_for_a_hung_disk() {
    let mut rig = rig("hungstop", &[]).await;
    let mut slow = work(60_000);
    slow.timeout_ms = Some(500);
    let (_task, pids, _) = rig.prepare(1, slow, "sleep 338", 1).await;
    let fifo = rig.directory.join("a/running/1_2_1_1001.part");
    assert!(Command::new("mkfifo").arg(&fifo).status().unwrap().success());
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    // Ended by its timeout: its start, and so its record's write, came first.
    assert!(all_dead(&pids, WAIT).await, "the timeout did not end it");
    let status = rig.agent.terminate();
    assert!(status.success(), "{status}");
    rig.restart();
    rig.link = rig.leader.link().await;
    assert_eq!(phases(&rig.link.up), [], "the next agent claims what was never written");
}

/// The runner host names its child by pid; a pid that is not its child's (reused meanwhile) is not taken, and the
/// process that has it is left alone. Nor is a child the host said had exited while it was being looked up. Either
/// way the attempt's own process is gone, so it fails on `Start` as the task's.
#[tokio::test]
async fn only_the_hosts_own_child_that_has_not_exited_is_taken_for_an_attempt() {
    let mut rig = rig("notchild", &[]).await;
    let id = rig.fork(1, work(60_000)).await;
    let (_, family) = spawn("sleep 335 & wait", 2, &mut rig.pids).await;
    let grandchild = family[1];
    rig.host.say(&json!({"forked": {"id": id, "pid": grandchild}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.try_say(&json!({"hello": {"id": id}})).await;
    task.try_say(&json!({"ready": {}})).await;
    // Its own process is gone: the attempt fails on `Start` as the task's, without taking the other process.
    assert_eq!(rig.link.accepted().await, token(1));
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let result = rig.link.result().await;
    assert_eq!(failure(&result), Some((true, false)), "took another's process");
    assert_eq!(reason(&result), "its process was not found when looked up");
    assert!(alive(grandchild), "ended a process that is not the host's child");
    rig.link.say(EPOCH, to_agent::Message::Settled(token(1))).await;

    let id = rig.fork(2, work(60_000)).await;
    let (child, _) = spawn("sleep 336", 1, &mut rig.pids).await;
    let lines = format!(
        "{}\n{}\n",
        json!({"forked": {"id": id, "pid": child}}),
        json!({"exited": {"pid": child, "status": 0}})
    );
    rig.host.raw(lines.as_bytes()).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.try_say(&json!({"hello": {"id": id}})).await;
    task.try_say(&json!({"ready": {}})).await;
    assert_eq!(rig.link.accepted().await, token(2));
    rig.link.say(EPOCH, to_agent::Message::Start(token(2))).await;
    let mut result = rig.link.result().await;
    // The first result may have been sent again before its Settled arrived.
    while result.token != Some(token(2)) {
        result = rig.link.result().await;
    }
    assert_eq!(failure(&result), Some((true, false)), "took an exited child");
    assert_eq!(reason(&result), "its process ended while it was prepared: its process ended with 0");
}

/// A connection that has not said who it is and sends anything else is closed at that line, so such connections
/// cannot fill the places kept for tasks that are being prepared.
#[tokio::test]
async fn connections_that_send_junk_first_do_not_keep_a_task_out() {
    // Room for the capacity plus 8.
    let mut rig = rig("junk", &[("OSTRO_CAPACITY", "2")]).await;
    let mut junk = Vec::new();
    for line in [&b"x\n"[..], b"{\"result\": {\"outputs\": []}}\n"].iter().cycle().take(12) {
        let mut connection = Line::connect(&rig.agent.socket()).await;
        connection.raw(line).await;
        junk.push(connection);
    }
    for connection in &mut junk {
        assert!(connection.closed(Duration::from_secs(2)).await, "a connection that sent junk first was kept");
    }
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 339", 1).await;
    rig.start(1, &mut task).await;
}

/// A task process could open connections that never speak until the agent has no descriptor left to kill with.
#[tokio::test]
async fn connections_that_say_nothing_are_bounded_and_closed_in_time() {
    // Room for the capacity plus 8.
    let mut rig = rig("silent", &[("OSTRO_CAPACITY", "2")]).await;
    // Until the agent has read the host's first line, the host is one of the connections that said nothing: a fork
    // reaches it only once it has been taken.
    rig.link.say(EPOCH, assign(1, work(60_000))).await;
    assert!(rig.host.hear().await.get("fork").is_some());
    let opened = Instant::now();
    let mut silent = Vec::new();
    for _ in 0..10 {
        silent.push(Line::connect(&rig.agent.socket()).await);
    }
    let mut one_more = Line::connect(&rig.agent.socket()).await;
    assert!(one_more.closed(Duration::from_millis(1_000)).await, "a connection beyond the bound was kept");
    // A connection has 10 s to say who it is.
    assert!(silent[0].closed(WAIT + WAIT).await, "a connection that says nothing was kept");
    assert!(opened.elapsed() >= Duration::from_millis(9_900), "closed before its time: {:?}", opened.elapsed());
    // The host, which spoke, is still the host.
    rig.link.say(EPOCH, assign(2, work(60_000))).await;
    assert!(rig.host.hear().await.get("fork").is_some());
}

// Values by reference.

/// [`fetch`], with what it printed as text: the status, then the headers (with `-D -`) and the body.
fn curl(args: &[&str]) -> (u16, String) {
    let (status, printed) = fetch(args);
    (status, String::from_utf8(printed).unwrap())
}

/// A versioned bucket of the test's own, and the agent's settings for it.
fn storage_env(store: &(String, String, String), name: &str) -> (String, Vec<(&'static str, String)>) {
    let bucket = bucket(store, name, true);
    let env = settings_of(store, &store.0, &bucket);
    (bucket, env)
}

/// The agent's settings for `bucket`, asked at `endpoint`.
fn settings_of(store: &(String, String, String), endpoint: &str, bucket: &str) -> Vec<(&'static str, String)> {
    vec![
        ("OSTRO_S3_ENDPOINT", endpoint.to_owned()),
        ("OSTRO_S3_BUCKET", bucket.to_owned()),
        ("OSTRO_S3_REGION", "us-east-1".to_owned()),
        ("OSTRO_S3_KEY", store.1.clone()),
        ("OSTRO_S3_SECRET", store.2.clone()),
    ]
}

fn borrowed<'a>(env: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    env.iter().map(|(name, value)| (*name, value.as_str())).collect()
}

/// A body PUT through a handed-out URL, as a task would: the status and the ETag the store gave.
fn put(url: &str, body: &str) -> (u16, String) {
    let (status, headers) = curl(&["-D", "-", "-o", "/dev/null", "-X", "PUT", "--data-binary", body, url]);
    let etag = headers.lines().find_map(|line| line.to_ascii_lowercase().strip_prefix("etag:").map(str::to_owned));
    (status, etag.unwrap_or_default().trim().trim_matches('"').to_owned())
}

/// A name the IR allows that needs encoding both in the key and in the URL.
const TABLE: &str = "t/é %";

fn writes_table() -> proto::Work {
    let mut work = work(60_000);
    work.outputs = vec![proto::Declared { name: TABLE.into(), inline: false }];
    work
}

fn stored_of(result: &proto::Result) -> proto::Ref {
    let Some(Outcome::Success(success)) = &result.outcome else { panic!("not a success: {result:?}") };
    let [proto::Data { value: Some(proto::data::Value::Ref(stored)), .. }] = &success.outputs[..] else {
        panic!("not one output by reference: {success:?}")
    };
    stored.clone()
}

/// Every file under `directory`, as text.
fn files(directory: &Path) -> Vec<(PathBuf, String)> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else if let Ok(bytes) = std::fs::read(&path) {
            found.push((path, String::from_utf8_lossy(&bytes).into_owned()));
        }
    }
    found
}

/// Whether the attempt's outputs or inputs need storage follows from its assignment alone, so a refusal for want of
/// storage is the platform's, and no process is forked for it.
#[tokio::test]
async fn an_attempt_by_reference_on_an_agent_without_storage_fails_as_the_platforms_on_start() {
    let mut rig = rig("nostorage", &[]).await;
    let mut reads = work(60_000);
    reads.inputs.push(proto::Data {
        name: "rows".into(),
        value: Some(proto::data::Value::Ref(proto::Ref { uri: "s3://b/k".into(), ..Default::default() })),
    });
    for (run, work) in [(1, writes_table()), (2, reads)] {
        rig.link.say(EPOCH, assign(run, work)).await;
        assert_eq!(rig.link.accepted().await, token(run));
        rig.link.say(EPOCH, to_agent::Message::Start(token(run))).await;
        let mut result = rig.link.result().await;
        // The first result may have been sent again before its Settled arrived.
        while result.token != Some(token(run)) {
            result = rig.link.result().await;
        }
        assert_eq!(failure(&result), Some((true, true)), "the platform's");
        assert_eq!(reason(&result), "this agent has no object storage");
        rig.link.say(EPOCH, to_agent::Message::Settled(token(run))).await;
    }
    assert!(rig.host.hear_within(Duration::from_millis(100)).await.is_none(), "forked what cannot run here");
}

/// The agent reports a reference built from what the store says, pinned to the version written. Overwritten
/// afterwards, the object still reads as accepted through a later attempt's read URL. The storage secret is in
/// nothing the task heard, nothing the agent logged (at debug), and nothing it spooled.
#[tokio::test]
async fn inv13_an_accepted_reference_reads_the_version_that_was_accepted() {
    let Some(store) = store() else { return };
    let (bucket, env) = storage_env(&store, "inv13");
    let mut rig = rig("inv13", &borrowed(&env)).await;
    let mut heard = Vec::new();

    let (mut task, _, _) = rig.prepare(1, writes_table(), "sleep 340", 1).await;
    heard.push(rig.start(1, &mut task).await);
    task.say(&json!({"write_url": {"output": TABLE}})).await;
    heard.push(task.hear().await);
    let url = heard[1]["write_url"]["url"].as_str().unwrap().to_owned();
    let (status, etag) = put(&url, "first");
    assert_eq!((status, etag.len()), (200, 32), "the store refused the write URL");
    task.say(&json!({"result": {"outputs": [{"name": TABLE, "schema": {"kind": "table"}}]}})).await;
    let result = rig.link.result().await;
    let stored = stored_of(&result);
    assert_eq!(stored.uri, format!("s3://{bucket}/artifacts/n/f/1/t/1-1001/t%2F%C3%A9%20%25"));
    assert_eq!((stored.size, stored.checksum.as_str()), (5, format!("etag:{etag}").as_str()));
    assert_eq!(stored.schema_json, r#"{"kind":"table"}"#);
    assert!(!stored.version_id.is_empty());
    rig.link.say(EPOCH, to_agent::Message::Settled(token(1))).await;

    assert_eq!(put(&url, "second").0, 200, "the object could not be overwritten");
    let mut reads = work(60_000);
    reads.inputs = vec![proto::Data { name: "rows".into(), value: Some(proto::data::Value::Ref(stored.clone())) }];
    let (mut reader, _, _) = rig.prepare(2, reads, "sleep 341", 1).await;
    heard.push(rig.start(2, &mut reader).await);
    // A task cannot name a version: such a request is refused, with no URL.
    reader.say(&json!({"read_url": {"input": "rows", "version_id": "another"}})).await;
    let refused = json!({"refused": {"reason": "a `read_url` request holds `input` and nothing else"}});
    assert_eq!(reader.hear().await, refused, "a URL for a version it named");
    reader.say(&json!({"read_url": {"input": "rows"}})).await;
    heard.push(reader.hear().await);
    let read = heard[3]["read_url"]["url"].as_str().unwrap();
    assert_eq!(curl(&[read]), (200, "first".to_owned()), "the accepted reference reads other bytes");

    let secret = &store.2;
    for line in &heard {
        assert!(!line.to_string().contains(secret.as_str()), "a task heard the secret: {line}");
    }
    for (path, text) in files(&rig.directory) {
        assert!(!text.contains(secret.as_str()), "{} holds the secret", path.display());
        assert!(!text.contains("X-Amz-Signature"), "{} holds a signed URL", path.display());
    }
}

/// Nothing at the output's key: the task's failure, without retry.
#[tokio::test]
async fn an_output_by_reference_never_written_is_the_tasks_failure() {
    let Some(store) = store() else { return };
    let (_, env) = storage_env(&store, "unwritten");
    let mut rig = rig("unwritten", &borrowed(&env)).await;
    let (mut task, pids, _) = rig.prepare(1, writes_table(), "sleep 342", 1).await;
    rig.start(1, &mut task).await;
    task.say(&json!({"result": {"outputs": [{"name": TABLE, "schema": {}}]}})).await;
    let result = rig.link.result().await;
    assert!(living(&pids).is_empty(), "reported while its process lives");
    assert_eq!(failure(&result), Some((false, false)));
    assert_eq!(reason(&result), format!("output `{TABLE}` was not written"));
}

/// The runner host, and so every task process it forks, is started without the agent's storage settings.
#[tokio::test]
async fn the_runner_host_gets_none_of_the_storage_settings() {
    let Some(store) = store() else { return };
    let (_, env) = storage_env(&store, "hostenv");
    let directory = directory("hostenv");
    let leader = Leader::start().await;
    let dumped = directory.join("env");
    let command = format!("env > {}.part && mv {0}.part {0}; sleep 343", dumped.display());
    let agent = Agent::start(&directory, &[&leader.address], &borrowed(&env), &["sh", "-c", &command]);
    let seen = dumped_environment(&dumped).await;
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
    assert!(seen.contains("OSTRO_RUNNER_SOCKET="), "not the host's environment: {seen}");
    let leaked: Vec<&str> = seen.lines().filter(|l| l.contains("OSTRO_S3_") || l.contains(store.2.as_str())).collect();
    assert!(leaked.is_empty(), "the host got storage settings: {:?}", leaked.iter().map(|l| l.split('=').next()));
}

/// The token by which the servers know the agent is not one for tasks: with it they could pass for the agent.
#[tokio::test]
async fn the_runner_host_does_not_get_the_agents_token() {
    let directory = directory("hosttoken");
    let mut leader = Leader::start().await;
    let (dumped, file) = (directory.join("env"), directory.join("token"));
    std::fs::write(&file, "from-the-file\n").unwrap();
    let command = format!("env > {}.part && mv {0}.part {0}; sleep 344", dumped.display());
    let env = [("OSTRO_TOKEN", "given-alone"), ("OSTRO_TOKEN_FILE", file.to_str().unwrap())];
    let agent = Agent::start(&directory, &[&leader.address], &env, &["sh", "-c", &command]);
    let link = leader.link().await;
    let seen = dumped_environment(&dumped).await;
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
    assert_eq!(link.authorization.as_deref(), Some("Bearer from-the-file"));
    assert!(seen.contains("OSTRO_RUNNER_SOCKET="), "not the host's environment: {seen}");
    assert!(!seen.contains("OSTRO_TOKEN") && !seen.contains("given-alone"), "the host got the agent's token");
}

/// What starts with `OSTRO_SECRET` is the agent's, whatever follows. The rest of its environment stays the tasks': they
/// count on what the operator gives the worker.
#[tokio::test]
async fn the_runner_host_gets_no_variable_of_the_reserved_prefix_and_keeps_the_others() {
    let directory = directory("hostsecrets");
    let leader = Leader::start().await;
    let dumped = directory.join("env");
    let command = format!("env > {}.part && mv {0}.part {0}; sleep 345", dumped.display());
    let held_back = directory.join("held-back");
    std::fs::create_dir(&held_back).unwrap();
    let env = [
        ("OSTRO_SECRET", "held-back"),
        // The agent reads these two, and does not start with values that it does not know.
        ("OSTRO_SECRETS", "file"),
        ("OSTRO_SECRETS_DIR", held_back.to_str().unwrap()),
        ("OSTRO_SECRET_N__CRM", "held-back"),
        ("OSTRO_SECRE", "given"),
        ("OPERATORS_OWN", "given"),
        ("OPERATORS_OSTRO_SECRET", "given"),
    ];
    let agent = Agent::start(&directory, &[&leader.address], &env, &["sh", "-c", &command]);
    let seen = dumped_environment(&dumped).await;
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
    let leaked: Vec<&str> =
        seen.lines().filter(|line| line.contains("held-back") || line.starts_with("OSTRO_SECRET")).collect();
    assert_eq!(leaked, [] as [&str; 0], "the host got what is the agent's");
    for (name, value) in env.iter().filter(|(_, value)| *value == "given") {
        assert!(seen.lines().any(|line| line == format!("{name}={value}")), "the host did not get {name}");
    }
}

/// A stand-in for the store, for what the local one cannot be made to do: it answers the agent's start-up checks, and
/// HEADs of `slow` keys after `delay`, as stored. Notifies `asked` when such a HEAD arrives.
async fn slow_store(slow: &'static str, delay: Duration, asked: std::sync::Arc<tokio::sync::Notify>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let asked = asked.clone();
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                let read = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&buffer[..read]).into_owned();
                let answer = if request.starts_with("GET ") {
                    "HTTP/1.1 200 OK\r\ncontent-length: 24\r\n\r\n<Status>Enabled</Status>"
                } else if request.contains(slow) {
                    asked.notify_one();
                    sleep(delay).await;
                    "HTTP/1.1 200 OK\r\nx-amz-version-id: v1\r\netag: \"abc\"\r\ncontent-length: 5\r\n\r\n"
                } else {
                    "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n"
                };
                drop(tokio::io::AsyncWriteExt::write_all(&mut stream, answer.as_bytes()).await);
            });
        }
    });
    endpoint
}

/// A stop does not wait for storage: every attempt is ended within the kill-after, as for any stop, while the store
/// still holds the agent's question. The answer being asked about is lost: the next agent reports that attempt as the
/// platform's failure, and the task runs again.
#[tokio::test(flavor = "multi_thread")]
async fn sigterm_ends_every_attempt_at_once_while_storage_is_asked() {
    let asked = std::sync::Arc::new(tokio::sync::Notify::new());
    // Longer than a stop may take: a stop that waited for it would not end in `WAIT`.
    let endpoint = slow_store("/artifacts/n/f/1/t/1-1001/", Duration::from_secs(20), asked.clone()).await;
    let env = [
        ("OSTRO_S3_ENDPOINT", endpoint.as_str()),
        ("OSTRO_S3_BUCKET", "ostro-fake"),
        ("OSTRO_S3_REGION", "us-east-1"),
        ("OSTRO_S3_KEY", "fake-key"),
        ("OSTRO_S3_SECRET", "fake-secret"),
    ];
    let mut rig = rig("stopstoring", &env).await;
    let (mut task, mut pids, _) = rig.prepare(1, writes_table(), "sleep 346", 1).await;
    rig.start(1, &mut task).await;
    let (mut other, others, _) = rig.prepare(2, work(60_000), "sleep 348", 1).await;
    rig.start(2, &mut other).await;
    pids.extend(others);
    task.say(&json!({"result": {"outputs": [{"name": TABLE, "schema": {}}]}})).await;
    tokio::time::timeout(WAIT, asked.notified()).await.expect("the agent did not ask the store");
    let stopping = Instant::now();
    let status = rig.agent.terminate();
    let took = stopping.elapsed();
    assert!(status.success(), "{status}");
    assert_eq!(living(&pids), Vec::<u32>::new(), "outlived the agent");
    // The kill-after, the disk's work and a busy machine; far from the store's 20 s.
    assert!(took < KILL_AFTER + Duration::from_secs(4), "the stop waited: {took:?}");
    rig.restart();
    rig.link = rig.leader.link().await;
    let mut lost = None;
    for _ in 0..10 {
        let result = rig.link.result().await;
        if result.token == Some(token(1)) {
            lost = Some(result);
            break;
        }
    }
    let lost = lost.expect("no result for the attempt storage was asked about");
    assert_eq!(failure(&lost), Some((true, true)), "the platform's");
    assert_eq!(reason(&lost), "its agent ended while it ran");
}

/// The queue's bound, and more than the socket's buffers hold, never read.
async fn flood(task: &mut Line) {
    for _ in 0..12_000 {
        task.say(&json!({"write_url": {"output": "x"}})).await;
    }
}

/// A task that asks without reading before `Start` is not reported at once, which the core, holding the attempt as
/// only assigned, would drop and assign again for free: it is accepted, and fails as its own on `Start`, once its
/// process is gone. Its process is identified before the flood here: the agent accepted it.
#[tokio::test]
async fn a_task_that_floods_its_queue_before_start_fails_on_start() {
    let mut rig = rig("floodearly", &[]).await;
    let (mut task, pids, _) = rig.prepare(1, work(60_000), "sleep 350", 1).await;
    flood(&mut task).await;
    assert_eq!(results(&rig.link.during(Duration::from_millis(500)).await), 0, "reported before Start");
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let result = rig.link.result().await;
    assert_eq!(living(&pids), Vec::<u32>::new(), "reported while its process lives");
    assert_eq!(failure(&result), Some((true, false)), "the task's");
    assert_eq!(reason(&result), "the task left more than 4096 answers unread");
}

/// The same flood before its process is identified: the host says it forked only after the flood, so the lookup
/// cannot have begun. The refusal is held, unaccepted, until the lookup finds the process; the failure is reported
/// on `Start`, once that process is gone.
#[tokio::test]
async fn a_task_that_floods_its_queue_before_its_process_is_identified_fails_on_start() {
    let mut rig = rig("floodunknown", &[]).await;
    let id = rig.fork(1, work(60_000)).await;
    let (root, pids) = spawn("sleep 351", 1, &mut rig.pids).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    flood(&mut task).await;
    let early = rig.link.during(Duration::from_millis(500)).await;
    let told = early.iter().filter(|m| matches!(m, from_agent::Message::Accepted(_) | from_agent::Message::Result(_)));
    assert_eq!(told.count(), 0, "accepted or reported before its process was identified: {early:?}");
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    assert_eq!(rig.link.accepted().await, token(1));
    assert_eq!(results(&rig.link.during(Duration::from_millis(500)).await), 0, "reported before Start");
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let result = rig.link.result().await;
    assert_eq!(living(&pids), Vec::<u32>::new(), "reported while its process lives");
    assert_eq!(failure(&result), Some((true, false)), "the task's");
    assert_eq!(reason(&result), "the task left more than 4096 answers unread");
}

/// A task runs as the agent's user, and on Linux a process of that user reads the environment and the memory of another
/// one of it, unless that one is not dumpable, which the agent makes itself first of all. Without that the storage
/// secret is a `cat` away, although the runner host and its tasks are started without it, and the scope of a URL holds
/// only against a task that does not look. The runner host stands in for a task here: it is what reads, and the test
/// below reads another process in the same way with success. It holds for a reader without `CAP_SYS_PTRACE`.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_task_of_the_agents_user_cannot_read_the_storage_secret_from_the_agent_on_linux() {
    let Some(store) = store() else { return };
    let (_, env) = storage_env(&store, "gap");
    let directory = directory("gap");
    let leader = Leader::start().await;
    // The runner host stands in for a task: the same user, started by the agent, without the agent's variables.
    let (parent, environ) = (directory.join("parent"), directory.join("environ"));
    let command = format!(
        "echo $PPID > {0}.part; mv {0}.part {0}; LC_ALL=C cat /proc/$PPID/environ > {1}.part 2>&1; \
         echo \"cat ended with $?\" >> {1}.part; mv {1}.part {1}; sleep 347",
        parent.display(),
        environ.display()
    );
    let agent = Agent::start(&directory, &[&leader.address], &borrowed(&env), &["sh", "-c", &command]);
    let read = dumped_environment(&environ).await;
    let agent_pid = agent.child.as_ref().unwrap().id();
    // Asked by this test, which is the agent's parent: a kernel that lets a process trace only what it started (Yama)
    // would refuse the runner host whatever the agent does. At its settings 2 and 3 it refuses this test too.
    let memory = std::fs::File::open(format!("/proc/{agent_pid}/mem")).map(|_| ()).map_err(|error| error.kind());
    let parent: u32 = std::fs::read_to_string(&parent).unwrap().trim().parse().unwrap();
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
    assert_eq!(parent, agent_pid, "the runner host's parent is not the agent");
    // Not printed: it may hold the whole environment.
    assert!(!read.contains(store.2.as_str()), "a task read the storage secret in the agent's environment");
    assert!(read.contains("Permission denied") && read.contains("cat ended with 1"), "read for another reason");
    assert_eq!(memory, Err(std::io::ErrorKind::PermissionDenied), "the agent's memory can be opened");
}

/// Known gap, not a wanted property. The agent hides its own environment only. A process of the same user that started
/// it with the same variables, as the init of a container does (`docker run --init`), still shows them to every task.
/// A shell stands in for that init: it is not process 1 here. Turn this test around once tasks run as another user.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn known_gap_a_task_can_read_the_environment_of_the_init_that_started_its_agent_on_linux() {
    let directory = directory("initgap");
    let leader = Leader::start().await;
    let (own, environ) = (directory.join("own"), directory.join("environ"));
    let task = format!(
        "env > {0}.part; mv {0}.part {0}; cat /proc/$INIT/environ > {1}.part; mv {1}.part {1}; sleep 346",
        own.display(),
        environ.display()
    );
    // As an init does, it passes SIGTERM on and ends after the agent.
    let init = "export INIT=$$; trap 'kill $agent' TERM; \"$0\" \"$@\" & agent=$!; wait; wait";
    let log = std::fs::File::create(directory.join("agent.log")).unwrap();
    let mut command = Command::new("sh");
    for variable in OWN {
        command.env_remove(variable);
    }
    let child = command
        .args(["-c", init, env!("CARGO_BIN_EXE_ostro-agent"), "sh", "-c", &task])
        .env("OSTRO_AGENT_DIR", directory.join("a"))
        .env("OSTRO_AGENT", "a1")
        .env("OSTRO_SERVERS", &leader.address)
        .env("OSTRO_SECRET_N__CRM", "made-up")
        .stdin(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    let init = Agent { child: Some(child), directory: directory.clone() };
    let (own, read) = (dumped_environment(&own).await, dumped_environment(&environ).await);
    drop(init);
    drop(std::fs::remove_dir_all(directory));
    assert!(own.contains("INIT=") && !own.contains("made-up"), "the runner host was given the secret");
    let found = read.split('\0').any(|variable| variable == "OSTRO_SECRET_N__CRM=made-up");
    assert!(found, "the init's environment was not readable: the gap may be closed, so turn this test around");
}

// Secrets.

/// Files of secrets for the agent of the test `name`, one for each of `secrets` in the namespace `n` of `work`.
fn secret_files(name: &str, secrets: &[(&str, &str)]) -> Kept {
    let kept = Kept(directory(&format!("{name}-secrets")));
    std::fs::create_dir_all(kept.0.join("n")).unwrap();
    for (secret, value) in secrets {
        std::fs::write(kept.0.join("n").join(secret), format!("{value}\n")).unwrap();
    }
    kept
}

/// A directory that goes with the test.
struct Kept(PathBuf);

impl Kept {
    fn env(&self) -> [(&str, &str); 2] {
        [("OSTRO_SECRETS", "file"), ("OSTRO_SECRETS_DIR", self.0.to_str().unwrap())]
    }

    /// A program that is a shell script, and the settings for it.
    fn program(&self, script: &str) -> Vec<(&'static str, String)> {
        let path = self.0.join("program");
        // Written by another process: a child that another test forks meanwhile would hold a file of this one open for
        // writing, and Linux runs no such file.
        let write = ["-c", r#"printf '#!/bin/sh\n%s\n' "$1" > "$2" && chmod 700 "$2""#, "sh", script];
        assert!(Command::new("sh").args(write).arg(&path).status().unwrap().success());
        vec![("OSTRO_SECRETS", "exec".into()), ("OSTRO_SECRETS_EXEC", path.to_str().unwrap().into())]
    }

    /// Waits for a file with a whole line, and returns it as a number.
    async fn pid(&self, name: &str) -> u32 {
        let deadline = Instant::now() + WAIT;
        loop {
            let read = std::fs::read_to_string(self.0.join(name)).unwrap_or_default();
            if read.ends_with('\n') {
                return read.trim().parse().unwrap();
            }
            assert!(Instant::now() < deadline, "no {name}");
            sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.0));
    }
}

fn confided(names: &[&str]) -> proto::Work {
    proto::Work { secrets: names.iter().map(|&name| name.to_owned()).collect(), ..work(60_000) }
}

/// The files below `directory` that hold `text`.
fn holding(directory: &Path, text: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        let kind = path.symlink_metadata().unwrap().file_type();
        if kind.is_dir() {
            found.extend(holding(&path, text));
        } else if kind.is_file() && String::from_utf8_lossy(&std::fs::read(&path).unwrap()).contains(text) {
            found.push(path);
        }
    }
    found
}

/// A process gets the values of what it declared with `start` and not before; nothing of them is on the agent's disk or
/// in its log while it runs, and the next attempt reads them again.
#[tokio::test]
async fn secrets_come_with_start_from_memory_and_are_read_anew_for_each_attempt() {
    let files = secret_files("secstart", &[("crm", "made-up-one"), ("other", "made-up-two")]);
    let mut rig = rig("secstart", &files.env()).await;
    rig.link.say(EPOCH, assign(1, confided(&["crm"]))).await;
    let fork = rig.host.hear().await;
    assert!(!fork.to_string().contains("secret") && !fork.to_string().contains("made-up"), "{fork}");
    let id = fork["fork"]["id"].as_str().unwrap().to_owned();
    let (root, _) = spawn("sleep 370", 1, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    task.say(&json!({"ready": {}})).await;
    rig.link.accepted().await;
    assert_eq!(task.hear_within(Duration::from_millis(300)).await, None, "told something before Start");
    let start = rig.start(1, &mut task).await;
    assert_eq!(start["start"]["secrets"], json!({"crm": "made-up-one"}));
    assert_eq!(holding(&rig.directory, "made-up"), Vec::<PathBuf>::new());

    std::fs::write(files.0.join("n/crm"), "made-up-new").unwrap();
    let (mut second, _, _) = rig.prepare(2, confided(&["crm"]), "sleep 371", 1).await;
    assert_eq!(rig.start(2, &mut second).await["start"]["secrets"], json!({"crm": "made-up-new"}));
    let (mut none, _, _) = rig.prepare(3, work(60_000), "sleep 372", 1).await;
    assert_eq!(rig.start(3, &mut none).await["start"].get("secrets"), None, "an undeclared one is given or named");
}

/// The result of an attempt that declares `names`, whose process is forked and says that it is ready.
async fn unconfided(rig: &mut Rig, run: i64, names: &[&str], seconds: &str) -> proto::Result {
    let (_task, pids, _) = rig.prepare(run, confided(names), seconds, 1).await;
    rig.link.say(EPOCH, to_agent::Message::Start(token(run))).await;
    let mut result = rig.link.result().await;
    while result.token != Some(token(run)) {
        result = rig.link.result().await;
    }
    assert_eq!(living(&pids), Vec::<u32>::new(), "reported before its process was gone");
    rig.link.say(EPOCH, to_agent::Message::Settled(token(run))).await;
    result
}

/// A name that the store does not have is the task's failure, and nothing is tried again; a store that is away is the
/// platform's.
#[tokio::test]
async fn a_secret_that_is_not_there_fails_the_task_and_a_store_that_is_not_there_is_the_platforms_failure() {
    let files = secret_files("secgone", &[("crm", "made-up-one")]);
    let env = [&files.env()[..], &[("OSTRO_ACCEPT_MS", "3000")]].concat();
    let mut rig = rig("secgone", &env).await;
    let missing = unconfided(&mut rig, 1, &["crm", "mail"], "sleep 373").await;
    assert_eq!((failure(&missing), reason(&missing)), (Some((false, false)), "namespace `n` has no secret `mail`"));

    std::fs::remove_dir_all(&files.0).unwrap();
    let began = Instant::now();
    let away = unconfided(&mut rig, 2, &["crm"], "sleep 374").await;
    assert_eq!(failure(&away), Some((true, true)));
    let expected = "cannot read the secrets of namespace `n` (`crm`): OSTRO_SECRETS_DIR is not there: entity not found; \
                    it was asked again for 3000 ms";
    assert_eq!(reason(&away), expected);
    assert!(began.elapsed() >= Duration::from_millis(2900), "given up after {:?}", began.elapsed());
}

/// A store that is away for a moment, as one that is restarted, costs the task nothing.
#[tokio::test]
async fn a_store_that_comes_back_while_an_attempt_is_prepared_gives_its_secrets() {
    let files = secret_files("secback", &[("crm", "made-up-one")]);
    let mut rig = rig("secback", &files.env()).await;
    let aside = files.0.with_extension("aside");
    std::fs::rename(&files.0, &aside).unwrap();
    let back = async {
        sleep(Duration::from_secs(1)).await;
        std::fs::rename(&aside, &files.0).unwrap();
    };
    let ((mut task, _, _), ()) = tokio::join!(rig.prepare(1, confided(&["crm"]), "sleep 386", 1), back);
    assert_eq!(rig.start(1, &mut task).await["start"]["secrets"], json!({"crm": "made-up-one"}));
}

/// Without `OSTRO_SECRETS`, or with a runner host from before secrets, an agent does not say that it gives any. Should it
/// be sent such a task all the same, as by a leader from before the features, it does not run it as if nothing was
/// missing.
#[tokio::test]
async fn a_task_with_secrets_is_refused_unforked_without_the_setting_or_by_an_older_host() {
    let mut unset = rig("secunset", &[]).await;
    unset.link.cut();
    unset.link = unset.leader.link().await;
    assert_eq!(unset.link.up.features, [] as [String; 0]);
    unset.link.say(EPOCH, assign(1, confided(&["crm"]))).await;
    unset.link.accepted().await;
    unset.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let result = unset.link.result().await;
    assert_eq!(failure(&result), Some((true, true)));
    let expected = "this worker gives no secrets to tasks: its operator says where they are with OSTRO_SECRETS";
    assert_eq!(reason(&result), expected);
    assert_eq!(unset.host.hear_within(Duration::from_millis(300)).await, None, "it was forked");

    let files = secret_files("secolder", &[("crm", "made-up-one")]);
    let directory = directory("secolder");
    let mut leader = Leader::start().await;
    let agent = Agent::start(&directory, &[&leader.address], &files.env(), &[]);
    let mut link = leader.link().await;
    let mut host = Line::connect(&agent.socket()).await;
    host.say(&json!({"host": {"protocol": 1}})).await;
    let up = link.expect("Up", |m| if let from_agent::Message::Up(up) = m { Some(up) } else { None }).await;
    assert!(up.capacity > 0 && up.features.is_empty(), "{up:?}");
    link.say(EPOCH, assign(1, confided(&["crm"]))).await;
    link.accepted().await;
    link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let result = link.result().await;
    assert_eq!(failure(&result), Some((true, true)));
    assert!(reason(&result).contains("is from before secrets for tasks"), "{}", reason(&result));
    assert_eq!(host.hear_within(Duration::from_millis(300)).await, None, "it was forked");
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

/// The store takes its time: other attempts do not wait for it, and when the attempt is given up, killed, late, or the
/// agent stops, the program and what it started are gone.
#[tokio::test]
async fn a_slow_program_holds_up_no_other_attempt_and_ends_with_its_own() {
    let kept = secret_files("secslow", &[]);
    let script = format!("trap '' TERM\nread line\nsleep 375 &\necho $! > {}/$$\nwait", kept.0.display());
    let mut env = kept.program(&script);
    env.push(("OSTRO_ACCEPT_MS", "3000".into()));
    let mut rig = rig("secslow", &borrowed(&env)).await;
    // The child of the program that this attempt's secrets come from: the newest file, as only one runs at a time.
    let newest = async |before: &mut Vec<String>| {
        let deadline = Instant::now() + WAIT;
        loop {
            let names = std::fs::read_dir(&kept.0).unwrap().map(|entry| entry.unwrap().file_name());
            let names = names.map(|name| name.into_string().unwrap()).filter(|name| name.parse::<u32>().is_ok());
            if let Some(name) = names.into_iter().find(|name| !before.contains(name)) {
                let found = [name.parse().unwrap(), kept.pid(&name).await];
                before.push(name);
                return found;
            }
            assert!(Instant::now() < deadline, "the program was not run");
            sleep(Duration::from_millis(20)).await;
        }
    };
    let mut before = Vec::new();

    let ready = async |rig: &mut Rig, run: i64, seconds: &str| {
        let id = rig.fork(run, confided(&["crm"])).await;
        let (root, _) = spawn(seconds, 1, &mut rig.pids).await;
        rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
        let mut task = Line::connect(&rig.agent.socket()).await;
        task.say(&json!({"hello": {"id": id}})).await;
        task.say(&json!({"ready": {}})).await;
        task
    };
    let _first = ready(&mut rig, 1, "sleep 376").await;
    let program = newest(&mut before).await;
    let (mut other, _, _) = rig.prepare(2, work(60_000), "sleep 377", 1).await;
    rig.start(2, &mut other).await;
    assert_eq!(living(&program), program, "the other attempt waited for the program");
    rig.link.say(EPOCH, to_agent::Message::Kill(token(1))).await;
    assert!(all_dead(&program, KILL_ALLOWANCE).await, "killed, and its program lives");

    let _third = ready(&mut rig, 3, "sleep 378").await;
    let program = newest(&mut before).await;
    rig.link.say(EPOCH, to_agent::Message::Abandon(token(3))).await;
    assert!(all_dead(&program, KILL_ALLOWANCE).await, "given up, and its program lives");

    let _late = ready(&mut rig, 4, "sleep 379").await;
    let program = newest(&mut before).await;
    while rig.link.accepted().await != token(4) {}
    rig.link.say(EPOCH, to_agent::Message::Start(token(4))).await;
    let mut result = rig.link.result().await;
    while result.token != Some(token(4)) {
        result = rig.link.result().await;
    }
    assert_eq!(failure(&result), Some((true, true)));
    assert_eq!(reason(&result), "the secrets of namespace `n` (`crm`) were not there in 3000 ms");
    assert!(all_dead(&program, KILL_ALLOWANCE).await, "late, and its program lives");

    let _last = ready(&mut rig, 5, "sleep 380").await;
    let program = newest(&mut before).await;
    assert!(rig.agent.terminate().success());
    assert_eq!(living(&program), Vec::<u32>::new(), "the agent stopped, and the program lives");
}

/// What a task says of a secret goes no further than this machine: not in its reason, not in its outputs, and not in
/// the agent's own log, which is at its most talkative here.
#[tokio::test]
async fn a_reason_and_an_answer_with_a_secret_do_not_leave_the_agent() {
    let uri = "postgres://ann:made%2Dup%2Fword@db.example.com/x";
    let files = secret_files("sectold", &[("crm", "made-up \"one\""), ("db", uri), ("pin", "12345")]);
    let mut rig = rig("sectold", &files.env()).await;
    let names = ["crm", "db", "pin"];
    let said = [
        (
            json!({"failure": {"retry": true, "reason": "no: made-up \"one\" and made-up/word, pin 12345"}}),
            Some((true, false)),
            "no: *** and ***, pin 12345",
        ),
        (
            json!({"result": {"outputs": [{"name": "return", "value": {"a": ["<made-up \"one\">"]}}]}}),
            Some((false, false)),
            "output `return` holds the secret `crm` or its password: what a task returns is kept in the history, so return \
          what it needs the secret for and not the secret",
        ),
        (json!({"result": {"outputs": [{"name": "made-up/word", "value": 1}]}}), Some((false, false)), ""),
        (json!({"result": {"outputs": [{"name": "return", "value": "12345"}]}}), None, ""),
    ];
    for (run, (said, expected, why)) in (1..).zip(said) {
        let (mut task, _, _) = rig.prepare(run, confided(&names), "sleep 381", 1).await;
        rig.start(run, &mut task).await;
        task.say(&said).await;
        let mut result = rig.link.result().await;
        while result.token != Some(token(run)) {
            result = rig.link.result().await;
        }
        rig.link.say(EPOCH, to_agent::Message::Settled(token(run))).await;
        assert_eq!(failure(&result), expected, "{said}: {result:?}");
        assert!(!format!("{result:?}").contains("made-up"), "{result:?}");
        assert!(why.is_empty() || reason(&result) == why, "{}", reason(&result));
    }
    logged(&rig.directory, "secret `pin` of namespace `n` or its password is shorter than 6 characters").await;
    assert_eq!(holding(&rig.directory, "made-up"), Vec::<PathBuf>::new());
    let log = std::fs::read_to_string(rig.directory.join("agent.log")).unwrap();
    assert_eq!(log.matches("is shorter than 6 characters").count(), 1, "said again");
}

/// Of a log, what is stored has no secret, whole or in part: not one that was printed in two halves with a look between
/// them, nor one over the bound of a chunk. What may be the beginning of one waits for what follows.
#[tokio::test]
async fn what_is_stored_of_a_log_has_no_secret_in_it() {
    let Some(store) = store() else { return };
    let value = "made-up line\nand another";
    let files = secret_files("seclog", &[("key", value)]);
    let (bucket, mut env) = storage_env(&store, "seclog");
    env.extend([("OSTRO_SECRETS", "file".to_owned()), ("OSTRO_SECRETS_DIR", files.0.to_str().unwrap().to_owned())]);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("seclog", &borrowed(&env)).await;
    let (mut task, _, _) = rig.prepare(1, confided(&["key"]), "sleep 382", 1).await;
    rig.start(1, &mut task).await;
    let (log, shipped) = (log_file(&rig.directory, 1), Shipped { store, bucket, run: 1 });
    append(&log, b"first\nmade-up line\n");
    assert_eq!(shipped.wait("000000").await, b"first\n");
    sleep(Duration::from_millis(600)).await;
    assert_eq!(shipped.names(), ["000000"], "half a secret was sent");
    append(&log, b"and another\n");
    assert_eq!(shipped.wait("000001").await, b"***\n");

    // From here on the secret lies over the bound of a chunk, in a line of its own that is longer than a chunk.
    let long = [&vec![b'x'; CHUNK - 10], value.as_bytes(), &[b'y'; 50], b"\nmade-up line\nand ano"].concat();
    append(&log, &long);
    task.raw(format!("{DONE}\n").as_bytes()).await;
    let (chunks, cut) = shipped.whole().await;
    let whole = String::from_utf8(chunks.concat()).unwrap();
    let expected = format!("first\n***\n{}***{}\n***", "x".repeat(CHUNK - 10), "y".repeat(50));
    assert!(whole == expected && !cut, "{}", whole.replace("xxxxxxxxxx", "").replace("yyyyyyyyyy", ""));
    log_gone(&rig.directory).await;
}

/// The next agent does not know the secrets of an attempt that it finds: it sends nothing more of the log and says so.
#[tokio::test]
async fn a_log_that_an_ended_agent_left_of_an_attempt_with_secrets_is_not_sent_by_the_next() {
    let Some(store) = store() else { return };
    let files = secret_files("secleft", &[("key", "made-up-one")]);
    let (bucket, mut env) = storage_env(&store, "secleft");
    env.extend([("OSTRO_SECRETS", "file".to_owned()), ("OSTRO_SECRETS_DIR", files.0.to_str().unwrap().to_owned())]);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("secleft", &borrowed(&env)).await;
    let (mut task, _, _) = rig.prepare(1, confided(&["key"]), "sleep 383", 1).await;
    rig.start(1, &mut task).await;
    let (log, shipped) = (log_file(&rig.directory, 1), Shipped { store, bucket, run: 1 });
    append(&log, b"first\n");
    shipped.wait("000000").await;
    rig.agent.crash();
    append(&log, b"made-up-one\n");
    rig.next_agent(&borrowed(&env)).await;
    let (chunks, cut) = shipped.whole().await;
    let said =
        "first\n[the agent ended before the rest of this log was sent: it was not kept, as it may hold a secret]\n";
    assert_eq!((String::from_utf8(chunks.concat()).unwrap().as_str(), cut), (said, false));
    log_gone(&rig.directory).await;
}

// Logs.

/// The log of the attempt `token(run)` in the directory of the agent.
fn log_file(directory: &Path, run: i64) -> PathBuf {
    file_of(directory, token(run))
}

/// The attempt's file, by the name that its token alone gives.
fn file_of(directory: &Path, token: proto::Token) -> PathBuf {
    let proto::Token { run, task, attempt, nonce } = token;
    directory.join(format!("a/logs/{run}_{task}_{attempt}_{nonce}"))
}

fn append(log: &Path, bytes: &[u8]) {
    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(log).unwrap();
    std::io::Write::write_all(&mut file, bytes).unwrap();
}

/// What the store has of the attempt `token(run)`'s log.
struct Shipped {
    store: (String, String, String),
    bucket: String,
    run: i64,
}

impl Shipped {
    fn prefix(&self) -> String {
        format!("logs/n/f/{}/t/1/", self.run)
    }

    /// The last segments of the keys, each as many times as it was written.
    fn names(&self) -> Vec<String> {
        let keys = versions(&self.store, &self.bucket, &self.prefix());
        keys.iter().map(|key| key.strip_prefix(&self.prefix()).unwrap().to_owned()).collect()
    }

    fn get(&self, name: &str) -> Vec<u8> {
        object(&self.store, &self.bucket, &format!("{}{name}", self.prefix()))
    }

    /// Waits for the object `name`.
    async fn wait(&self, name: &str) -> Vec<u8> {
        self.wait_long(name, WAIT).await
    }

    async fn wait_long(&self, name: &str, within: Duration) -> Vec<u8> {
        let deadline = Instant::now() + within;
        while !self.names().iter().any(|found| found == name) {
            assert!(Instant::now() < deadline, "no {name} among {:?}", self.names());
            sleep(Duration::from_millis(50)).await;
        }
        self.get(name)
    }

    /// Every chunk, once the `end` object is there, which must say what they are; and whether the log was cut.
    async fn whole(&self) -> (Vec<Vec<u8>>, bool) {
        let end: Value = serde_json::from_slice(&self.wait_long("end", 3 * WAIT).await).unwrap();
        let mut names = self.names();
        names.dedup();
        let count = usize::try_from(end["chunks"].as_u64().unwrap()).unwrap();
        let expected: Vec<_> = (0..count).map(|n| format!("{n:06}")).chain(["end".to_owned()]).collect();
        assert_eq!(names, expected);
        let chunks: Vec<_> = names[..count].iter().map(|name| self.get(name)).collect();
        let bytes: usize = chunks.iter().map(Vec::len).sum();
        assert_eq!(end, json!({"chunks": count, "bytes": bytes, "cut": end["cut"]}));
        (chunks, end["cut"].as_bool().unwrap())
    }
}

const CHUNK: usize = 256 * 1024;
const FLUSH: (&str, &str) = ("OSTRO_LOG_FLUSH_MS", "200");

/// An agent that ships logs, soon after they are written.
async fn shipping(name: &str, store: &(String, String, String)) -> (Rig, String, Vec<(&'static str, String)>) {
    let (bucket, mut env) = storage_env(store, name);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    (rig(name, &borrowed(&env)).await, bucket, env)
}

/// Waits until nothing is left of the attempt's log on the agent's disk.
async fn log_gone(directory: &Path) {
    log_gone_within(directory, WAIT).await;
}

/// The same, with a wait of the caller's: a backlog of hundreds goes a few at a time, on a disk that the other tests
/// write to as well.
async fn log_gone_within(directory: &Path, wait: Duration) {
    let deadline = Instant::now() + wait;
    while std::fs::read_dir(directory.join("a/logs")).unwrap().count() > 0 {
        assert!(Instant::now() < deadline, "a log is left on disk");
        sleep(Duration::from_millis(20)).await;
    }
}

const DONE: &str = r#"{"result": {"outputs": [{"name": "return", "value": 1}]}}"#;

/// While the attempt runs, what it printed goes out within the flush time, up to the end of a line and then the rest;
/// once it is over, what is left and the `end` object. Every object is written once, and the file goes.
#[tokio::test]
async fn a_log_goes_out_while_its_attempt_runs_and_ends_with_it() {
    let Some(store) = store() else { return };
    let (mut rig, bucket, _) = shipping("logs", &store).await;
    rig.link.say(EPOCH, assign(1, work(60_000))).await;
    let fork = rig.host.hear().await["fork"].clone();
    let log = log_file(&std::path::absolute(&rig.directory).unwrap(), 1);
    assert_eq!(fork["log"], json!(log.to_str().unwrap()));
    let id = fork["id"].clone();
    let (root, _) = spawn("sleep 360", 1, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    task.say(&json!({"ready": {}})).await;
    rig.link.accepted().await;
    rig.start(1, &mut task).await;

    let shipped = Shipped { store, bucket, run: 1 };
    append(&log, b"one\ntwo\nthr");
    assert_eq!(shipped.wait("000000").await, b"one\ntwo\n");
    assert_eq!(shipped.wait("000001").await, b"thr");
    append(&log, b"ee\n");
    assert_eq!(shipped.wait("000002").await, b"ee\n");
    sleep(Duration::from_millis(600)).await;
    assert_eq!(shipped.names(), ["000000", "000001", "000002"], "more than what was printed, or an end while it runs");

    append(&log, b"last, \xff and no line end");
    task.raw(format!("{DONE}\n").as_bytes()).await;
    assert!(matches!(rig.link.result().await.outcome, Some(Outcome::Success(_))));
    let (chunks, cut) = shipped.whole().await;
    assert_eq!(chunks.concat(), b"one\ntwo\nthree\nlast, \xff and no line end");
    assert!(!cut);
    let names = shipped.names();
    assert_eq!(names.len(), chunks.len() + 1, "written twice: {names:?}");
    log_gone(&rig.directory).await;
}

/// Nothing printed is a log of no chunk, and an attempt that never started has one too: a reader is told that there
/// is no more to wait for.
#[tokio::test]
async fn an_attempt_that_prints_nothing_or_never_starts_has_an_empty_log() {
    let Some(store) = store() else { return };
    let (mut rig, bucket, _) = shipping("nologs", &store).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 361", 1).await;
    rig.start(1, &mut task).await;
    task.raw(format!("{DONE}\n").as_bytes()).await;
    let (_abandoned, _, _) = rig.prepare(2, work(60_000), "sleep 362", 1).await;
    rig.link.say(EPOCH, to_agent::Message::Abandon(token(2))).await;
    for run in [1, 2] {
        let shipped = Shipped { store: store.clone(), bucket: bucket.clone(), run };
        assert_eq!(shipped.whole().await, (vec![], false));
    }
    log_gone(&rig.directory).await;
}

/// A line longer than a chunk is split at the chunk's bound, and the lines around it stay whole.
#[tokio::test]
async fn a_line_of_10_mib_is_split_into_full_chunks() {
    let Some(store) = store() else { return };
    let (mut rig, bucket, _) = shipping("longline", &store).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 363", 1).await;
    rig.start(1, &mut task).await;
    let long = 10 * 1024 * 1024;
    let text = [b"before\n".as_slice(), &vec![b'x'; long], b"\nafter\n"].concat();
    append(&log_file(&rig.directory, 1), &text);
    task.raw(format!("{DONE}\n").as_bytes()).await;
    let (chunks, cut) = Shipped { store, bucket, run: 1 }.whole().await;
    let sizes: Vec<usize> = chunks.iter().map(Vec::len).collect();
    let expected: Vec<usize> = [7].into_iter().chain([CHUNK; 40]).chain([1 + 6]).collect();
    assert_eq!(sizes, expected);
    assert!(chunks.concat() == text && !cut, "other bytes than were printed");
}

/// 16 MiB are kept, then a line of its own that says so. The task goes on printing and is not disturbed.
#[tokio::test]
async fn a_log_over_16_mib_is_cut_and_says_so() {
    let Some(store) = store() else { return };
    let (mut rig, bucket, _) = shipping("cutlog", &store).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 364", 1).await;
    rig.start(1, &mut task).await;
    let most = 16 * 1024 * 1024;
    // 100 bytes a line: a chunk's bound falls inside a line, and so does the log's.
    let line = format!("{}\n", "y".repeat(99));
    let text = line.repeat(most / 100 + 2_000).into_bytes();
    append(&log_file(&rig.directory, 1), &text);
    let shipped = Shipped { store, bucket, run: 1 };
    // Stored in full before the attempt ends: it is still running when the log is cut.
    shipped.wait_long("000064", 3 * WAIT).await;
    append(&log_file(&rig.directory, 1), b"more\n");
    task.raw(format!("{DONE}\n").as_bytes()).await;
    let (mut chunks, cut) = shipped.whole().await;
    assert!(cut);
    let said = String::from_utf8(chunks.pop().unwrap()).unwrap();
    assert_eq!(said, "\n[the log is longer than 16 MiB: the rest was not kept]\n");
    assert!(chunks.concat() == text[..most], "not the first 16 MiB");
    let (_, whole_lines) = chunks.split_last().unwrap();
    assert!(whole_lines.iter().all(|chunk| chunk.len() <= CHUNK && chunk.ends_with(b"\n")), "a line was split");
    log_gone(&rig.directory).await;
}

/// Also while an attempt with secrets runs, whose log may else wait for what follows.
#[tokio::test]
async fn a_log_with_secrets_says_while_its_attempt_runs_that_it_is_cut() {
    let Some(store) = store() else { return };
    let files = secret_files("seccut", &[("key", "made-up-one")]);
    let (bucket, mut env) = storage_env(&store, "seccut");
    env.extend([("OSTRO_SECRETS", "file".to_owned()), ("OSTRO_SECRETS_DIR", files.0.to_str().unwrap().to_owned())]);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("seccut", &borrowed(&env)).await;
    let (mut task, _, _) = rig.prepare(1, confided(&["key"]), "sleep 385", 1).await;
    rig.start(1, &mut task).await;
    append(&log_file(&rig.directory, 1), &vec![b'y'; 64 * CHUNK + 1]);
    let shipped = Shipped { store, bucket, run: 1 };
    let said = shipped.wait_long("000064", 3 * WAIT).await;
    assert_eq!(said, b"\n[the log is longer than 16 MiB: the rest was not kept]\n");
    task.raw(format!("{DONE}\n").as_bytes()).await;
    assert!(shipped.whole().await.1);
    log_gone(&rig.directory).await;
}

/// Stands between the agent and the store, and looks at each request: it lets none share a connection.
#[derive(Clone)]
enum Way {
    Open,
    /// Every connection is closed at once.
    Closed,
    /// A request whose head contains this reaches the store and is done there; its answer is kept.
    Unanswered(&'static str),
    /// A request whose head contains this waits here until there is another way.
    Held(&'static str),
    /// A request whose head contains this is answered 403, as by a store whose policy keeps the agent's keys from it.
    Forbidden(&'static str),
}

struct Between {
    endpoint: String,
    way: watch::Sender<Way>,
    /// Told when an answer is kept.
    kept: Arc<tokio::sync::Notify>,
    /// The first line of each request that went on to the store.
    asked: Arc<Mutex<Vec<String>>>,
}

impl Between {
    async fn start(store: &str) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (way, open) = watch::channel(Way::Open);
        let kept = Arc::new(tokio::sync::Notify::new());
        let (store, told) = (store.strip_prefix("http://").unwrap().to_owned(), kept.clone());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let heard = asked.clone();
        tokio::spawn(async move {
            loop {
                let (mut agent, _) = listener.accept().await.unwrap();
                let (way, store, told) = (open.borrow().clone(), store.clone(), told.clone());
                let (heard, mut open) = (heard.clone(), open.clone());
                if matches!(way, Way::Closed) {
                    continue;
                }
                tokio::spawn(async move {
                    let mut store = tokio::net::TcpStream::connect(store).await.unwrap();
                    let mut head = Vec::new();
                    while !head.windows(4).any(|end| end == b"\r\n\r\n") {
                        if tokio::io::AsyncReadExt::read_buf(&mut agent, &mut head).await.unwrap_or(0) == 0 {
                            return;
                        }
                    }
                    let first = String::from_utf8_lossy(&head).lines().next().unwrap_or_default().to_owned();
                    heard.lock().unwrap().push(first);
                    let has = |part: &str| String::from_utf8_lossy(&head).contains(part);
                    match way {
                        Way::Held(part) if has(part) => {
                            drop(open.wait_for(|way| !matches!(way, Way::Held(_))).await);
                        }
                        Way::Forbidden(part) if has(part) => {
                            drop(agent.write_all(b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n").await);
                            return;
                        }
                        _ => {}
                    }
                    closing(&mut head);
                    store.write_all(&head).await.unwrap();
                    let keep = matches!(way, Way::Unanswered(part) if String::from_utf8_lossy(&head).contains(part));
                    if !keep {
                        drop(tokio::io::copy_bidirectional(&mut agent, &mut store).await);
                        return;
                    }
                    let (mut from_agent, _to_agent) = agent.split();
                    let (mut answer, mut to_store) = store.split();
                    let mut first = [0u8; 12];
                    tokio::select! {
                        _ = tokio::io::copy(&mut from_agent, &mut to_store) => {}
                        read = tokio::io::AsyncReadExt::read_exact(&mut answer, &mut first) => {
                            read.unwrap();
                            if &first == b"HTTP/1.1 200" {
                                told.notify_one();
                            }
                            sleep(WAIT).await;
                        }
                    }
                });
            }
        });
        Self { endpoint, way, kept, asked }
    }

    /// The keys of code that were asked for, each as often as it was, in order. Not the one that the agent asks for at
    /// start, which nobody wrote.
    fn code_asked(&self) -> Vec<String> {
        let asked = self.asked.lock().unwrap();
        let keys = asked.iter().filter_map(|line| {
            let path = line.strip_prefix("GET /")?.split(' ').next()?;
            path.split_once('/').map(|(_, key)| key.to_owned()).filter(|key| key.starts_with("code/"))
        });
        let keys = keys.filter(|key| !key.starts_with("code/probe-"));
        let mut keys: Vec<String> = keys.collect();
        keys.sort();
        keys
    }
}

/// A store that is away costs the attempt nothing: it runs, ends and reports as ever, while its log waits on disk.
/// Once the store is back all of it arrives, in order. The agent says once that logs wait, and once that they go again.
#[tokio::test]
async fn a_store_that_is_away_delays_the_log_and_nothing_else() {
    let Some(store) = store() else { return };
    let between = Between::start(&store.0).await;
    let (bucket, mut env) = storage_env(&store, "awaylogs");
    env[0].1.clone_from(&between.endpoint);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("awaylogs", &borrowed(&env)).await;
    let shipped = Shipped { store, bucket, run: 1 };
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 365", 1).await;
    rig.start(1, &mut task).await;
    let log = log_file(&rig.directory, 1);
    append(&log, b"before\n");
    shipped.wait("000000").await;

    between.way.send_replace(Way::Closed);
    let mut text = b"before\n".to_vec();
    for n in 0..20 {
        let line = format!("while it was away {n}\n");
        append(&log, line.as_bytes());
        text.extend_from_slice(line.as_bytes());
        sleep(Duration::from_millis(50)).await;
    }
    logged(&rig.directory, "cannot ship a log").await;
    let asked = Instant::now();
    task.raw(format!("{DONE}\n").as_bytes()).await;
    assert!(matches!(rig.link.result().await.outcome, Some(Outcome::Success(_))));
    assert!(asked.elapsed() < KILL_ALLOWANCE, "the result waited for the store: {:?}", asked.elapsed());
    let (mut other, _, _) = rig.prepare(2, work(60_000), "sleep 366", 1).await;
    rig.start(2, &mut other).await;
    append(&log_file(&rig.directory, 2), b"of another task\n");
    // Its flush time and a try.
    sleep(Duration::from_secs(1)).await;
    assert_eq!(shipped.names(), ["000000"]);

    between.way.send_replace(Way::Open);
    let (chunks, cut) = shipped.whole().await;
    assert!(chunks.concat() == text && !cut, "{:?}", String::from_utf8_lossy(&chunks.concat()));
    assert_eq!(shipped.names().len(), chunks.len() + 1, "an object was written twice");
    let other = Shipped { store: shipped.store.clone(), bucket: shipped.bucket.clone(), run: 2 };
    assert_eq!(other.wait("000000").await, b"of another task\n");
    logged(&rig.directory, "works again").await;
    let said = std::fs::read_to_string(rig.directory.join("agent.log")).unwrap();
    assert_eq!((said.matches("cannot ship a log").count(), said.matches("works again").count()), (1, 1), "{said}");
}

/// Killed after the store took a chunk and before the agent knew: the next agent asks the store, counts the chunk
/// although the file has grown since, and goes on after it. Nothing is written twice and nothing is left out.
#[tokio::test]
async fn a_chunk_sent_by_an_agent_that_died_is_not_sent_again() {
    let Some(store) = store() else { return };
    let between = Between::start(&store.0).await;
    let (bucket, mut env) = storage_env(&store, "killedlogs");
    env[0].1.clone_from(&between.endpoint);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("killedlogs", &borrowed(&env)).await;
    let shipped = Shipped { store, bucket, run: 1 };
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 367", 1).await;
    rig.start(1, &mut task).await;
    let log = log_file(&rig.directory, 1);
    append(&log, b"first\n");
    shipped.wait("000000").await;
    between.way.send_replace(Way::Unanswered("/logs/n/f/1/t/1/000001"));
    append(&log, b"second\n");
    timeout(WAIT, between.kept.notified()).await.expect("no second chunk was sent");
    rig.agent.crash();
    append(&log, b"third\n");
    assert_eq!(shipped.names(), ["000000", "000001"]);

    between.way.send_replace(Way::Open);
    rig.agent = Agent::start(&rig.directory, &[&rig.leader.address], &borrowed(&env), &[]);
    rig.link = rig.leader.link().await;
    assert_eq!(failure(&rig.link.result().await), Some((true, true)));
    let (chunks, cut) = shipped.whole().await;
    assert_eq!((chunks, cut), (vec![b"first\n".to_vec(), b"second\n".to_vec(), b"third\n".to_vec()], false));
    assert_eq!(shipped.names(), ["000000", "000001", "000002", "end"]);
    log_gone(&rig.directory).await;
}

/// The same in the middle of a log of several chunks whose attempt is over.
#[tokio::test]
async fn the_next_agent_goes_on_within_a_finished_log() {
    let Some(store) = store() else { return };
    let between = Between::start(&store.0).await;
    let (bucket, mut env) = storage_env(&store, "finishedlogs");
    env[0].1.clone_from(&between.endpoint);
    let mut rig = rig("finishedlogs", &borrowed(&env)).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 371", 1).await;
    rig.start(1, &mut task).await;
    let lines: Vec<String> = (0..60_000).map(|n| format!("line {n} of a log of several chunks\n")).collect();
    let text = lines.concat().into_bytes();
    between.way.send_replace(Way::Unanswered("/logs/n/f/1/t/1/000003"));
    // The attempt ends with nothing of it sent: the flush time is the usual 2 s, but a full chunk does not wait for it.
    append(&log_file(&rig.directory, 1), &text);
    task.raw(format!("{DONE}\n").as_bytes()).await;
    assert!(matches!(rig.link.result().await.outcome, Some(Outcome::Success(_))));
    timeout(WAIT, between.kept.notified()).await.expect("no fourth chunk was sent");
    rig.agent.crash();
    between.way.send_replace(Way::Open);
    rig.agent = Agent::start(&rig.directory, &[&rig.leader.address], &borrowed(&env), &[]);
    let shipped = Shipped { store, bucket, run: 1 };
    let (chunks, cut) = shipped.whole().await;
    assert!(chunks.concat() == text && !cut, "other bytes than were printed");
    assert!(chunks.iter().all(|chunk| chunk.len() <= CHUNK && chunk.ends_with(b"\n")));
    assert_eq!(shipped.names().len(), chunks.len() + 1, "written twice: {:?}", shipped.names());
    log_gone(&rig.directory).await;
}

/// Killed when the file of a log was gone and its cursor was not: the next agent does not take the missing file for an
/// empty log and write another `end` over the one that counts its chunks.
#[tokio::test]
async fn the_end_of_a_log_is_not_written_again_from_a_file_that_is_gone() {
    let Some(store) = store() else { return };
    let between = Between::start(&store.0).await;
    let (bucket, mut env) = storage_env(&store, "gonelogs");
    env[0].1.clone_from(&between.endpoint);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("gonelogs", &borrowed(&env)).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 372", 1).await;
    rig.start(1, &mut task).await;
    let log = log_file(&rig.directory, 1);
    append(&log, b"one\n");
    between.way.send_replace(Way::Unanswered("/logs/n/f/1/t/1/end"));
    task.raw(format!("{DONE}\n").as_bytes()).await;
    timeout(WAIT, between.kept.notified()).await.expect("no end was sent");
    // The agent sends `end` again and then cannot remove what is at the log's place, so that it is killed between the
    // two.
    std::fs::remove_file(&log).unwrap();
    std::fs::create_dir(&log).unwrap();
    between.way.send_replace(Way::Open);
    logged(&rig.directory, "cannot remove its log").await;
    rig.agent.crash();
    std::fs::remove_dir(&log).unwrap();
    rig.agent = Agent::start(&rig.directory, &[&rig.leader.address], &borrowed(&env), &[]);
    log_gone(&rig.directory).await;
    let shipped = Shipped { store, bucket, run: 1 };
    assert_eq!(shipped.whole().await, (vec![b"one\n".to_vec()], false));
    assert_eq!(shipped.names(), ["000000", "end", "end"]);
}

/// The states that a machine that went down can leave, made by hand: neither the log nor its cursor was synced, so
/// either may be older than what the store has. What is stored stays as it is under its number, and is counted; the
/// log goes on after it, or ends there.
#[tokio::test]
async fn what_is_stored_never_changes_after_the_machine_went_down() {
    let Some(store) = store() else { return };
    let (bucket, env) = storage_env(&store, "crashlogs");
    let directory = directory("crashlogs");
    std::fs::create_dir_all(directory.join("a/logs")).unwrap();
    let line = |n: usize| format!("line {n}\n").into_bytes();
    let lines = |range: std::ops::Range<usize>| range.flat_map(line).collect::<Vec<u8>>();
    // Chunks in the store, one line each; what is left of the log; how many chunks the cursor knows of; the chunks
    // after.
    // The last one had its `end` stored, and a process that outlived it wrote on.
    let cases = [
        ("the log lost its end", 5, lines(0..3), 4, (0..5).map(line).collect::<Vec<_>>()),
        ("the cursor is older than the store", 5, lines(0..7), 1, (0..5).map(line).chain([lines(5..7)]).collect()),
        ("both", 5, lines(0..3), 1, (0..5).map(line).collect()),
        ("a chunk was fixed, not sent, and lost its end", 4, lines(0..5)[..31].to_vec(), 4, {
            (0..4).map(line).chain([b"lin".to_vec()]).collect()
        }),
        ("a chunk was fixed, not stored, and is whole", 4, lines(0..7), 4, {
            // Up to where it was fixed: the request of the agent before may still arrive.
            (0..5).map(line).chain([lines(5..7)]).collect()
        }),
        ("a chunk was fixed as empty", 5, lines(0..6), 5, (0..6).map(line).collect()),
        ("it had ended", 5, lines(0..7), 4, (0..5).map(line).collect()),
    ];
    for (n, (_, stored, log, known, _)) in cases.iter().enumerate() {
        let run = i64::try_from(n).unwrap() + 1;
        for chunk in 0..*stored {
            let url = format!("{}/{bucket}/logs/n/f/{run}/t/1/{chunk:06}", store.0);
            let body = String::from_utf8(line(chunk)).unwrap();
            assert_eq!(signed(&store, &["-X", "PUT", "--data-binary", &body, &url]).0, 200);
        }
        if n == cases.len() - 1 {
            let url = format!("{}/{bucket}/logs/n/f/{run}/t/1/end", store.0);
            let end = json!({"chunks": 5, "bytes": 35, "cut": false}).to_string();
            assert_eq!(signed(&store, &["-X", "PUT", "--data-binary", &end, &url]).0, 200);
        }
        let token = token(run);
        let place = json!({"namespace": "n", "flow": "f", "run": run, "task": "t", "attempt": 1, "nonce": token.nonce});
        let (at, next) = (7 * known, if *known == 5 { 35 } else { 7 * (known + 1) });
        let cursor = json!({
            "task": token.task, "place": place, "chunks": known, "bytes": at, "at": at, "next": next, "cut": false,
            "ended": false,
        });
        let path = log_file(&directory, run);
        std::fs::write(&path, log).unwrap();
        std::fs::write(path.with_extension("cursor"), cursor.to_string()).unwrap();
    }
    let mut leader = Leader::start().await;
    let agent = Agent::start(&directory, &[&leader.address], &borrowed(&env), &[]);
    leader.link().await;
    for (n, (case, _, _, _, expected)) in cases.into_iter().enumerate() {
        let shipped = Shipped { store: store.clone(), bucket: bucket.clone(), run: i64::try_from(n).unwrap() + 1 };
        assert_eq!(shipped.whole().await, (expected.clone(), false), "{case}");
        assert_eq!(shipped.names().len(), expected.len() + 1, "{case}: written twice: {:?}", shipped.names());
    }
    log_gone(&directory).await;
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

/// A program can empty the log while its task runs (on Linux, by opening `/dev/stderr` anew). What it prints then is
/// kept too, after what is stored: also when a chunk of the emptied part was on its way, taken by the store and not
/// answered.
#[tokio::test]
async fn a_log_that_its_task_empties_goes_on_after_what_is_stored() {
    let Some(store) = store() else { return };
    let between = Between::start(&store.0).await;
    let (bucket, mut env) = storage_env(&store, "emptylogs");
    env[0].1.clone_from(&between.endpoint);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("emptylogs", &borrowed(&env)).await;
    let shipped = Shipped { store, bucket, run: 1 };
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 374", 1).await;
    rig.start(1, &mut task).await;
    let log = log_file(&rig.directory, 1);
    let empty = || std::fs::OpenOptions::new().write(true).truncate(true).open(&log).map(drop).unwrap();
    append(&log, b"first line\n");
    shipped.wait("000000").await;
    empty();
    sleep(Duration::from_millis(500)).await;
    append(&log, b"second\n");
    assert_eq!(shipped.wait("000001").await, b"second\n");

    between.way.send_replace(Way::Unanswered("PUT /"));
    append(&log, b"on its way\n");
    timeout(WAIT, between.kept.notified()).await.expect("no third chunk was sent");
    empty();
    // More than there was, so that only the bytes tell.
    append(&log, b"another line, a longer one\n");
    between.way.send_replace(Way::Open);
    // Once the agent has given up on the answer.
    logged(&rig.directory, "cannot ship").await;
    sleep(Duration::from_secs(1)).await;
    append(&log, b"last\n");
    task.raw(format!("{DONE}\n").as_bytes()).await;
    let (chunks, cut) = shipped.whole().await;
    assert_eq!(chunks[..3], [b"first line\n".as_slice(), b"second\n", b"on its way\n"]);
    assert_eq!((chunks[3..].concat(), cut), (b"another line, a longer one\nlast\n".to_vec(), false));
    assert_eq!(shipped.names().len(), chunks.len() + 1, "written twice: {:?}", shipped.names());
}

/// Emptied and filled again between two looks, so that the log is no shorter than what was sent: what lies across that
/// place is hidden whole, and nothing of it is sent while only its beginning is there.
#[tokio::test]
async fn a_secret_in_a_log_that_is_emptied_and_filled_between_two_looks_is_hidden() {
    emptied_by_a_shell("secempty", None).await;
}

/// As a shell does it on Linux, where `/dev/stderr` is opened anew and so emptied.
#[tokio::test]
#[cfg_attr(not(target_os = "linux"), ignore = "only on Linux does `> /dev/stderr` empty the file")]
async fn a_secret_that_a_shell_writes_to_dev_stderr_is_hidden() {
    emptied_by_a_shell("secstderr", Some("/dev/stderr")).await;
}

/// A shell that prints a line and, once that is sent, a secret, each time to `to` or else to the log by its name.
async fn emptied_by_a_shell(name: &str, to: Option<&str>) {
    let Some(store) = store() else { return };
    let value = "made-up-0123456789-abcdefghijklmnopqrstuvwxyz-end";
    let files = secret_files(name, &[("key", value)]);
    let (bucket, mut env) = storage_env(&store, name);
    env.extend([("OSTRO_SECRETS", "file".to_owned()), ("OSTRO_SECRETS_DIR", files.0.to_str().unwrap().to_owned())]);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig(name, &borrowed(&env)).await;
    let (mut task, _, _) = rig.prepare(1, confided(&["key"]), "sleep 384", 1).await;
    rig.start(1, &mut task).await;
    let (log, shipped) = (log_file(&rig.directory, 1), Shipped { store, bucket, run: 1 });
    let print = |text: &str| {
        let errors = std::fs::OpenOptions::new().create(true).append(true).open(&log).unwrap();
        let to = to.map_or(log.as_path(), Path::new);
        let mut shell = Command::new("sh");
        shell.args(["-c", r#"printf '%s' "$1" > "$2""#, "sh", text]).arg(to).stderr(errors);
        assert!(shell.status().unwrap().success());
    };
    print("start\n");
    assert_eq!(shipped.wait("000000").await, b"start\n");
    print(&value[..20]);
    sleep(Duration::from_millis(700)).await;
    assert_eq!(shipped.names(), ["000000"], "a part of a secret was sent");
    print(&format!("{value}\n"));
    assert_eq!(String::from_utf8(shipped.wait("000001").await).unwrap(), "***\n");
    task.raw(format!("{DONE}\n").as_bytes()).await;
    let (chunks, cut) = shipped.whole().await;
    assert_eq!((String::from_utf8(chunks.concat()).unwrap().as_str(), cut), ("start\n***\n", false));
    log_gone(&rig.directory).await;
}

/// A log that nothing says the place of cannot be shipped. It is kept aside if anything is in it.
#[tokio::test]
async fn a_log_without_a_cursor_that_can_be_read_is_put_aside() {
    let directory = directory("asidelogs");
    let logs = directory.join("a/logs");
    std::fs::create_dir_all(&logs).unwrap();
    for (name, text) in [("1_2_1_1001", ""), ("2_2_1_1002", "said"), ("3_2_1_1003", "torn"), ("3_2_1_1003.cursor", "{")]
    {
        std::fs::write(logs.join(name), text).unwrap();
    }
    let mut leader = Leader::start().await;
    let agent = Agent::start(&directory, &[&leader.address], &[], &[]);
    leader.link().await;
    log_gone(&directory).await;
    let aside = std::fs::read_dir(directory.join("a/broken")).unwrap().map(|entry| entry.unwrap().file_name());
    let mut aside: Vec<_> = aside.map(|name| name.into_string().unwrap()).collect();
    aside.sort();
    assert_eq!(aside, ["logs-2_2_1_1002", "logs-3_2_1_1003", "logs-3_2_1_1003.cursor"]);
    assert_eq!(std::fs::read(directory.join("a/broken/logs-2_2_1_1002")).unwrap(), b"said");
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

/// The logs of `runs`, one line each and nothing of them stored, as an agent that was killed leaves them.
fn leave_logs(directory: &Path, runs: std::ops::Range<i64>) {
    for run in runs {
        let token = token(run);
        let place = json!({"namespace": "n", "flow": "f", "run": run, "task": "t", "attempt": 1, "nonce": token.nonce});
        let cursor = json!({
            "task": token.task, "place": place, "chunks": 0, "bytes": 0, "at": 0, "next": null, "cut": false,
            "ended": false,
        });
        std::fs::write(log_file(directory, run), "left\n").unwrap();
        std::fs::write(log_file(directory, run).with_extension("cursor"), cursor.to_string()).unwrap();
    }
}

fn logs_left(directory: &Path) -> usize {
    let logs = std::fs::read_dir(directory.join("a/logs")).unwrap();
    logs.filter(|entry| entry.as_ref().unwrap().path().extension().is_some_and(|kind| kind == "cursor")).count()
}

/// A backlog of logs goes out on a few connections, so that it leaves the machine's local ports to others, also when the
/// store goes away in the middle of it and comes back. All of it arrives. And a task that uploads meanwhile, and the
/// agent that then looks at what it stored, are not held up.
#[tokio::test]
async fn a_backlog_takes_few_connections_and_an_upload_beside_it_succeeds() {
    const LEFT: i64 = 600;
    let Some(store) = store() else { return };
    let front = Front::start(&store.0).await;
    let (bucket, mut env) = storage_env(&store, "drainlogs");
    env[0].1.clone_from(&front.endpoint);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("drainlogs", &borrowed(&env)).await;
    rig.agent.crash();
    leave_logs(&rig.directory, 8000..8000 + LEFT);
    let before = front.connections();
    rig.next_agent(&borrowed(&env)).await;

    let (mut task, _, _) = rig.prepare(1, writes_table(), "sleep 377", 1).await;
    rig.start(1, &mut task).await;
    task.say(&json!({"write_url": {"output": TABLE}})).await;
    let url = task.hear().await["write_url"]["url"].as_str().unwrap().to_owned();
    // On a thread of its own: this one also passes on what goes through `front`.
    assert_eq!(tokio::task::spawn_blocking(move || put(&url, "table").0).await.unwrap(), 200);
    let (asked, left) = (Instant::now(), logs_left(&rig.directory));
    task.say(&json!({"result": {"outputs": [{"name": TABLE, "schema": {"kind": "table"}}]}})).await;
    assert_eq!(stored_of(&rig.link.result().await).size, 5);
    assert!(asked.elapsed() < KILL_ALLOWANCE, "the result waited for the logs: {:?}", asked.elapsed());
    assert!(left > 100, "the backlog was gone before the upload: {left} left");

    front.open.send_replace(false);
    let left = logs_left(&rig.directory);
    assert!(left > 100, "the backlog was gone before the store went away: {left} left");
    sleep(Duration::from_millis(500)).await;
    front.open.send_replace(true);
    // 2,400 requests, six at a time. Measured beside the rest of the suite: 4 to over 10 s, as fast as the store took
    // them, with a request sent in every half second. How long it takes is not what this test is about.
    log_gone_within(&rig.directory, 3 * WAIT).await;

    // Of each side before and after the store went away, and what `curl` made.
    let connections = front.connections() - before;
    assert!(connections <= 2 * (8 + 2) + 1, "{connections} connections for {LEFT} logs");
    let mut names = versions(&store, &bucket, "logs/n/f/8");
    names.extend(versions(&store, &bucket, "logs/n/f/9"));
    // A request that was cut may have reached the store all the same, and then it goes out again: one for each place.
    let (stored, all) = (names.len(), usize::try_from(2 * LEFT).unwrap());
    names.dedup();
    assert_eq!(names.len(), all);
    assert!(stored <= all + 8, "{} written twice", stored - all);
}

/// The backlog that an earlier agent left does not hold up the log of a task that runs now.
#[tokio::test]
async fn a_running_tasks_log_goes_before_a_backlog() {
    let Some(store) = store() else { return };
    let between = Between::start(&store.0).await;
    // Every request about the backlog is taken and not answered; those of run 9999 pass.
    between.way.send_replace(Way::Unanswered("/logs/n/f/8"));
    let (bucket, mut env) = storage_env(&store, "backlogs");
    env[0].1.clone_from(&between.endpoint);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("backlogs", &borrowed(&env)).await;
    rig.agent.crash();
    leave_logs(&rig.directory, 8000..8200);
    rig.next_agent(&borrowed(&env)).await;
    let (mut task, _, _) = rig.prepare(9999, work(60_000), "sleep 375", 1).await;
    rig.start(9999, &mut task).await;
    append(&log_file(&rig.directory, 9999), b"now\n");
    let shipped = Shipped { store, bucket, run: 9999 };
    // Less than the 5 s after which a request that hangs gives its place back.
    assert_eq!(shipped.wait_long("000000", Duration::from_secs(4)).await, b"now\n");
}

/// One object that the store does not take is said once, not for every try, and not taken back whenever another log
/// goes through.
#[tokio::test]
async fn a_log_that_cannot_be_shipped_is_said_once_while_others_can() {
    let Some(store) = store() else { return };
    let between = Between::start(&store.0).await;
    between.way.send_replace(Way::Unanswered("PUT /ostro-flaplogs"));
    let (bucket, mut env) = storage_env(&store, "flaplogs");
    env[0].1.clone_from(&between.endpoint);
    env.push((FLUSH.0, FLUSH.1.to_owned()));
    let mut rig = rig("flaplogs", &borrowed(&env)).await;
    for run in [1, 2] {
        let (mut task, _, _) = rig.prepare(run, work(60_000), "sleep 376", 1).await;
        rig.start(run, &mut task).await;
        std::mem::forget(task);
    }
    append(&log_file(&rig.directory, 1), b"stuck\n");
    timeout(WAIT, between.kept.notified()).await.expect("no chunk was sent");
    between.way.send_replace(Way::Unanswered("/logs/n/f/1/"));
    let shipped = Shipped { store, bucket, run: 2 };
    // Long enough for two tries that are not answered, each of 5 s.
    for n in 0..24 {
        append(&log_file(&rig.directory, 2), b"goes through\n");
        let name = format!("{n:06}");
        if timeout(WAIT, shipped.wait_long(&name, 2 * WAIT)).await.is_err() {
            let said = std::fs::read_to_string(rig.directory.join("agent.log")).unwrap();
            panic!("no {name} among {:?}, and the agent says: {said}", shipped.names());
        }
        sleep(Duration::from_millis(300)).await;
    }
    let said = std::fs::read_to_string(rig.directory.join("agent.log")).unwrap();
    assert_eq!((said.matches("cannot ship").count(), said.matches("works again").count()), (1, 0), "{said}");
}

/// `perl` with this file, in a session of its own: it makes the file its stdout and stderr and locks it, as the runner
/// does, and leaves a `sleep` that nothing but the file ties to it. The pid of the `sleep`.
async fn holder(log: &Path, seconds: &str, pids: &mut Pids) -> u32 {
    let told = log.with_file_name("holder").with_extension("part");
    let script = format!(
        "use Fcntl qw(:flock); use POSIX; open(STDOUT, '>>', $ARGV[0]); flock(STDOUT, LOCK_EX | LOCK_NB) or die; \
         open(STDERR, '>&STDOUT'); POSIX::setsid(); if (!fork) {{ open(F, '>', $ARGV[1]); print F $$; close F; \
         exec qw(sleep {seconds}) }}"
    );
    let ran = Command::new("perl").args(["-e", &script]).args([log, &told]).status().unwrap();
    assert!(ran.success(), "{ran}");
    let deadline = Instant::now() + WAIT;
    loop {
        if let Ok(pid) = std::fs::read_to_string(&told).unwrap_or_default().parse() {
            pids.0.push(pid);
            drop(std::fs::remove_file(&told));
            return pid;
        }
        assert!(Instant::now() < deadline, "no process holds the log");
        sleep(Duration::from_millis(10)).await;
    }
}

/// The agent's half of the rule, without storage: a process that holds only a log of an attempt keeps the next agent
/// from starting, whatever settings that one has. `inv9_the_next_agent_waits_for_a_process_that_holds_a_tasks_output`
/// of the server's suite has the runner's half, with a real task.
#[tokio::test]
async fn inv9_an_agent_does_not_start_while_a_process_holds_a_log() {
    let directory = directory("inv9");
    std::fs::create_dir_all(directory.join("a/logs")).unwrap();
    let mut pids = Pids::default();
    let holder = holder(&log_file(&directory, 1), "368", &mut pids).await;
    let mut leader = Leader::start().await;
    let mut agent = Agent::start(&directory, &[&leader.address], &[], &[]);
    assert!(timeout(Duration::from_secs(2), leader.links.recv()).await.is_err(), "started beside the process");
    assert!(agent.child.as_mut().unwrap().try_wait().unwrap().is_none(), "the agent gave up at once");
    assert!(alive(holder));
    assert!(Command::new("kill").args(["-9", &holder.to_string()]).status().unwrap().success());
    leader.link().await;
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

/// A process that outlives its attempt still writes: the log ends with the attempt all the same, and the file is
/// neither removed nor emptied until the process is gone.
#[tokio::test]
async fn a_log_that_a_process_still_holds_ends_and_its_file_stays_until_it_is_let_go() {
    let Some(store) = store() else { return };
    let (mut rig, bucket, env) = shipping("heldlogs", &store).await;
    let (mut task, _, _) = rig.prepare(1, work(60_000), "sleep 369", 1).await;
    rig.start(1, &mut task).await;
    let log = log_file(&rig.directory, 1);
    let holder = holder(&log, "370", &mut rig.pids).await;
    append(&log, b"of the attempt\n");
    task.raw(format!("{DONE}\n").as_bytes()).await;
    assert!(matches!(rig.link.result().await.outcome, Some(Outcome::Success(_))));
    let shipped = Shipped { store, bucket, run: 1 };
    let expected = (vec![b"of the attempt\n".to_vec()], false);
    assert_eq!(shipped.whole().await, expected);
    logged(&rig.directory, "a process outlived its attempt").await;
    append(&log, b"of the process\n");
    sleep(Duration::from_secs(2)).await;
    assert!(alive(holder));
    assert_eq!(std::fs::read(&log).unwrap(), b"of the attempt\nof the process\n");

    // The next agent knows that the log has ended.
    rig.agent.crash();
    assert!(Command::new("kill").args(["-9", &holder.to_string()]).status().unwrap().success());
    rig.agent = Agent::start(&rig.directory, &[&rig.leader.address], &borrowed(&env), &[]);
    rig.link = rig.leader.link().await;
    log_gone(&rig.directory).await;
    assert_eq!(shipped.whole().await, expected);
    assert_eq!(shipped.names(), ["000000", "end"]);
}

/// Without storage the line is the one it was, and no file is asked for: nobody could ship it.
#[tokio::test]
async fn without_storage_no_attempt_gets_a_log_of_its_own() {
    let mut rig = rig("plainlogs", &[]).await;
    rig.link.say(EPOCH, assign(1, work(60_000))).await;
    let mut fork = rig.host.hear().await;
    assert!(fork["fork"]["id"].take().is_string());
    assert_eq!(fork, json!({"fork": {"id": null, "entrypoint": "module:function"}}));
    assert_eq!(std::fs::read_dir(rig.directory.join("a/logs")).unwrap().count(), 0);
}

// Kept logs, and the end of standard input.

const KEEP: (&str, &str) = ("OSTRO_KEEP_LOGS", "yes");
/// Where the `ostro` package is, and the test flows.
const SDK: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../python");
const STOP_WITH_STDIN: (&str, &str) = ("OSTRO_STOP_WITH_STDIN", "yes");

/// The interpreter named by `OSTRO_TEST_PYTHON`. `None`, after saying so, without it; in CI, where a skipped test would
/// show as a pass, it fails.
fn test_python() -> Option<String> {
    let python = std::env::var("OSTRO_TEST_PYTHON").ok();
    if python.is_none() {
        eprintln!("SKIPPED: OSTRO_TEST_PYTHON is not set");
        assert!(std::env::var_os("CI").is_none(), "SKIPPED: no Python (and CI is set, so the suite fails)");
    }
    python
}

/// An agent whose runner host is the real one, with two of the SDK's modules of test flows, and its leader once it has
/// room. The agent ends before the directory may be removed: its drop sends SIGTERM, which ends the host too.
async fn real(name: &str, python: &str, env: &[(&str, &str)]) -> (PathBuf, Leader, Agent, Link) {
    real_fed(name, python, env, Stdio::null()).await
}

async fn real_fed(name: &str, python: &str, env: &[(&str, &str)], stdin: Stdio) -> (PathBuf, Leader, Agent, Link) {
    let directory = directory(name);
    let mut leader = Leader::start().await;
    let mut env = env.to_vec();
    if !env.iter().any(|(name, _)| *name == "PYTHONPATH") {
        env.push(("PYTHONPATH", SDK));
    }
    let command = [python, "-m", "ostro.runner", "tests.flows.runner_tasks", "tests.flows.end_to_end"];
    let agent = Agent::start_fed(&directory, &[&leader.address], &env, &command, stdin);
    let mut link = leader.link().await;
    if link.up.capacity == 0 {
        assert_ne!(link.room().await, 0);
    }
    (directory, leader, agent, link)
}

/// The task `module:function` of those flows, which takes and returns nothing.
fn of_flows(task: &str) -> proto::Work {
    proto::Work { entrypoint: format!("tests.flows.{task}"), inputs: vec![], outputs: vec![], ..work(60_000) }
}

/// A command task that runs `script` in a shell, and answers nothing.
fn command_of(script: &str) -> proto::Work {
    proto::Work {
        kind: proto::Kind::Container.into(),
        entrypoint: json!({"command": ["sh", "-c", script]}).to_string(),
        inputs: vec![],
        outputs: vec![],
        ..work(60_000)
    }
}

/// The attempt `token`, assigned and started: its result.
async fn ran(link: &mut Link, token: proto::Token, work: proto::Work) -> proto::Result {
    link.say(EPOCH, to_agent::Message::Assign(proto::Assign { token: Some(token), work: Some(work) })).await;
    assert_eq!(link.accepted().await, token);
    link.say(EPOCH, to_agent::Message::Start(token)).await;
    // Not an earlier attempt's, sent again as it is not settled.
    link.expect("its result", |message| match message {
        from_agent::Message::Result(result) if result.token == Some(token) => Some(result),
        _ => None,
    })
    .await
}

fn read(path: PathBuf) -> String {
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

#[tokio::test]
async fn without_storage_kept_logs_give_each_attempt_its_file_with_its_traceback() {
    let Some(python) = test_python() else { return };
    // The failing task waits for this path to be there before it goes on.
    let env = [KEEP, ("OSTRO_E2E_GO", env!("CARGO_MANIFEST_DIR"))];
    let (directory, _leader, mut agent, mut link) = real("kept", &python, &env).await;

    // Its own prints, a subprocess's, what goes past Python, and `logging` from INFO up.
    let talked = token(1);
    let result = ran(&mut link, talked, of_flows("runner_tasks:talk")).await;
    assert!(matches!(result.outcome, Some(Outcome::Success(_))), "{result:?}");
    // Read as soon as the server is told: nothing more comes.
    let talk = read(file_of(&directory, talked));
    let lines: Vec<_> = talk.lines().collect();
    let printed = ["printed by the task", "a subprocess said", "and complained", "written to descriptor 1"];
    assert_eq!(lines.len(), 5, "{talk}");
    assert_eq!(lines[..4], printed, "{talk}");
    assert!(lines[4].ends_with(" INFO tests.talk: told by logging"), "{talk}");
    let mode = std::fs::metadata(file_of(&directory, talked)).unwrap().permissions();
    assert_eq!(std::os::unix::fs::PermissionsExt::mode(&mode) & 0o777, 0o600, "not its user's alone");

    // A task that prints, logs and fails, twice: each attempt has its own file, with its traceback.
    let first = token(2);
    let mut failed = Vec::new();
    for token in [first, proto::Token { attempt: 2, nonce: 77, ..first }] {
        let work = proto::Work { attempt: token.attempt, ..of_flows("end_to_end:talk") };
        assert_eq!(failure(&ran(&mut link, token, work).await), Some((true, false)));
        let said = read(file_of(&directory, token));
        let printed = format!("before the pause, attempt {}\nafter the pause\n", token.attempt);
        assert!(said.starts_with(&printed), "{said}");
        assert!(said.contains(" INFO e2e: told by logging\nTraceback (most recent call last):\n"), "{said}");
        assert!(said.ends_with("RuntimeError: it fails on purpose, having said enough\n"), "{said}");
        failed.push((token, said));
    }
    for (token, said) in &failed {
        assert_eq!(&read(file_of(&directory, *token)), said);
    }

    // None of it is where the runner host's output goes.
    let shared = read(directory.join("a/processes"));
    for text in ["printed by the task", "a subprocess said", "before the pause", "told by logging", "Traceback"] {
        assert!(!shared.contains(text), "{shared}");
    }

    logged(&directory, "what each attempt prints is kept in a file of its own").await;
    assert!(agent.terminate().success());
    assert_eq!(read(file_of(&directory, talked)), talk, "did not stay");
    drop(std::fs::remove_dir_all(directory));
}

/// The command ends and leaves a process that ignores the soft signal and writes on until it is killed: the result is
/// told only once that has happened, so whoever hears of it reads the whole file.
#[tokio::test]
async fn a_command_tasks_output_is_in_its_kept_file_which_is_whole_once_the_result_is_told() {
    let Some(python) = test_python() else { return };
    let env = [KEEP, ("OSTRO_COMMANDS", "sh")];
    let (directory, _leader, agent, mut link) = real("keptcommand", &python, &env).await;
    let script =
        "echo to stdout; echo to stderr >&2; (trap '' TERM; while :; do echo on; sleep 0.02; done) & sleep 0.2";
    let result = ran(&mut link, token(1), command_of(script)).await;
    let told = read(log_file(&directory, 1));
    assert!(matches!(result.outcome, Some(Outcome::Success(_))), "{result:?}");
    assert!(told.starts_with("to stdout\nto stderr\non\n"), "{told}");
    sleep(Duration::from_millis(500)).await;
    assert_eq!(read(log_file(&directory, 1)), told, "written to after its result");
    assert!(!read(directory.join("a/processes")).contains("to stdout"));
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

#[tokio::test]
async fn without_kept_logs_what_a_task_prints_goes_where_the_runner_hosts_output_goes() {
    let Some(python) = test_python() else { return };
    let (directory, _leader, agent, mut link) = real("unkept", &python, &[]).await;
    let result = ran(&mut link, token(1), of_flows("runner_tasks:talk")).await;
    assert!(matches!(result.outcome, Some(Outcome::Success(_))), "{result:?}");
    let shared = read(directory.join("a/processes"));
    for text in ["printed by the task", "a subprocess said", "and complained", "written to descriptor 1"] {
        assert!(shared.contains(text), "{shared}");
    }
    assert_eq!(std::fs::read_dir(directory.join("a/logs")).unwrap().count(), 0);
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

/// The file's name comes from the attempt's token alone, so a reader of the journal finds it. The next agent on the
/// directory leaves it there, one that is empty too.
#[tokio::test]
async fn kept_logs_are_named_by_the_token_and_the_next_agent_leaves_them_where_they_are() {
    let mut rig = rig("keptnext", &[KEEP]).await;
    let again = proto::Token { attempt: 2, nonce: 77, ..token(1) };
    for token in [token(1), again] {
        let assigned = proto::Assign { token: Some(token), work: Some(work(60_000)) };
        rig.link.say(EPOCH, to_agent::Message::Assign(assigned)).await;
        let fork = rig.host.hear().await;
        assert_eq!(fork["fork"]["log"].as_str(), file_of(&rig.directory, token).to_str(), "{fork}");
    }
    // As their processes would have.
    append(&file_of(&rig.directory, token(1)), b"of the first\n");
    append(&file_of(&rig.directory, again), b"");
    rig.next_agent(&[KEEP]).await;
    assert_eq!(read(file_of(&rig.directory, token(1))), "of the first\n");
    assert_eq!(read(file_of(&rig.directory, again)), "");
    assert!(!rig.directory.join("a/broken").exists(), "a kept log was put aside");
}

/// Neither setting given: no attempt has a file, the end of standard input stops nothing, and nothing of it is read.
#[tokio::test]
async fn without_the_setting_nothing_changes() {
    let (mut unread, mut fed) = std::io::pipe().unwrap();
    std::io::Write::write_all(&mut fed, b"nobody reads this\n").unwrap();
    let mut rig = rig_fed("offsettings", &[], &[], unread.try_clone().unwrap().into()).await;
    drop(fed);
    sleep(Duration::from_secs(1)).await;
    rig.link.say(EPOCH, assign(1, work(60_000))).await;
    let mut fork = rig.host.hear().await;
    assert!(fork["fork"]["id"].take().is_string());
    assert_eq!(fork, json!({"fork": {"id": null, "entrypoint": "module:function"}}));
    assert_eq!(std::fs::read_dir(rig.directory.join("a/logs")).unwrap().count(), 0);
    let said = read(rig.directory.join("agent.log"));
    assert!(!said.contains("standard input") && !said.contains("is kept"), "{said}");
    rig.agent.crash();
    let mut left = String::new();
    std::io::Read::read_to_string(&mut unread, &mut left).unwrap();
    assert_eq!(left, "nobody reads this\n");
}

// Values by reference as files of the agent's own directory.

const LOCAL: (&str, &str) = ("OSTRO_LOCAL_STORAGE", "yes");

/// The file of the object `stored` in the directory of an agent.
fn object_file(directory: &Path, stored: &proto::Ref) -> PathBuf {
    let key = stored.uri.strip_prefix("local://").unwrap();
    directory.join("a/objects").join(format!("{}.{}", ostro_blob::sha256(key.as_bytes()), stored.version_id))
}

/// A task with the declared output `return` by reference, and the inputs `given`.
fn passing(work: proto::Work, stored: bool, given: Vec<proto::Data>) -> proto::Work {
    let outputs = vec![proto::Declared { name: "return".into(), inline: !stored }];
    proto::Work { inputs: given, outputs, ..work }
}

fn inline(name: &str, value: &Value) -> proto::Data {
    proto::Data { name: name.into(), value: Some(proto::data::Value::InlineJson(value.to_string())) }
}

fn referred(name: &str, stored: &proto::Ref) -> proto::Data {
    proto::Data { name: name.into(), value: Some(proto::data::Value::Ref(stored.clone())) }
}

/// From one Python task to another and through a command, by the real runner, in a directory whose path has all that
/// means something in a URL. Nothing else is left beside the accepted objects.
#[tokio::test]
async fn with_local_storage_a_table_passes_between_tasks_and_logs_are_kept() {
    let Some(python) = test_python() else { return };
    let env = [LOCAL, KEEP, ("OSTRO_COMMANDS", "sh")];
    let (directory, _leader, mut agent, mut link) = real("lo %41?b#c", &python, &env).await;
    let marker = json!(directory.join("ran").to_str().unwrap());
    let writes =
        passing(of_flows("runner_tasks:gives_rows"), true, vec![inline("n", &json!(3)), inline("marker", &marker)]);
    let table = stored_of(&ran(&mut link, token(1), writes).await);
    assert_eq!(table.uri, "local://artifacts/n/f/1/t/1-1001/return");
    assert_eq!(table.checksum, format!("etag:{}-{}", table.version_id, table.size));
    let rows = read(object_file(&directory, &table));
    assert_eq!((table.size, rows.lines().count()), (rows.len() as u64, 3), "{rows}");

    let reads = passing(of_flows("runner_tasks:reads_rows"), false, vec![referred("rows", &table)]);
    let result = ran(&mut link, token(2), reads).await;
    let Some(Outcome::Success(success)) = &result.outcome else { panic!("not a success: {result:?}") };
    let Some(proto::data::Value::InlineJson(seen)) = &success.outputs[0].value else { panic!("not inline") };
    let seen: Value = serde_json::from_str(seen).unwrap();
    assert_eq!(seen["rows"][2], json!([2, "row 2 ☃", "2026-01-03"]));

    let script = r#"cp "$OSTRO_IN/rows" "$OSTRO_OUT/copy"; echo copied
        printf '%s' '{"outputs": {"return": {"file": "copy", "schema": {}}}}' > "$OSTRO_OUT/manifest.json""#;
    let copies = passing(command_of(script), true, vec![referred("rows", &table)]);
    let copy = stored_of(&ran(&mut link, token(3), copies).await);
    assert_eq!(copy.size, table.size);
    assert_eq!(read(object_file(&directory, &copy)), rows);

    assert!(agent.terminate().success());
    assert_eq!(read(log_file(&directory, 3)), "copied\n");
    assert!(log_file(&directory, 1).exists() && log_file(&directory, 2).exists(), "a log was not kept");
    let mut objects = [object_file(&directory, &table), object_file(&directory, &copy)];
    objects.sort();
    let left: Vec<_> = listing(&directory.join("a/objects"));
    assert_eq!(left.iter().map(|name| directory.join("a/objects").join(name)).collect::<Vec<_>>(), objects);
    drop(std::fs::remove_dir_all(directory));
}

/// An accepted object changes only if a process writes to its file by the path. Its reader then fails as the task's
/// own, with a retry, as it does under a store that lost it, and says nothing of where the file is.
#[tokio::test]
async fn a_local_object_that_is_gone_or_written_over_fails_its_reader_as_the_tasks_own_with_retry() {
    let Some(python) = test_python() else { return };
    let (directory, _leader, agent, mut link) = real("lostlocal", &python, &[LOCAL]).await;
    let stored = stored_of(&ran(&mut link, token(1), passing(of_flows("runner_tasks:gives_ref"), true, vec![])).await);
    let file = object_file(&directory, &stored);
    assert_eq!(read(file.clone()), "[1,2,3]");
    let mut run = 1;
    for (left, expected) in [
        (Some("[1,2,3,4]"), "storage gave more than 7 bytes of input `values`, whose reference says 7"),
        (Some("[1]"), "storage gave 3 bytes of input `values`, whose reference says 7"),
        (None, "storage failed the download of input `values`: status 404"),
    ] {
        match left {
            Some(text) => std::fs::write(&file, text).unwrap(),
            None => std::fs::remove_file(&file).unwrap(),
        }
        run += 1;
        let reads = passing(of_flows("runner_tasks:sums"), false, vec![referred("values", &stored)]);
        let result = ran(&mut link, token(run), reads).await;
        assert_eq!(failure(&result), Some((true, false)), "{result:?}");
        assert_eq!(reason(&result), expected);
    }
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

/// Files for values are no place for logs: without `OSTRO_KEEP_LOGS` no attempt has one of its own.
#[tokio::test]
async fn with_local_storage_alone_an_output_never_written_is_the_tasks_failure_and_no_log_is_asked_for() {
    let mut rig = rig("localalone", &[LOCAL]).await;
    let (mut task, _, _) = rig.prepare(1, writes_table(), "sleep 344", 1).await;
    rig.start(1, &mut task).await;
    task.say(&json!({"write_url": {"output": TABLE}})).await;
    let url = task.hear().await;
    assert!(url["write_url"]["url"].as_str().unwrap().starts_with("file:///"), "{url}");
    task.say(&json!({"result": {"outputs": [{"name": TABLE, "schema": {}}]}})).await;
    let result = rig.link.result().await;
    assert_eq!(failure(&result), Some((false, false)));
    assert_eq!(reason(&result), format!("output `{TABLE}` was not written"));
    rig.link.say(EPOCH, assign(2, writes_table())).await;
    let mut fork = rig.host.hear().await;
    assert!(fork["fork"]["id"].take().is_string());
    assert_eq!(fork, json!({"fork": {"id": null, "entrypoint": "module:function"}}));
}

/// Every file under `directory`, by its path within it.
fn listing(directory: &Path) -> Vec<PathBuf> {
    let found = files(directory).into_iter();
    let mut paths: Vec<_> = found.map(|(path, _)| path.strip_prefix(directory).unwrap().to_owned()).collect();
    paths.sort();
    paths
}

/// An agent that watches its standard input, with a running task that ignores the soft signal and has a process in a
/// session of its own, and a prepared one; stopped by `stop`. What is left in its directory, and what the next agent
/// says of its attempts.
async fn stopped_by(
    name: &str,
    stop: impl FnOnce(&mut Agent) -> std::process::ExitStatus,
) -> (Vec<PathBuf>, Vec<(i64, proto::Phase)>) {
    let grace = Duration::from_secs(1);
    let env = [STOP_WITH_STDIN, ("OSTRO_KILL_AFTER_MS", "1000")];
    let mut rig = rig_fed(name, &env, &[], Stdio::piped()).await;
    let stubborn = format!("trap '' TERM; {FAMILY}");
    let (mut task, mut pids, _) = rig.prepare(1, work(60_000), &stubborn, 4).await;
    rig.start(1, &mut task).await;
    let (_prepared_task, prepared, _) = rig.prepare(2, work(60_000), "sleep 332", 1).await;
    pids.extend(prepared);
    assert_eq!(living(&pids), pids);
    let asked = Instant::now();
    let status = stop(&mut rig.agent);
    let took = asked.elapsed();
    assert!(status.success(), "{status}");
    assert_eq!(living(&pids), Vec::<u32>::new(), "outlived the agent");
    assert!(took >= grace && took < grace + KILL_ALLOWANCE, "{took:?}");
    let left = listing(&rig.directory.join("a"));
    rig.restart();
    rig.link = rig.leader.link().await;
    (left, phases(&rig.link.up))
}

#[tokio::test]
async fn the_end_of_stdin_ends_every_task_and_the_agent() {
    let by_stdin = stopped_by("stdinend", |agent| {
        agent.close_stdin();
        agent.ended("the end of its standard input")
    })
    .await;
    // As SIGTERM does, which also stops it while its standard input is open.
    let by_sigterm = stopped_by("stdinterm", Agent::terminate).await;
    assert_eq!(by_stdin, by_sigterm);
    assert_eq!(by_stdin.1, [(1, proto::Phase::Finished)], "the running task is not reported failed");
}

#[tokio::test]
async fn the_end_of_stdin_stops_an_agent_that_reaches_no_server_and_its_runner_host() {
    let directory = directory("stdinhost");
    let started = directory.join("runner-pid");
    let command = format!("echo $$ > {}; sleep 333 & wait", started.display());
    let env = [STOP_WITH_STDIN];
    let command = ["sh", "-c", &command];
    let mut agent = Agent::start_fed(&directory, &["http://127.0.0.1:1"], &env, &command, Stdio::piped());
    let runner = runner_tree(&started).await;
    let _pids = Pids(runner.clone());
    agent.close_stdin();
    let status = agent.ended("the end of its standard input");
    assert!(status.success(), "{status}");
    assert_eq!(living(&runner), Vec::<u32>::new(), "outlived the agent");
    drop(std::fs::remove_dir_all(directory));
}

/// Reading a directory fails: a failure to read is taken for the end.
#[tokio::test]
async fn a_read_error_on_stdin_stops_the_agent_as_its_end_does() {
    let directory = directory("stdinerror");
    let unreadable = std::fs::File::open(&directory).unwrap();
    let server = ["http://127.0.0.1:1"];
    let mut agent = Agent::start_fed(&directory, &server, &[STOP_WITH_STDIN], &[], unreadable.into());
    let status = agent.ended("a standard input it cannot read");
    assert!(status.success(), "{status}");
    drop(std::fs::remove_dir_all(directory));
}

/// Refused like any other setting that is not what its rule says, and with object storage kept logs, for under it each
/// log is removed once it is stored, and local storage, which would be a second place for the same values.
#[tokio::test]
async fn a_setting_that_is_neither_yes_nor_unset_and_kept_logs_with_storage_are_refused_at_start() {
    let values = ["http://127.0.0.1:9", "bucket", "us-east-1", "key", "secret"];
    let mut kept_and_stored: Vec<_> = ostro_blob::VARIABLES.into_iter().zip(values).collect();
    let mut both_storages = kept_and_stored.clone();
    kept_and_stored.push(KEEP);
    both_storages.push(LOCAL);
    let refused = [
        ("OSTRO_KEEP_LOGS", vec![("OSTRO_KEEP_LOGS", "true")]),
        ("OSTRO_STOP_WITH_STDIN", vec![("OSTRO_STOP_WITH_STDIN", "no")]),
        ("OSTRO_LOCAL_STORAGE", vec![("OSTRO_LOCAL_STORAGE", "true")]),
        // By the refusal's own words: a store that does not answer the probe is an error too.
        ("OSTRO_KEEP_LOGS is for an agent without object storage", kept_and_stored),
        ("OSTRO_LOCAL_STORAGE is for an agent without object storage: leave it or OSTRO_S3_* unset", both_storages),
        // Any one of them: it says that a store was meant.
        ("OSTRO_LOCAL_STORAGE is for an agent without object storage", vec![LOCAL, ("OSTRO_S3_BUCKET", "bucket")]),
    ];
    for (number, (named, env)) in refused.into_iter().enumerate() {
        let directory = directory(&format!("notyes{number}"));
        let mut agent = Agent::start(&directory, &["http://127.0.0.1:1"], &env, &[]);
        let status = agent.ended(&format!("{env:?}"));
        assert!(!status.success(), "{env:?}");
        let said = read(directory.join("agent.log"));
        assert!(said.contains(named), "{said}");
        drop(std::fs::remove_dir_all(directory));
    }
}

/// Runs the agent, its arguments after the first, as a shell's `&` leaves it: in a process group of its own, in a
/// session whose terminal is its standard input. Its log goes to the first argument. Once it has started it is sent
/// SIGTERM; its exit status is this program's, 99 if it had to be killed.
const ON_A_TERMINAL: &str = r#"
import os, pathlib, pty, subprocess, sys, time

pid, _terminal = pty.fork()
if pid == 0:
    log = pathlib.Path(sys.argv[1])
    agent = subprocess.Popen(sys.argv[2:], process_group=0, stderr=log.open("ab"))
    deadline = time.monotonic() + 10
    while agent.poll() is None and "started" not in log.read_text() and time.monotonic() < deadline:
        time.sleep(0.02)
    agent.terminate()
    try:
        os._exit(agent.wait(10))
    except subprocess.TimeoutExpired:
        agent.kill()
        agent.wait()
        os._exit(99)
sys.exit(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))
"#;

/// An agent that reads its terminal from the background is suspended whole, and SIGTERM no longer ends it: with the
/// setting a terminal is refused at start. Without it the same start runs and ends as ever.
#[test]
fn a_terminal_as_standard_input_is_refused_where_its_end_is_to_stop_the_agent() {
    let Some(python) = test_python() else { return };
    for (name, setting, code) in [("tty", "yes", 1), ("ttyoff", "", 0)] {
        let directory = directory(name);
        let log = directory.join("agent.log");
        let mut command = Command::new(&python);
        command.args(["-c", ON_A_TERMINAL]).arg(&log).arg(env!("CARGO_BIN_EXE_ostro-agent"));
        command.env("OSTRO_AGENT_DIR", directory.join("a")).env("OSTRO_AGENT", "a1");
        command.env("OSTRO_SERVERS", "http://127.0.0.1:1").env("OSTRO_STOP_WITH_STDIN", setting);
        let status = command.env_remove("OSTRO_KEEP_LOGS").stdin(Stdio::null()).status().unwrap();
        let said = read(log);
        assert_eq!(status.code(), Some(code), "{said}");
        let refused = said.contains("OSTRO_STOP_WITH_STDIN: standard input is a terminal; give the agent a pipe");
        assert_eq!(refused, !setting.is_empty(), "{said}");
        drop(std::fs::remove_dir_all(directory));
    }
}

/// While the agent starts, here waiting for a process of the agent before, the two stops differ: SIGTERM kills it
/// outright, and an end of input waits until it has started and then stops it.
#[tokio::test]
async fn while_the_agent_starts_sigterm_kills_it_and_an_end_of_input_waits_until_it_has_started() {
    use std::os::unix::process::ExitStatusExt as _;

    let directory = directory("stdinearly");
    std::fs::create_dir_all(directory.join("a/logs")).unwrap();
    let mut pids = Pids::default();
    let holder = holder(&log_file(&directory, 1), "371", &mut pids).await;
    let server = ["http://127.0.0.1:1"];
    let start = || Agent::start_fed(&directory, &server, &[STOP_WITH_STDIN], &[], Stdio::piped());

    let mut agent = start();
    sleep(Duration::from_secs(1)).await;
    assert_eq!(agent.terminate().signal(), Some(15));

    let mut agent = start();
    agent.close_stdin();
    sleep(Duration::from_secs(1)).await;
    assert!(agent.child.as_mut().unwrap().try_wait().unwrap().is_none(), "did not wait for the process");
    assert!(Command::new("kill").args(["-9", &holder.to_string()]).status().unwrap().success());
    let status = agent.ended("the end of its standard input");
    assert!(status.success(), "{status}");
    drop(std::fs::remove_dir_all(directory));
}

/// Whichever comes first, the other arrives while the tasks are being ended and changes nothing.
#[tokio::test]
async fn an_end_of_input_and_sigterm_together_are_one_stop() {
    for (name, input_first) in [("bothinput", true), ("bothterm", false)] {
        let env = [STOP_WITH_STDIN, ("OSTRO_KILL_AFTER_MS", "1000")];
        let mut rig = rig_fed(name, &env, &[], Stdio::piped()).await;
        let (mut task, pids, _) = rig.prepare(1, work(60_000), "trap '' TERM; sleep 334 & wait", 2).await;
        rig.start(1, &mut task).await;
        let id = rig.agent.child.as_ref().unwrap().id().to_string();
        let sigterm = || assert!(Command::new("kill").args(["-TERM", &id]).status().unwrap().success());
        if input_first {
            rig.agent.close_stdin();
        } else {
            sigterm();
        }
        logged(&rig.directory, "stopping: ending every task").await;
        if input_first {
            sigterm();
        } else {
            rig.agent.close_stdin();
        }
        let status = rig.agent.ended("an end of input and SIGTERM");
        assert!(status.success(), "{status}");
        assert_eq!(living(&pids), Vec::<u32>::new(), "outlived the agent");
    }
}

#[tokio::test]
async fn the_end_of_stdin_ends_a_running_task_of_the_real_runner_host_and_the_host() {
    let Some(python) = test_python() else { return };
    let env = [STOP_WITH_STDIN, ("OSTRO_COMMANDS", "sh")];
    let (directory, _leader, mut agent, mut link) = real_fed("stdinreal", &python, &env, Stdio::piped()).await;
    let up = directory.join("up");
    let script = format!("trap '' TERM; sleep 335 & touch '{}'; wait", up.display());
    let assigned = proto::Assign { token: Some(token(1)), work: Some(command_of(&script)) };
    link.say(EPOCH, to_agent::Message::Assign(assigned)).await;
    assert_eq!(link.accepted().await, token(1));
    link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    let deadline = Instant::now() + WAIT;
    while !up.exists() {
        assert!(Instant::now() < deadline, "the command did not start");
        sleep(Duration::from_millis(20)).await;
    }
    // The agent, its runner host, the task process, the shell and its child.
    let all = tree(agent.child.as_ref().unwrap().id());
    assert!(all.len() >= 5, "{all:?}");
    let _pids = Pids(all[1..].to_vec());
    agent.close_stdin();
    let status = agent.ended("the end of its standard input");
    assert!(status.success(), "{status}");
    assert_eq!(living(&all), Vec::<u32>::new(), "outlived the agent");
    // The runner host ends its tasks too once the agent is gone: this is that the agent itself set about it.
    logged(&directory, "stopping: ending every task").await;
    drop(std::fs::remove_dir_all(directory));
}

// Published code.

const CODE: (&str, &str) = ("OSTRO_CODE", "yes");

/// An agent that may run published code, unless `allowed` says otherwise, on a bucket of the test's own behind
/// `Between`. The bucket's name comes with it.
async fn coding(name: &str, store: &(String, String, String), more: &[(&str, &str)]) -> (Rig, Between, String) {
    let between = Between::start(&store.0).await;
    let bucket = bucket(store, name, true);
    let env = settings_of(store, &between.endpoint, &bucket);
    let mut env = borrowed(&env);
    env.extend(more);
    let rig = rig(name, &env).await;
    (rig, between, bucket)
}

/// Stores `bytes` where the code of digest `digest` belongs.
async fn store_code(store: &(String, String, String), bucket: &str, digest: &str, bytes: &[u8]) {
    let storage = testing::real(store, bucket);
    storage.put(&code_key(digest), bytes.to_vec(), std::time::SystemTime::now()).await.unwrap();
}

/// Removes the newest code of that digest from the store for good, so that large code does not pile up in it.
fn unstore(store: &(String, String, String), bucket: &str, digest: &str) {
    let url = format!("{}/{bucket}/{}", store.0, code_key(digest));
    let head = String::from_utf8(signed(store, &["-I", &url]).1).unwrap();
    let mut headers = head.lines().filter_map(|line| line.split_once(": "));
    let version = headers.find(|(name, _)| name.eq_ignore_ascii_case("x-amz-version-id")).unwrap().1.trim();
    assert_eq!(signed(store, &["-X", "DELETE", &format!("{url}?versionId={version}")]).0, 204, "{digest} stays");
}

/// A task of a version whose image is `image`.
fn of_image(image: &str) -> proto::Work {
    proto::Work { image: image.into(), ..work(60_000) }
}

/// A task of the version whose packed code has the digest `digest`.
fn of_code(digest: &str) -> proto::Work {
    of_image(&format!("code:sha256:{digest}"))
}

/// Where the agent keeps the code of that digest.
fn code_file(rig: &Rig, digest: &str) -> PathBuf {
    rig.directory.join(format!("a/code/{digest}.zip"))
}

/// The files in the agent's `code/`.
fn kept_code(rig: &Rig) -> Vec<PathBuf> {
    listing(&rig.directory.join("a/code"))
}

/// The attempt is accepted and fails on `Start` as the platform's, with a retry, and nothing was forked for it: why.
async fn refused_as_the_platforms(rig: &mut Rig, run: i64, work: proto::Work) -> String {
    let image = work.image.clone();
    let result = ran(&mut rig.link, token(run), work).await;
    assert_eq!(failure(&result), Some((true, true)), "{image}: {result:?}");
    rig.link.say(EPOCH, to_agent::Message::Settled(token(run))).await;
    assert!(rig.host.hear_within(Duration::from_millis(100)).await.is_none(), "{image}: forked");
    reason(&result).to_owned()
}

fn mode(path: &Path) -> u32 {
    std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(path).unwrap().permissions()) & 0o777
}

/// Attempts of one version share one GET, whether they wait for it or come after it. A command task runs a program of
/// the worker's image, so its flow's code is nothing to it.
#[tokio::test]
async fn code_is_fetched_once_and_each_attempt_gets_its_versions() {
    let Some(store) = store() else { return };
    let (mut rig, between, bucket) = coding("codeonce", &store, &[CODE, ("OSTRO_COMMANDS", "square")]).await;
    let digests = [&b"one version"[..], b"another version"].map(sha256);
    store_code(&store, &bucket, &digests[0], b"one version").await;
    store_code(&store, &bucket, &digests[1], b"another version").await;
    let ask = |run: usize| proto::Work { entrypoint: format!("module:f{run}"), ..of_code(&digests[run % 2]) };
    for run in 0..4 {
        rig.link.say(EPOCH, assign(run as i64, ask(run))).await;
    }
    let mut given = HashMap::new();
    for _ in 0..4 {
        let fork = rig.host.hear().await["fork"].take();
        given.insert(fork["entrypoint"].as_str().unwrap().to_owned(), fork["code"].as_str().map(PathBuf::from));
    }
    rig.link.say(EPOCH, assign(4, ask(4))).await;
    given.insert("module:f4".into(), rig.host.hear().await["fork"]["code"].as_str().map(PathBuf::from));
    for run in 0..5 {
        let expected = code_file(&rig, &digests[run % 2]);
        assert_eq!(given[&format!("module:f{run}")], Some(expected), "attempt {run}");
    }
    let mut keys = digests.each_ref().map(|digest| code_key(digest));
    keys.sort();
    assert_eq!(between.code_asked(), keys, "not each once");

    assert_eq!(std::fs::read(code_file(&rig, &digests[0])).unwrap(), b"one version");
    assert_eq!(kept_code(&rig).len(), 2, "more than the two files stay");
    assert_eq!((mode(&code_file(&rig, &digests[0])), mode(&rig.directory.join("a/code"))), (0o400, 0o700));

    let entrypoint = r#"{"command": ["square"]}"#.to_owned();
    let command = proto::Work { kind: proto::Kind::Container.into(), entrypoint, ..of_code(&sha256(b"not stored")) };
    rig.link.say(EPOCH, assign(5, command)).await;
    let fork = rig.host.hear().await;
    assert_eq!((fork["fork"]["entrypoint"].is_string(), fork["fork"].get("code")), (true, None), "{fork}");
    assert_eq!(between.code_asked().len(), 2, "fetched for a command task");
}

/// Neither other bytes nor more than code may have is run or kept, whether there was a good file before or not.
#[tokio::test]
async fn code_that_is_not_what_its_digest_says_never_runs() {
    let Some(store) = store() else { return };
    let (mut rig, _between, bucket) = coding("codeother", &store, &[CODE]).await;
    let digest = sha256(b"what was published");
    let other = format!("the code under {digest} in the bucket is not what its digest says");
    store_code(&store, &bucket, &digest, b"what was tampered").await;
    assert_eq!(refused_as_the_platforms(&mut rig, 1, of_code(&digest)).await, other);
    assert_eq!(kept_code(&rig), [] as [PathBuf; 0]);

    let large = vec![b'x'; MOST_CODE_BYTES + 1];
    let long = sha256(&large);
    store_code(&store, &bucket, &long, &large).await;
    let said = refused_as_the_platforms(&mut rig, 2, of_code(&long)).await;
    assert_eq!(
        said,
        format!("the code under {long} in the bucket is longer than the 8388608 bytes that code may have")
    );
    assert_eq!(kept_code(&rig), [] as [PathBuf; 0]);

    unstore(&store, &bucket, &long);

    // A good one was fetched; then neither the file nor the object is what it was.
    store_code(&store, &bucket, &digest, b"what was published").await;
    rig.fork(3, of_code(&digest)).await;
    store_code(&store, &bucket, &digest, b"what was tampered").await;
    std::fs::remove_file(code_file(&rig, &digest)).unwrap();
    std::fs::write(code_file(&rig, &digest), b"what a task wrote").unwrap();
    assert_eq!(refused_as_the_platforms(&mut rig, 4, of_code(&digest)).await, other);
    assert_eq!(kept_code(&rig), [] as [PathBuf; 0]);
}

/// Eight digests are fetched at once. Those past them wait for a place, and get it when one of the eight is done.
#[tokio::test]
async fn code_of_more_versions_than_are_fetched_at_once_is_all_fetched() {
    let Some(store) = store() else { return };
    let (mut rig, between, bucket) = coding("codemany", &store, &[CODE]).await;
    let digests: Vec<String> = (0..12).map(|n| sha256(format!("version {n}").as_bytes())).collect();
    for (n, digest) in digests.iter().enumerate() {
        store_code(&store, &bucket, digest, format!("version {n}").as_bytes()).await;
    }
    between.way.send_replace(Way::Held("/code/"));
    for (run, digest) in (1..).zip(&digests) {
        rig.link.say(EPOCH, assign(run, of_code(digest))).await;
    }
    let deadline = Instant::now() + WAIT;
    while between.code_asked().len() < 8 {
        assert!(Instant::now() < deadline, "asked for {:?} only", between.code_asked());
        sleep(Duration::from_millis(20)).await;
    }
    sleep(Duration::from_millis(300)).await;
    assert_eq!(between.code_asked().len(), 8, "more at once than the open files are counted for");
    between.way.send_replace(Way::Open);
    let mut forked = Vec::new();
    for _ in &digests {
        forked.push(rig.host.hear().await["fork"]["code"].as_str().unwrap().to_owned());
    }
    let mut expected: Vec<_> = digests.iter().map(|digest| code_file(&rig, digest).display().to_string()).collect();
    forked.sort();
    expected.sort();
    assert_eq!(forked, expected);
}

/// The most that code may have is taken.
#[tokio::test]
async fn code_of_the_most_bytes_is_fetched_and_run() {
    let Some(store) = store() else { return };
    let (mut rig, _between, bucket) = coding("codemost", &store, &[CODE]).await;
    let most = vec![b'x'; MOST_CODE_BYTES];
    let digest = sha256(&most);
    store_code(&store, &bucket, &digest, &most).await;
    rig.fork(1, of_code(&digest)).await;
    assert!(std::fs::read(code_file(&rig, &digest)).unwrap() == most);
    unstore(&store, &bucket, &digest);
}

#[tokio::test]
async fn code_that_nobody_stored_is_the_platforms_failure() {
    let Some(store) = store() else { return };
    let (mut rig, _between, _) = coding("codenone", &store, &[CODE]).await;
    let digest = sha256(b"never stored");
    let said = refused_as_the_platforms(&mut rig, 1, of_code(&digest)).await;
    assert_eq!(said, format!("the bucket holds no code under {digest}"));
    assert_eq!(kept_code(&rig), [] as [PathBuf; 0]);
}

/// The leader hears nothing of an attempt whose code cannot be had, takes it back at its accept deadline and spends no
/// retry on it.
#[tokio::test]
async fn a_store_that_is_away_costs_the_task_nothing() {
    let Some(store) = store() else { return };
    let (mut rig, between, bucket) = coding("codeaway", &store, &[CODE, ("OSTRO_ACCEPT_MS", "3000")]).await;
    let digest = sha256(b"some code");
    store_code(&store, &bucket, &digest, b"some code").await;
    between.way.send_replace(Way::Closed);
    rig.link.say(EPOCH, assign(1, of_code(&digest))).await;
    let heard = rig.link.during(Duration::from_millis(3_500)).await;
    assert!(heard.is_empty(), "told the leader something: {heard:?}");
    assert!(rig.host.hear_within(Duration::from_millis(100)).await.is_none(), "forked without its code");
    logged(&rig.directory, "discarded: it was not prepared in time").await;
    assert!(rig.reconnect().await.is_empty(), "still holds it");

    between.way.send_replace(Way::Open);
    let (mut task, _, _) = rig.prepare(2, of_code(&digest), "sleep 371", 1).await;
    assert!(rig.start(2, &mut task).await.get("start").is_some());
}

/// One that is away for less than the preparing deadline is not noticed at all. The log says why the code is not there,
/// and neither it nor anything else that the agent writes holds the secret or a signature.
#[tokio::test]
async fn a_store_that_comes_back_in_time_is_asked_again() {
    let Some(store) = store() else { return };
    let (mut rig, between, bucket) = coding("codeback", &store, &[CODE]).await;
    let digest = sha256(b"some code");
    store_code(&store, &bucket, &digest, b"some code").await;
    between.way.send_replace(Way::Closed);
    rig.link.say(EPOCH, assign(1, of_code(&digest))).await;
    logged(&rig.directory, "cannot fetch code").await;
    between.way.send_replace(Way::Open);
    assert_eq!(rig.host.hear().await["fork"]["code"], json!(code_file(&rig, &digest)));
    for (path, text) in files(&rig.directory) {
        assert!(!text.contains(store.2.as_str()), "{} holds the secret", path.display());
        assert!(!text.contains("Signature="), "{} holds a signature", path.display());
    }
}

/// Nothing of published code runs before `Start`, so a process of it that is late is not the task's doing: the store
/// may have had most of the time. Compare `an_attempt_not_ready_in_time_fails_as_the_tasks_own_on_start`.
#[tokio::test]
async fn an_attempt_of_published_code_that_is_not_ready_in_time_is_dropped() {
    let Some(store) = store() else { return };
    let (mut rig, _between, bucket) = coding("codelate", &store, &[CODE, ("OSTRO_ACCEPT_MS", "3000")]).await;
    let digest = sha256(b"some code");
    store_code(&store, &bucket, &digest, b"some code").await;
    let id = rig.fork(1, of_code(&digest)).await;
    let (root, pids) = spawn("sleep 372", 1, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    assert!(all_dead(&pids, WAIT).await, "its process was left");
    let heard = rig.link.during(Duration::from_millis(300)).await;
    assert!(heard.is_empty(), "told the leader something: {heard:?}");
    assert!(rig.reconnect().await.is_empty(), "still holds it");
}

/// Only a leader from before the features sends such work.
#[tokio::test]
async fn published_code_does_not_run_where_the_operator_did_not_allow_it() {
    let Some(store) = store() else { return };
    let (mut rig, between, bucket) = coding("codeoff", &store, &[]).await;
    let digest = sha256(b"some code");
    store_code(&store, &bucket, &digest, b"some code").await;
    let said = refused_as_the_platforms(&mut rig, 1, of_code(&digest)).await;
    assert_eq!(said, "this worker does not run code that is published: its operator allows it with OSTRO_CODE");
    assert_eq!(between.code_asked(), [] as [String; 0]);
    assert!(!rig.directory.join("a/code").exists());
}

/// The text of an image becomes a key and a path only if it is a digest.
#[tokio::test]
async fn an_image_that_says_code_and_names_no_digest_is_refused_and_nothing_is_asked_for() {
    let Some(store) = store() else { return };
    let (mut rig, between, _) = coding("codeform", &store, &[CODE]).await;
    let digest = sha256(b"some code");
    let short = &digest[1..];
    for (run, rest) in (1..).zip([
        String::new(),
        "sha256:".into(),
        digest.clone(),
        format!("sha512:{digest}"),
        format!("sha256:{short}"),
        format!("sha256:{digest}0"),
        format!("sha256:{}", digest.to_uppercase()),
        format!("sha256:../{}", &digest[3..]),
        format!("sha256:{short}\n"),
    ]) {
        let image = format!("code:{rest}");
        let said = refused_as_the_platforms(&mut rig, run, of_image(&image)).await;
        let expected = format!(
            "this flow's image, {image:?}, names no code: it is not `code:sha256:` and 64 lower-case hex digits"
        );
        assert_eq!(said, expected);
    }
    // It may be nearly as long as a flow may be.
    let said = refused_as_the_platforms(&mut rig, 20, of_image(&format!("code:{}", "é".repeat(5_000)))).await;
    assert!(said.len() < 400, "{said}");
    assert_eq!((between.code_asked(), kept_code(&rig)), (vec![], vec![]));
}

/// An empty image is that of a leader from before the field.
#[tokio::test]
async fn an_assignment_without_an_image_runs_as_before_where_code_is_shipped() {
    let Some(store) = store() else { return };
    let (mut rig, between, _) = coding("codeplain", &store, &[CODE]).await;
    for (run, image) in [(1, ""), (2, "registry.example/flows@sha256:1"), (3, "local")] {
        rig.link.say(EPOCH, assign(run, of_image(image))).await;
        let fork = rig.host.hear().await;
        assert_eq!((&fork["fork"]["entrypoint"], fork["fork"].get("code")), (&json!("module:function"), None));
    }
    assert_eq!(between.code_asked(), [] as [String; 0]);
}

/// The words are the core's own: the leader gives packed code and secrets only to agents that said exactly them. That of
/// secrets comes once there is a runner host that knows them too.
#[tokio::test]
async fn an_agent_says_the_feature_only_where_its_operator_allowed_it() {
    let Some(store) = store() else { return };
    let files = secret_files("codesaid", &[]);
    let [secrets, directory] = files.env();
    let (mut rig, _between, _) = coding("codesaid", &store, &[CODE, secrets, directory]).await;
    assert_eq!(rig.link.up.features, [ostro_core::ir::CODE]);
    rig.reconnect().await;
    assert_eq!(rig.link.up.features, [ostro_core::ir::CODE, ostro_core::ir::SECRETS], "not said to the next leader");
    drop(rig);
    let (rig, _between, _) = coding("codeunsaid", &store, &[]).await;
    assert_eq!(rig.link.up.features, [] as [String; 0]);
}

/// What an agent that does not start with these settings says.
fn refused_at_start(name: &str, env: &[(&str, &str)]) -> String {
    let directory = directory(name);
    let mut agent = Agent::start(&directory, &["http://127.0.0.1:1"], env, &[]);
    assert!(!agent.ended("its settings").success(), "{env:?}");
    let said = read(directory.join("agent.log"));
    drop(std::fs::remove_dir_all(directory));
    said
}

/// Files of this machine are no bucket either: nobody publishes to them.
#[test]
fn the_setting_needs_a_bucket() {
    for (name, env) in [("codenos3", vec![CODE]), ("codelocal", vec![CODE, LOCAL])] {
        let said = refused_at_start(name, &env);
        assert!(said.contains("OSTRO_CODE needs the bucket that code is published to: set OSTRO_S3_*"), "{said}");
    }
}

/// Without this its every fetch would count as an outage for as long as the keys stay so, and the tasks would go round.
/// Waiting for the agent to end holds up a thread, and what stands before the store needs another.
#[tokio::test(flavor = "multi_thread")]
async fn an_agent_that_may_not_read_published_code_does_not_start() {
    let Some(store) = store() else { return };
    let between = Between::start(&store.0).await;
    between.way.send_replace(Way::Forbidden("/code/"));
    let env = settings_of(&store, &between.endpoint, &bucket(&store, "codeforbidden", true));
    let mut env = borrowed(&env);
    let directory = directory("codeforbidden");
    let mut leader = Leader::start().await;
    let agent = Agent::start(&directory, &[&leader.address], &env, &[]);
    leader.link().await;
    drop(agent);
    drop(std::fs::remove_dir_all(directory));

    env.push(CODE);
    let said = refused_at_start("codeforbidden", &env);
    assert!(said.contains("OSTRO_CODE") && said.contains("it answered 403"), "{said}");
}

/// A host that says no number may be from before packed code: it would skip `code` and run a module of its own under
/// the same entrypoint. Without the setting it is taken (`a_host_is_taken_if_it_speaks_the_agents_runner_protocol_...`).
#[tokio::test]
async fn a_host_that_says_no_number_is_refused_where_published_code_runs() {
    let Some(store) = store() else { return };
    let (bucket, env) = storage_env(&store, "codesilent");
    let mut env = borrowed(&env);
    env.push(CODE);
    let digest = sha256(b"some code");
    store_code(&store, &bucket, &digest, b"some code").await;
    let directory = directory("codesilent");
    let mut leader = Leader::start().await;
    let agent = Agent::start(&directory, &[&leader.address], &env, &[]);
    let mut link = leader.link().await;
    link.say(EPOCH, assign(1, of_code(&digest))).await;
    let mut silent = Line::connect(&agent.socket()).await;
    silent.say(&json!({"host": {}})).await;
    let told = timeout(WAIT, silent.read.next_line()).await.expect("left waiting").unwrap();
    assert_eq!(told, None, "it was taken");
    logged(&directory, "the ostro package beside this agent is older than published code needs (OSTRO_CODE)").await;
    let mut host = host(&agent).await;
    assert_ne!(link.room().await, 0, "one that says its number was not taken");
    assert!(host.hear().await["fork"]["code"].as_str().unwrap().contains(&digest));
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
}

#[test]
fn a_setting_that_is_neither_yes_nor_absent_is_refused() {
    for (number, value) in ["no", "true", "1", "YES"].into_iter().enumerate() {
        let said = refused_at_start(&format!("codenot{number}"), &[("OSTRO_CODE", value)]);
        assert!(said.contains(&format!("OSTRO_CODE is `yes` or not set, not `{value}`")), "{said}");
    }
}

/// Not even one that is as it should be: a task of the agent before may have written it, or still be about to.
#[tokio::test]
async fn a_restarted_agent_does_not_use_the_file_it_finds() {
    let Some(store) = store() else { return };
    let (mut rig, between, bucket) = coding("coderestart", &store, &[CODE]).await;
    let digest = sha256(b"some code");
    store_code(&store, &bucket, &digest, b"some code").await;
    rig.fork(1, of_code(&digest)).await;
    std::fs::write(rig.directory.join("a/code/left"), "over").unwrap();
    let env = settings_of(&store, &between.endpoint, &bucket);
    let mut env = borrowed(&env);
    env.push(CODE);
    rig.next_agent(&env).await;
    assert_eq!(kept_code(&rig), [] as [PathBuf; 0], "not emptied");
    rig.fork(2, of_code(&digest)).await;
    assert_eq!(between.code_asked(), [code_key(&digest), code_key(&digest)]);
}

/// Tasks run as the agent's user, so the file may be anything by the time the next attempt needs it.
#[tokio::test]
async fn a_file_that_was_changed_under_the_agent_is_fetched_again_before_it_is_used() {
    let Some(store) = store() else { return };
    let (mut rig, between, bucket) = coding("codechanged", &store, &[CODE]).await;
    let digest = sha256(b"some code");
    store_code(&store, &bucket, &digest, b"some code").await;
    rig.fork(1, of_code(&digest)).await;
    let file = code_file(&rig, &digest);
    let elsewhere = rig.directory.join("elsewhere");
    std::fs::write(&elsewhere, b"some code").unwrap();
    let changes: [(&str, &dyn Fn()); 5] = [
        ("other bytes", &|| std::fs::write(&file, b"same size").unwrap()),
        ("more bytes", &|| std::fs::write(&file, b"some code, and more").unwrap()),
        ("nothing", &|| {}),
        // The bytes are right, but whoever made the link decides what they are next.
        ("a link", &|| std::os::unix::fs::symlink(&elsewhere, &file).unwrap()),
        // Opened, it would never answer.
        ("a pipe", &|| assert!(Command::new("mkfifo").arg(&file).status().unwrap().success())),
    ];
    for (run, (what, change)) in (2..).zip(changes) {
        std::fs::remove_file(&file).unwrap();
        change();
        rig.fork(run, of_code(&digest)).await;
        assert_eq!(between.code_asked().len() as i64, run, "{what}: not fetched again");
        assert!(file.symlink_metadata().unwrap().is_file(), "{what}: stayed");
        assert_eq!(std::fs::read(&file).unwrap(), b"some code", "{what}");
    }
}

#[tokio::test]
async fn ending_does_not_wait_for_a_fetch() {
    let Some(store) = store() else { return };
    let (mut rig, between, bucket) = coding("codeending", &store, &[CODE]).await;
    let digest = sha256(b"some code");
    store_code(&store, &bucket, &digest, b"some code").await;
    between.way.send_replace(Way::Unanswered("/code/"));
    rig.link.say(EPOCH, assign(1, of_code(&digest))).await;
    timeout(WAIT, between.kept.notified()).await.expect("the agent did not ask for the code");
    let stopping = Instant::now();
    let status = rig.agent.terminate();
    let took = stopping.elapsed();
    assert!(status.success(), "{status}");
    // The request itself is given up after 5 s.
    assert!(took < KILL_AFTER + Duration::from_secs(3), "the stop waited: {took:?}");
}

/// Two versions of one module, packed by the compiler and run by the runner host, which could import a third from its
/// own path: each attempt answers with what its version says.
#[tokio::test]
async fn packed_flows_run_from_the_bucket_with_the_real_runner_host() {
    let (Some(store), Some(python)) = (store(), test_python()) else { return };
    let (bucket, env) = storage_env(&store, "codereal");
    let made = directory("codemade");
    let module = |directory: &Path, word: &str| {
        std::fs::create_dir_all(directory).unwrap();
        std::fs::write(directory.join("shipped_words.py"), format!("WORD = {word:?}\n")).unwrap();
        let flow = "from shipped_words import WORD\n\nfrom ostro import flow, task\n\n\n\
                    @task\ndef say() -> str:\n    return WORD\n\n\n\
                    @flow(namespace=\"n\")\ndef shipped() -> None:\n    say()\n";
        std::fs::write(directory.join("shipped_flow.py"), flow).unwrap();
    };
    let own = made.join("own");
    module(&own, "of the host");
    let path = format!("{SDK}:{}", own.display());
    let mut env = borrowed(&env);
    env.extend([CODE, ("PYTHONPATH", path.as_str())]);
    let mut own = Command::new(&python);
    own.args(["-c", "import shipped_flow; print(shipped_flow.WORD)"]).env("PYTHONPATH", &path);
    let told = own.output().unwrap();
    assert_eq!(String::from_utf8_lossy(&told.stdout), "of the host\n", "{}", String::from_utf8_lossy(&told.stderr));
    let (directory, _leader, agent, mut link) = real("codereal", &python, &env).await;
    for (run, word) in [(1, "of version one"), (2, "of version two"), (3, "of version one")] {
        let (code, out) = (made.join(format!("code{run}")), made.join(format!("out{run}")));
        module(&code, word);
        let mut compile = Command::new(&python);
        compile.args(["-m", "ostro", "compile", "shipped_flow", "--pool", "default", "--code"]).arg(&code);
        let compiled = compile.arg("--out").arg(&out).env("PYTHONPATH", SDK).output().unwrap();
        assert!(compiled.status.success(), "{}", String::from_utf8_lossy(&compiled.stderr));
        let ir: Value = serde_json::from_str(&read(out.join("shipped.json"))).unwrap();
        let image = ir["image"].as_str().unwrap();
        let digest = image.strip_prefix("code:sha256:").unwrap();
        let packed = std::fs::read(out.join(format!("code/{digest}.zip"))).unwrap();
        store_code(&store, &bucket, digest, &packed).await;
        let entrypoint = ir["tasks"][0]["entrypoint"].as_str().unwrap().to_owned();
        assert_eq!(entrypoint, "shipped_flow:say");
        let result = ran(&mut link, token(run), proto::Work { entrypoint, inputs: vec![], ..of_code(digest) }).await;
        let Some(Outcome::Success(success)) = &result.outcome else { panic!("{result:?}") };
        assert_eq!(success.outputs, [inline("return", &json!(word))]);
    }
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
    drop(std::fs::remove_dir_all(made));
}
