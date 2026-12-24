//! The real agent binary, a fake leader that speaks the real protocol, and the test playing the runner over the
//! agent's socket with real processes, so that there are real pids to kill.
#![expect(clippy::unwrap_used, clippy::expect_used, clippy::panic, reason = "a test stops at the first surprise")]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
/// What ending a task's processes may take, soft signal included, with six copies of this suite on one machine.
const KILL_ALLOWANCE: Duration = Duration::from_secs(5);
/// Between the soft signal and the kill: a process that ignores the soft signal lives at least this long after it.
const KILL_AFTER: Duration = Duration::from_millis(300);

// The fake leader.

struct Link {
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
        let mut from = request.into_inner();
        let Some(FromAgent { message: Some(from_agent::Message::Up(up)) }) = from.message().await? else {
            return Err(Status::invalid_argument("the first message must be Up"));
        };
        let (to, messages) = mpsc::channel(1024);
        drop(self.links.send(Link { up, from, to }));
        Ok(Response::new(Box::pin(ReceiverStream::new(messages))))
    }

    async fn put_flow(&self, _: Request<proto::PutFlowRequest>) -> Answer<proto::Done> {
        Err(Status::unimplemented("not in tests"))
    }
    async fn deactivate(&self, _: Request<proto::DeactivateRequest>) -> Answer<proto::Done> {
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
        agent.envs(env.iter().copied()).stdin(Stdio::null()).stderr(log);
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
        let mut child = self.child.take().unwrap();
        assert!(Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
        let deadline = std::time::Instant::now() + WAIT;
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status;
            }
            if std::time::Instant::now() >= deadline {
                drop(child.kill());
                drop(child.wait());
                panic!("the agent did not end on SIGTERM");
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
    host.say(&json!({"host": {}})).await;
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
        outputs: vec![proto::Declared { name: "return".into(), inline: true }],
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
    let directory = directory(name);
    let mut leader = Leader::start().await;
    let agent = Agent::start(&directory, &[&leader.address], env, command);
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
                                    "partition": "2026-12-19", "attempt": 1, "idempotency_key": "f/k/1/t"}});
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
    rig.link.say(EPOCH, assign(1, container)).await;
    assert_eq!(rig.link.accepted().await, token(1));
    rig.link.say(EPOCH, to_agent::Message::Start(token(1))).await;
    assert_eq!(failure(&rig.link.result().await), Some((false, false)), "cannot be run as declared: the task's");
    rig.link.say(EPOCH, to_agent::Message::Settled(token(1))).await;
    assert!(rig.host.hear_within(Duration::from_millis(100)).await.is_none(), "forked for a container");

    let id = rig.fork(2, work(60_000)).await;
    let (root, pids) = spawn("sleep 321", 1, &mut rig.pids).await;
    rig.host.say(&json!({"forked": {"id": id, "pid": root}})).await;
    let mut task = Line::connect(&rig.agent.socket()).await;
    task.say(&json!({"hello": {"id": id}})).await;
    task.say(&json!({"broken": {"reason": "no module named module"}})).await;
    assert_eq!(rig.link.accepted().await, token(2));
    rig.link.say(EPOCH, to_agent::Message::Start(token(2))).await;
    let mut result = rig.link.result().await;
    // The first result may have been sent again before its Settled arrived.
    while result.token == Some(token(1)) {
        result = rig.link.result().await;
    }
    assert!(living(&pids).is_empty(), "reported while its process lives");
    assert_eq!((result.token, failure(&result)), (Some(token(2)), Some((true, false))));
    assert_eq!(reason(&result), "no module named module");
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
    slow.timeout_ms = Some(300);
    let (mut task, pids, _) = rig.prepare(1, slow, "trap '' TERM; sleep 316 & wait", 2).await;
    let started = Instant::now();
    rig.start(1, &mut task).await;
    let result = rig.link.result().await;
    assert_eq!(living(&pids), Vec::<u32>::new(), "reported while these live");
    assert_eq!(failure(&result), Some((true, false)), "its timeout is the task's");
    assert_eq!(reason(&result), "it ran out of time: 300 ms");
    assert!(started.elapsed() >= Duration::from_millis(600), "the soft signal got no grace: {:?}", started.elapsed());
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
/// its processes are confirmed gone and the result is written to its spool. Table reads and runs of `kill` are not
/// counted: they happen inside the agent's binary.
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
    println!("table reads and runs of kill: not counted");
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
    let deadline = Instant::now() + WAIT;
    let runner = loop {
        let runner = std::fs::read_to_string(&started).unwrap_or_default();
        if let Ok(runner) = runner.trim().parse::<u32>()
            && tree(runner).len() >= 2
        {
            break tree(runner);
        }
        assert!(Instant::now() < deadline, "the runner host did not start");
        sleep(Duration::from_millis(20)).await;
    };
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
    let refused = [("OSTRO_CAPACITY", "1001"), ("OSTRO_AGENT", ""), ("OSTRO_POOL", long.as_str())];
    for (number, (variable, value)) in refused.into_iter().enumerate() {
        let directory = directory(&format!("refused{number}"));
        let mut agent = Agent::start(&directory, &["http://127.0.0.1:1"], &[(variable, value)], &[]);
        let mut child = agent.child.take().unwrap();
        let deadline = Instant::now() + WAIT;
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() > deadline {
                drop(child.kill());
                panic!("started with {variable} the server refuses");
            }
            sleep(Duration::from_millis(20)).await;
        };
        assert!(!status.success());
        let log = std::fs::read_to_string(directory.join("agent.log")).unwrap();
        assert!(log.contains(variable), "{log}");
        drop(std::fs::remove_dir_all(directory));
    }
}

/// Without a `kill` it could take work but never end it. The `PATH` keeps `ps`, which reads the process table outside
/// Linux, so that the refusal is for `kill` alone.
#[tokio::test]
async fn an_agent_that_cannot_run_kill_refuses_to_start() {
    let directory = directory("nokill");
    let bin = directory.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    std::os::unix::fs::symlink("/bin/ps", bin.join("ps")).unwrap();
    let mut agent = Agent::start(&directory, &["http://127.0.0.1:1"], &[("PATH", bin.to_str().unwrap())], &[]);
    let mut child = agent.child.take().unwrap();
    let deadline = Instant::now() + WAIT;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            drop(child.kill());
            panic!("started without kill");
        }
        sleep(Duration::from_millis(20)).await;
    };
    let log = std::fs::read_to_string(directory.join("agent.log")).unwrap();
    drop(std::fs::remove_dir_all(directory));
    assert!(!status.success());
    assert!(log.contains("must be able to run a kill program"), "{log}");
    assert!(!log.contains("must be able to read every process"), "refused for the process table: {log}");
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
        matches!(results[&3], Outcome::Failure(proto::Failure { retry: true, infra: false, .. })),
        "the timeout's failure: {results:?}"
    );
    // Both were written: a join would hang the test, and its fake leader with it, if one never was.
    let deadline = Instant::now() + WAIT;
    while !readers.iter().all(std::thread::JoinHandle::is_finished) {
        assert!(Instant::now() < deadline, "a blocked write was never done");
        sleep(Duration::from_millis(20)).await;
    }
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

/// The local store of the test kit, or `None` after saying why. Fails when `CI` is set: a skipped suite would show
/// as a pass there.
fn store() -> Option<(String, String, String)> {
    let found = ["OSTRO_TEST_S3", "OSTRO_TEST_S3_KEY", "OSTRO_TEST_S3_SECRET"].map(|name| std::env::var(name).ok());
    if let [Some(endpoint), Some(key), Some(secret)] = found {
        return Some((endpoint, key, secret));
    }
    eprintln!("SKIPPED: OSTRO_TEST_S3, OSTRO_TEST_S3_KEY and OSTRO_TEST_S3_SECRET are not set");
    assert!(std::env::var_os("CI").is_none(), "SKIPPED: the store is not set (and CI is set, so the suite fails)");
    None
}

/// `curl` with `args`: the status, then the headers (with `-D -`) and the body.
fn curl(args: &[&str]) -> (u16, String) {
    let output = Command::new("curl").args(["-s", "--path-as-is", "-w", "\n%{http_code}"]).args(args).output().unwrap();
    assert!(output.status.success(), "curl failed: {}", String::from_utf8_lossy(&output.stderr));
    let text = String::from_utf8(output.stdout).unwrap();
    let (body, status) = text.rsplit_once('\n').unwrap();
    (status.trim().parse().unwrap(), body.to_owned())
}

/// A versioned bucket of the test's own, made with curl's own signing, and the agent's settings for it.
fn storage_env(store: &(String, String, String), name: &str) -> (String, Vec<(&'static str, String)>) {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() % 1_000_000_000;
    let bucket = format!("ostro-{name}-{}-{nanos}", std::process::id());
    let user = format!("{}:{}", store.1, store.2);
    // Some curl versions do not send the payload hash and the store refuses the request: seen to work with curl 8.7.1
    // and 7.88.1.
    let signed =
        ["--aws-sigv4", "aws:amz:us-east-1:s3", "--user", &user, "-H", "x-amz-content-sha256: UNSIGNED-PAYLOAD"];
    assert_eq!(curl(&[&signed[..], &["-X", "PUT", &format!("{}/{bucket}", store.0)]].concat()).0, 200);
    let enable = r#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
    // `versioning=`: curl 7.88.1 signs a query key that has no `=` differently from the store.
    let versioning = format!("{}/{bucket}?versioning=", store.0);
    assert_eq!(curl(&[&signed[..], &["-X", "PUT", "--data-binary", enable, &versioning]].concat()).0, 200);
    let env = vec![
        ("OSTRO_S3_ENDPOINT", store.0.clone()),
        ("OSTRO_S3_BUCKET", bucket.clone()),
        ("OSTRO_S3_REGION", "us-east-1".to_owned()),
        ("OSTRO_S3_KEY", store.1.clone()),
        ("OSTRO_S3_SECRET", store.2.clone()),
    ];
    (bucket, env)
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
    let deadline = Instant::now() + WAIT;
    let seen = loop {
        if let Ok(seen) = std::fs::read_to_string(&dumped) {
            break seen;
        }
        assert!(Instant::now() < deadline, "the runner host did not start: {}", agent.directory.display());
        sleep(Duration::from_millis(20)).await;
    };
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
    assert!(seen.contains("OSTRO_RUNNER_SOCKET="), "not the host's environment: {seen}");
    let leaked: Vec<&str> = seen.lines().filter(|l| l.contains("OSTRO_S3_") || l.contains(store.2.as_str())).collect();
    assert!(leaked.is_empty(), "the host got storage settings: {:?}", leaked.iter().map(|l| l.split('=').next()));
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

/// Known gap, not a wanted property. A task runs as the agent's user, and on Linux a process of that user reads the
/// agent's environment, the storage secret in it, although the runner host and its tasks are started without it.
/// So a URL's scope holds only against a task that does not do that. The runner host stands in for a task here: it
/// is what reads. Turn this test around (the read must fail) once tasks run as another user. If only the tasks the
/// host forks move to that user and the host stays the agent's, this test stays green and proves nothing about
/// them: the read must then come from a process of the tasks' user, forked as a task is.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn known_gap_a_task_of_the_agents_user_can_read_the_storage_secret_on_linux() {
    let Some(store) = store() else { return };
    let (_, env) = storage_env(&store, "gap");
    let directory = directory("gap");
    let leader = Leader::start().await;
    // The runner host stands in for a task: the same user, started by the agent, without the agent's variables.
    let (parent, environ) = (directory.join("parent"), directory.join("environ"));
    let command = format!(
        "echo $PPID > {0}.part; mv {0}.part {0}; cat /proc/$PPID/environ > {1}.part; mv {1}.part {1}; sleep 347",
        parent.display(),
        environ.display()
    );
    let agent = Agent::start(&directory, &[&leader.address], &borrowed(&env), &["sh", "-c", &command]);
    let deadline = Instant::now() + WAIT;
    let read = loop {
        if let Ok(read) = std::fs::read(&environ) {
            break read;
        }
        assert!(Instant::now() < deadline, "the runner host did not start: {}", agent.directory.display());
        sleep(Duration::from_millis(20)).await;
    };
    let agent_pid = agent.child.as_ref().unwrap().id();
    let parent: u32 = std::fs::read_to_string(&parent).unwrap().trim().parse().unwrap();
    drop(agent);
    drop(std::fs::remove_dir_all(directory));
    assert_eq!(parent, agent_pid, "the runner host's parent is not the agent");
    let secret = format!("OSTRO_S3_SECRET={}", store.2);
    let found = read.split(|byte| *byte == 0).any(|variable| variable == secret.as_bytes());
    assert!(found, "the agent's environment was not readable: the gap may be closed, so turn this test around");
}
