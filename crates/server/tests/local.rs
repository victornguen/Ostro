//! `ostro-server local`: one real node on a journal in memory, driven through its standard input and output as a
//! supervisor drives it. The agent is played by the test over the node's socket. Needs no Postgres.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::disallowed_types)]

mod cluster;

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::time::Duration;

use ostro_core::fact::{self, Fact, RunEnd, Trigger};
use ostro_core::ir::Ir;
use ostro_core::state::State;
use ostro_proto::v2::{self as proto, from_agent, to_agent};
use serde_json::{Value as Json, json};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

use crate::cluster::{FakeAgent, SERVER, client, flow};

/// Far more than anything here takes.
const LONG: Duration = Duration::from_secs(20);
/// Longer than the leader's lease lasts, which is 5 s.
const PAST_THE_LEASE: Duration = Duration::from_secs(6);
const PLAIN: &str = r#"{"params": {}, "partition": null}"#;
const CHAIN: [(&str, &[&str]); 2] = [("a", &[]), ("b", &["a"])];

/// What the compiler writes for `flows`, in `ir/` of a directory of the test's own, which goes with it.
struct Compiled(PathBuf);

impl Compiled {
    fn new(name: &str, flows: &[Json], limits: Json) -> Self {
        // Short: a socket's path has at most 104 bytes on some systems.
        // Without links, as the node names it.
        let temp = std::env::temp_dir().canonicalize().unwrap();
        let made = Self(temp.join(format!("ostro_l_{name}_{}", std::process::id())));
        std::fs::create_dir_all(made.ir()).unwrap();
        open_to(&made.0, 0o700);
        for flow in flows {
            std::fs::write(made.ir().join(format!("{}.json", flow["id"].as_str().unwrap())), flow.to_string()).unwrap();
        }
        std::fs::write(made.ir().join("limits.json"), limits.to_string()).unwrap();
        made
    }

    fn ir(&self) -> PathBuf {
        self.0.join("ir")
    }

    /// A copy of the compiler's output in `NAME/ir/`, with NAME closed to others.
    fn copy_in(&self, name: &str) -> PathBuf {
        let ir = self.0.join(name).join("ir");
        std::fs::create_dir_all(&ir).unwrap();
        open_to(ir.parent().unwrap(), 0o700);
        for file in std::fs::read_dir(self.ir()).unwrap().map(|entry| entry.unwrap().path()) {
            std::fs::copy(&file, ir.join(file.file_name().unwrap())).unwrap();
        }
        ir
    }

    /// `text` in the file that the command reads it from. Its name is not that of a flow.
    fn request(&self, text: &str) -> PathBuf {
        let file = self.ir().join("request");
        std::fs::write(&file, text).unwrap();
        file
    }

    /// The files beside the compiler's output: the node's socket, while there is one.
    fn beside(&self) -> Vec<PathBuf> {
        let entries = std::fs::read_dir(&self.0).unwrap().map(|entry| entry.unwrap().path());
        entries.filter(|path| !path.is_dir()).collect()
    }
}

fn open_to(directory: &Path, mode: u32) {
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// Whether `child` ends within `LONG`, and how. Kills it if it does not.
fn ends(child: &mut Child) -> ExitStatus {
    let deadline = std::time::Instant::now() + LONG;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if std::time::Instant::now() > deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("it did not end");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

impl Drop for Compiled {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.0));
    }
}

/// The command, with settings of a cluster around it that would stop it if it read them.
fn command(ir: &Path, flow: &str, request: &Path) -> Command {
    let mut command = Command::new(SERVER);
    command.arg("local").arg(ir).arg(flow).arg(request);
    for name in ["DATABASE_URL", "HISTORY_URL", "LISTEN", "CONSOLE_LISTEN", "SHARD", "SNAPSHOT_SECS", "S3_ENDPOINT"] {
        command.env(format!("OSTRO_{name}"), "not to be read");
    }
    command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    command
}

struct Local {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: mpsc::UnboundedReceiver<String>,
    address: String,
    facts: Vec<Fact>,
}

impl Drop for Local {
    fn drop(&mut self) {
        drop(self.child.kill());
        drop(self.child.wait());
    }
}

impl Local {
    /// Returns once the node said where it listens.
    async fn start(compiled: &Compiled, flow: &str, request: &str) -> Self {
        Self::start_from(&compiled.ir(), flow, &compiled.request(request)).await
    }

    async fn start_from(ir: &Path, flow: &str, request: &Path) -> Self {
        let mut child = command(ir, flow, request).spawn().unwrap();
        let (stdin, stdout) = (child.stdin.take(), child.stdout.take().unwrap());
        let (heard, lines) = mpsc::unbounded_channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                drop(heard.send(line.unwrap()));
            }
        });
        let mut local = Self { child, stdin, lines, address: String::new(), facts: vec![] };
        let Some(first) = timeout(LONG, local.lines.recv()).await.expect("it says nothing") else {
            let mut said = String::new();
            local.child.stderr.take().unwrap().read_to_string(&mut said).unwrap();
            panic!("it ended: {said}");
        };
        let first: Json = serde_json::from_str(&first).unwrap();
        local.address = first["listening"].as_str().unwrap().to_owned();
        assert_eq!(first, json!({"listening": local.address}));
        local
    }

    /// The next line, checked: the next seq, and the fact in the bytes the journal holds.
    async fn fact(&mut self, within: Duration) -> Option<&Fact> {
        let line = timeout(within, self.lines.recv()).await.ok()??;
        let read: Json = serde_json::from_str(&line).unwrap();
        let fact = fact::decode(read["fact"]["kind"].as_str().unwrap(), read["fact"].to_string().as_bytes()).unwrap();
        let bytes = String::from_utf8(fact::encode(&fact).unwrap().1).unwrap();
        assert_eq!(line, format!(r#"{{"seq":{},"fact":{bytes}}}"#, self.facts.len() + 1));
        self.facts.push(fact);
        self.facts.last()
    }

    async fn until(&mut self, what: &str, wanted: impl Fn(&Fact) -> bool) -> Fact {
        loop {
            match self.fact(LONG).await {
                Some(fact) if wanted(fact) => return fact.clone(),
                Some(_) => {}
                None => panic!("no {what} after {:?}", self.facts),
            }
        }
    }

    async fn end(&mut self) -> RunEnd {
        match self.until("end of the run", |fact| matches!(fact, Fact::RunFinished { .. })).await {
            Fact::RunFinished { end, .. } => end,
            other => panic!("{other:?}"),
        }
    }

    fn say(&mut self, line: &str) {
        writeln!(self.stdin.as_mut().unwrap(), "{line}").unwrap();
    }

    fn signal(&self, name: &str) {
        let pid = self.child.id().to_string();
        assert!(Command::new("kill").args(["-s", name, &pid]).status().unwrap().success());
    }

    fn agent(&self) -> impl Future<Output = FakeAgent> {
        let address = self.address.clone();
        async move { FakeAgent::attach(&[address], "local", 10).await }
    }

    fn socket(&self) -> PathBuf {
        PathBuf::from(self.address.strip_prefix("unix:").unwrap())
    }

    /// Closes standard input: how it ended, and what it wrote to standard error. It adds the facts still printed.
    async fn close(mut self) -> (ExitStatus, String, Vec<Fact>) {
        drop(self.stdin.take());
        self.ended().await
    }

    async fn ended(&mut self) -> (ExitStatus, String, Vec<Fact>) {
        let status = ends(&mut self.child);
        while self.fact(LONG).await.is_some() {}
        let mut said = String::new();
        self.child.stderr.take().unwrap().read_to_string(&mut said).unwrap();
        assert!(!self.socket().exists(), "the socket's file is still there");
        (status, said, std::mem::take(&mut self.facts))
    }
}

/// The next task the agent is given. `None` if none comes in time.
async fn assigned(agent: &mut FakeAgent, within: Duration) -> Option<(proto::Token, proto::Work)> {
    let deadline = Instant::now() + within;
    loop {
        let message = agent.next(deadline.saturating_duration_since(Instant::now())).await?.message;
        if let Some(to_agent::Message::Assign(assign)) = message {
            return Some((assign.token.unwrap(), assign.work.unwrap()));
        }
    }
}

async fn start(agent: &mut FakeAgent, token: proto::Token) {
    agent.say(from_agent::Message::Accepted(token)).await;
    assert_eq!(agent.next(LONG).await.unwrap().message, Some(to_agent::Message::Start(token)));
}

async fn finish(agent: &mut FakeAgent, token: proto::Token, outcome: proto::result::Outcome) {
    agent.say(from_agent::Message::Result(proto::Result { token: Some(token), outcome: Some(outcome) })).await;
    // An assignment that this result makes possible may come first.
}

fn success() -> proto::result::Outcome {
    proto::result::Outcome::Success(proto::Success { outputs: vec![] })
}

/// Runs the next task to its success.
async fn work(agent: &mut FakeAgent) -> proto::Work {
    let (token, work) = assigned(agent, LONG).await.expect("no task");
    start(agent, token).await;
    finish(agent, token, success()).await;
    work
}

fn ir(id: &str, tasks: &[(&str, &[&str])], more: Json) -> Json {
    let mut ir: Json = serde_json::from_str(&flow(id, tasks, None)).unwrap();
    ir.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    ir
}

/// A flow whose run begins with more facts than the node reads at once, or a pipe holds.
fn wide() -> Json {
    let names: Vec<_> = (0..3000).map(|n| format!("t{n}")).collect();
    let tasks: Vec<(&str, &[&str])> = names.iter().map(|name| (name.as_str(), &[][..])).collect();
    ir("f", &tasks, json!({}))
}

/// Every day at 6 in UTC.
fn daily() -> Json {
    json!({"schedule": {"kind": "cron", "expression": "0 6 * * *", "tz": "UTC", "interval": false}})
}

async fn epoch(address: &str) -> Option<i64> {
    client(address).leader(proto::LeaderRequest {}).await.unwrap().into_inner().epoch
}

#[tokio::test(flavor = "multi_thread")]
async fn a_local_node_runs_a_flow_and_prints_every_fact_in_order() {
    let declared = json!({"params": {"n": {"type": {}, "default": 1}, "m": {"type": {}}}});
    let compiled = Compiled::new("run", &[ir("f", &CHAIN, declared)], json!({"db": 3}));
    let mut local = Local::start(&compiled, "f", r#"{"params": {"m": 2}, "partition": null}"#).await;
    // By the time anybody can connect, the run is there.
    let state = client(&local.address).get_state(proto::GetStateRequest {}).await.unwrap().into_inner().state_json;
    assert_eq!(serde_json::from_str::<State>(&state).unwrap().runs().len(), 1);
    let mut agent = local.agent().await;
    for task in ["a", "b"] {
        let work = work(&mut agent).await;
        assert_eq!((work.task.as_str(), work.partition), (task, None));
        assert_eq!(serde_json::from_str::<Json>(&work.params_json).unwrap(), json!({"n": 1, "m": 2}));
    }
    assert_eq!(local.end().await, RunEnd::Succeeded);
    let (status, said, facts) = local.close().await;
    assert!(status.success(), "{said}");
    let kinds: Vec<_> = facts.iter().map(Fact::kind).collect();
    let features = ["feature_enabled"; fact::FEATURES.len()];
    let setup = ["limit_set", "flow_registered", "flow_activated", "run_created", "run_started"];
    let task = ["task_ready", "task_assigned", "task_running", "task_succeeded"];
    assert_eq!(kinds, [&features[..], &setup, &task, &task, &["run_finished"]].concat());
    let created = facts.iter().find_map(|fact| match fact {
        Fact::RunCreated { flow, key, partition, trigger, .. } => Some((flow, key, partition, trigger)),
        _ => None,
    });
    let (flow, key, partition, trigger) = created.unwrap();
    assert_eq!((flow.as_str(), partition, trigger), ("f", &None, &Trigger::Manual));
    let parts: Vec<_> = key.split('-').collect();
    assert!(parts[0] == "local" && parts[1].len() == 13 && parts[2].parse::<u32>().is_ok(), "{key}");
}

/// It leans on real time: the node renews its lease of 5 s every second, so if this machine keeps the process from
/// running for about 4 s, the node leads anew and the test fails without a fault in the node.
#[tokio::test(flavor = "multi_thread")]
async fn a_local_node_that_idles_keeps_its_lease_and_stays_until_stdin_closes() {
    let compiled = Compiled::new("idle", &[ir("f", &[("only", &[])], json!({}))], json!({}));
    let mut local = Local::start(&compiled, "f", PLAIN).await;
    let before = epoch(&local.address).await;
    assert!(before.is_some());
    sleep(PAST_THE_LEASE).await; // without an agent: what is ready waits
    let mut agent = local.agent().await;
    work(&mut agent).await;
    assert_eq!(local.end().await, RunEnd::Succeeded);
    assert_eq!(local.fact(PAST_THE_LEASE).await, None, "a line after the end of the run");
    assert_eq!(epoch(&local.address).await, before, "the node led anew");
    assert!(local.child.try_wait().unwrap().is_none(), "it ended by itself");
    let (status, said, facts) = local.close().await;
    assert!(status.success(), "{said}");
    assert_eq!(facts.last().unwrap().kind(), "run_finished");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scheduled_flow_makes_no_run_of_its_own() {
    let schedule = json!({"kind": "every", "ms": 1000, "anchor": 0, "interval": false});
    let more = json!({"schedule": schedule, "catch_up": "latest", "max_active_runs": 7, "max_active_tasks": 5});
    let mut flow = ir("f", &CHAIN, more);
    let compiled = Compiled::new("sched", std::slice::from_ref(&flow), json!({}));
    let mut local = Local::start(&compiled, "f", PLAIN).await;
    sleep(Duration::from_millis(3500)).await; // three due times
    let (_, _, facts) = {
        local.say("cancel");
        assert_eq!(local.end().await, RunEnd::Cancelled);
        local.close().await
    };
    let count = |kind: &str| facts.iter().filter(|fact| fact.kind() == kind).count();
    assert_eq!((count("run_created"), count("fired")), (1, 0), "{facts:?}");
    let published = facts.iter().find_map(|fact| match fact {
        Fact::FlowRegistered { flow, .. } => Some(flow),
        _ => None,
    });
    // Nothing but the schedule differs from what was compiled.
    flow["schedule"] = Json::Null;
    assert_eq!(*published.unwrap().ir(), serde_json::from_value::<Ir>(flow).unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partition_reaches_the_run_and_its_tasks_as_a_scheduled_run_has_it() {
    let compiled = Compiled::new("part", &[ir("f", &[("only", &[])], daily())], json!({}));
    for text in ["2026-12-17", "2026-12-17T09:00:00+03:00"] {
        let request = json!({"params": {}, "partition": text}).to_string();
        let mut local = Local::start(&compiled, "f", &request).await;
        let mut agent = local.agent().await;
        assert_eq!(work(&mut agent).await.partition.as_deref(), Some("2026-12-17T06:00:00Z"), "{text}");
        assert_eq!(local.end().await, RunEnd::Succeeded);
        let (_, _, facts) = local.close().await;
        let partition = facts.iter().find_map(|fact| match fact {
            Fact::RunCreated { partition, .. } => partition.as_deref(),
            _ => None,
        });
        assert_eq!(partition, Some("2026-12-17T06:00:00Z"), "{text}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limit_of_the_compiled_module_holds() {
    let mut limited = ir("f", &[("a", &[]), ("b", &[])], json!({}));
    for task in limited["tasks"].as_array_mut().unwrap() {
        task["limits"] = json!([{"name": "db", "weight": 1}]);
    }
    let compiled = Compiled::new("limit", &[limited], json!({"db": 1}));
    let mut local = Local::start(&compiled, "f", PLAIN).await;
    let mut agent = local.agent().await;
    let (token, _) = assigned(&mut agent, LONG).await.unwrap();
    start(&mut agent, token).await;
    let second = assigned(&mut agent, Duration::from_secs(1)).await;
    assert!(second.is_none(), "over the limit: {second:?}");
    finish(&mut agent, token, success()).await;
    work(&mut agent).await;
    assert_eq!(local.end().await, RunEnd::Succeeded);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_on_stdin_ends_the_run_cancelled() {
    let compiled = Compiled::new("cancel", &[ir("f", &CHAIN, json!({}))], json!({}));
    let mut local = Local::start(&compiled, "f", PLAIN).await;
    let mut agent = local.agent().await;
    let (token, _) = assigned(&mut agent, LONG).await.unwrap();
    start(&mut agent, token).await;
    local.say("something else"); // ignored
    local.say("cancel");
    local.say("cancel");
    assert_eq!(agent.next(LONG).await.unwrap().message, Some(to_agent::Message::Kill(token)));
    let stopped = proto::Failure { retry: false, infra: false, reason: "stopped".into() };
    finish(&mut agent, token, proto::result::Outcome::Failure(stopped)).await;
    assert_eq!(local.end().await, RunEnd::Cancelled);
    local.say("cancel"); // too late, and harmless
    let (status, said, _) = local.close().await;
    assert!(status.success(), "{said}");
}

/// A process that stands still, as when the machine sleeps, loses its lease and leads anew a second later. What it is
/// told in between is not lost, and nothing of the run is.
/// Epoch 2 leans on the node not standing still for 5 s once more, by the machine's doing, before the test asks.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_stood_still_past_its_lease_goes_on_and_still_cancels() {
    let compiled = Compiled::new("still", &[ir("f", &CHAIN, json!({}))], json!({}));
    let mut local = Local::start(&compiled, "f", PLAIN).await;
    assert_eq!(epoch(&local.address).await, Some(1));
    local.signal("STOP");
    sleep(PAST_THE_LEASE).await;
    local.say("cancel");
    local.signal("CONT");
    assert_eq!(local.end().await, RunEnd::Cancelled);
    assert_eq!(epoch(&local.address).await, Some(2));
    let (status, said, _) = local.close().await;
    assert!(status.success(), "{said}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_node_exits_when_stdin_closes() {
    let compiled = Compiled::new("eof", &[wide()], json!({}));
    let local = Local::start(&compiled, "f", PLAIN).await;
    let (status, said, facts) = local.close().await;
    assert_eq!(status.code(), Some(1), "{said}");
    assert!(said.lines().last().unwrap().contains("stopped before the run ended"), "{said}");
    assert_eq!(facts.iter().filter(|fact| fact.kind() == "task_ready").count(), 3000, "facts were left out");

    // A signal is the same as the end of standard input: a closed terminal sends HUP, Ctrl-\ QUIT.
    for signal in ["TERM", "INT", "HUP", "QUIT"] {
        let mut local = Local::start(&compiled, "f", PLAIN).await;
        local.signal(signal);
        let (status, said, _) = local.ended().await;
        assert_eq!(status.code(), Some(1), "{signal}: {said}");
        assert!(said.contains("stopped before the run ended"), "{signal}: {said}");
    }
}

/// The run has ended, but its last facts reached nobody: that is no success, and it is said at once, also while
/// standard input is open.
#[test]
fn facts_that_cannot_be_printed_are_an_error() {
    let compiled = Compiled::new("closed", &[ir("f", &CHAIN, json!({}))], json!({}));
    for stdin_ends in [false, true] {
        let mut child = command(&compiled.ir(), "f", &compiled.request(PLAIN)).spawn().unwrap();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut String::new()).unwrap(); // and closes it
        let mut stdin = child.stdin.take();
        // The node may have met the closed pipe and gone before this is written.
        let _ = stdin.as_mut().unwrap().write_all(b"cancel\n");
        if stdin_ends {
            stdin = None;
        }
        let status = ends(&mut child);
        drop(stdin);
        let mut said = String::new();
        child.stderr.take().unwrap().read_to_string(&mut said).unwrap();
        assert_eq!(status.code(), Some(1), "{said}");
        let last = said.lines().last().unwrap();
        assert!(last.contains("not every fact was printed: cannot write to standard output: "), "{said}");
        assert_eq!(compiled.beside(), Vec::<PathBuf>::new());
    }
}

/// More than a pipe holds waits to be printed: the node still hears that it should end.
#[test]
fn a_supervisor_that_reads_nothing_can_still_end_the_node() {
    let compiled = Compiled::new("unread", &[wide()], json!({}));
    let mut child = command(&compiled.ir(), "f", &compiled.request(PLAIN)).spawn().unwrap();
    let mut stdout = child.stdout.take().unwrap();
    stdout.read_exact(&mut [0; 1]).unwrap(); // it listens, and prints
    std::thread::sleep(Duration::from_millis(500));
    drop(child.stdin.take());
    assert_eq!(ends(&mut child).code(), Some(1));
    assert_eq!(compiled.beside(), Vec::<PathBuf>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_socket_is_its_users_alone_and_goes_with_the_node() {
    let compiled = Compiled::new("sock", &[ir("f", &CHAIN, json!({}))], json!({}));
    let local = Local::start(&compiled, "f", PLAIN).await;
    assert_eq!(compiled.beside(), [local.socket()]);
    let kept = std::fs::metadata(local.socket()).unwrap();
    assert!(kept.file_type().is_socket());
    assert_eq!(kept.permissions().mode() & 0o777, 0o600);
    local.close().await;
    assert_eq!(compiled.beside(), Vec::<PathBuf>::new());
}

/// Whoever can write in the socket's directory could put a socket of their own in its place.
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_that_others_can_write_gets_no_socket() {
    let compiled = Compiled::new("open", &[ir("f", &CHAIN, json!({}))], json!({}));
    open_to(&compiled.ir(), 0o755); // whatever the test's umask is, since others can reach it here
    for mode in [0o777, 0o1777, 0o770, 0o702] {
        open_to(&compiled.0, mode);
        // Before anything else: nothing that is wrong with the rest is looked at.
        let said = refused(&compiled, &compiled.ir(), "nope", "nonsense");
        assert!(said.contains(&format!("other users can write in {}, ", compiled.0.display())), "{said}");
        assert!(said.contains("mktemp -d") && said.contains("chmod go-w"), "{said}");
    }
    let user = std::fs::metadata(&compiled.0).unwrap().uid();
    if user == std::fs::metadata("/usr").unwrap().uid() {
        eprintln!("SKIPPED: the test's user is the system's own, so /usr is no directory of another user");
    } else {
        let said = refused(&compiled, Path::new("/usr/bin"), "nope", "nonsense");
        assert!(said.starts_with("/usr belongs to another user, ") && said.contains("mktemp -d"), "{said}");
    }
    // Others may look: the socket itself is closed to them.
    for mode in [0o700, 0o755] {
        open_to(&compiled.0, mode);
        Local::start(&compiled, "f", PLAIN).await.close().await;
    }
}

/// Whoever can write in a directory above could put another in the place of the one below.
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_above_that_others_can_write_is_refused_unless_it_is_sticky() {
    let compiled = Compiled::new("above", &[ir("f", &CHAIN, json!({}))], json!({}));
    let private = compiled.copy_in("in");
    for mode in [0o777, 0o770, 0o702] {
        open_to(&compiled.0, mode);
        let said = refused(&compiled, &private, "nope", "nonsense");
        let words = format!("other users can write in {}, ", compiled.0.display());
        assert!(said.starts_with(&words) && said.contains("mktemp -d"), "{said}");
        assert_eq!(std::fs::read_dir(private.parent().unwrap()).unwrap().count(), 1, "something was made");
    }
    // As `/tmp` is: there nobody can rename or remove what is another's.
    open_to(&compiled.0, 0o1777);
    Local::start_from(&private, "f", &compiled.request(PLAIN)).await.close().await;
}

/// Whoever can write in it could put another flow in the place of the compiled one, or limits where there are none.
/// The compiler makes it as the user's umask says, and 0002 is a usual one.
#[tokio::test(flavor = "multi_thread")]
async fn compiled_output_that_others_can_write_is_refused_where_they_can_reach_it() {
    let compiled = Compiled::new("ir", &[ir("f", &CHAIN, json!({}))], json!({}));
    for (parent, mode) in [(0o755, 0o775), (0o755, 0o777), (0o755, 0o1777), (0o710, 0o775), (0o701, 0o777)] {
        open_to(&compiled.0, parent);
        open_to(&compiled.ir(), mode);
        let said = refused(&compiled, &compiled.ir(), "nope", "nonsense");
        assert!(said.starts_with(&format!("other users can write in {}, ", compiled.ir().display())), "{said}");
        assert!(
            said.contains("only you can enter, such as `mktemp -d` makes") && said.contains("chmod -R go-w"),
            "{said}"
        );
    }
    for (parent, mode) in [(0o700, 0o775), (0o744, 0o777)] {
        open_to(&compiled.0, parent);
        open_to(&compiled.ir(), mode);
        Local::start(&compiled, "f", PLAIN).await.close().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_link_on_the_way_is_resolved_and_the_address_has_none() {
    let compiled = Compiled::new("link", &[ir("f", &CHAIN, json!({}))], json!({}));
    let real = compiled.copy_in("in");
    let (above, itself) = (compiled.0.join("la"), compiled.0.join("li"));
    std::os::unix::fs::symlink(real.parent().unwrap(), &above).unwrap();
    std::os::unix::fs::symlink(&real, &itself).unwrap();
    for given in [above.join("ir"), itself] {
        let local = Local::start_from(&given, "f", &compiled.request(PLAIN)).await;
        assert_eq!(local.socket().parent(), real.parent(), "{}", local.address);
        assert!(local.socket().exists());
        epoch(&local.address).await.unwrap(); // and it is reached there
        local.close().await;
    }
}

/// `bind` follows a link that leads nowhere on some systems, and would make the socket where it points.
#[test]
fn nothing_that_is_at_the_sockets_path_is_followed_or_replaced() {
    let compiled = Compiled::new("there", &[ir("f", &CHAIN, json!({}))], json!({}));
    let elsewhere = compiled.ir().join("elsewhere");
    for plant in [r#"ln -s "$0" "$at""#, r#"echo kept > "$at""#] {
        // The shell becomes the node, so its process id is the one in the socket's name.
        let script = format!(r#"at="$1/ostro-$$.sock"; shift; {plant}; exec "$@""#);
        let mut shell = Command::new("sh");
        shell.arg("-c").arg(script).arg(&elsewhere).arg(&compiled.0);
        shell.args([SERVER, "local"]).arg(compiled.ir()).arg("f").arg(compiled.request(PLAIN));
        let output = shell.stdin(Stdio::null()).output().unwrap();
        let said = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(1), "{said}");
        assert!(output.stdout.is_empty(), "it listened");
        let [planted] = compiled.beside().try_into().unwrap();
        assert_eq!(
            said,
            format!("Error: {} is there already, perhaps from a run that was killed: remove it\n", planted.display())
        );
        assert!(!elsewhere.exists(), "it followed the link");
        assert!(!std::fs::symlink_metadata(&planted).unwrap().file_type().is_socket());
        std::fs::remove_file(planted).unwrap();
    }
}

/// What the command says when it refuses: nothing on standard output, one line on standard error, no socket.
fn refused(compiled: &Compiled, ir: &Path, flow: &str, request: &str) -> String {
    refused_from(compiled, ir, flow, &compiled.request(request))
}

fn refused_from(compiled: &Compiled, ir: &Path, flow: &str, request: &Path) -> String {
    let output = command(ir, flow, request).output().unwrap();
    let said = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{said}");
    assert!(output.stdout.is_empty(), "it listened");
    assert_eq!(said.lines().count(), 1, "{said}");
    assert_eq!(compiled.beside(), Vec::<PathBuf>::new());
    said.trim_end().strip_prefix("Error: ").unwrap().to_owned()
}

#[test]
fn a_missing_parameter_is_refused_before_it_listens() {
    let declared = json!({"params": {"day": {"type": {}}, "n": {"type": {}, "default": 1}, "to": {"type": {}}}});
    let compiled = Compiled::new("params", &[ir("f", &CHAIN, declared)], json!({}));
    let said = refused(&compiled, &compiled.ir(), "f", r#"{"params": {"n": 2}, "partition": null}"#);
    assert_eq!(said, "`f`: no value for the parameters day, to, which the flow declares without a default");
}

#[test]
fn a_run_that_cannot_be_is_refused_before_it_listens_in_words_that_help() {
    let broken = ir("broken", &[("a", &["b"]), ("b", &["a"])], json!({}));
    let flows = [ir("plain", &CHAIN, json!({})), ir("daily", &CHAIN, daily()), broken];
    let compiled = Compiled::new("refuse", &flows, json!({}));
    let ir = compiled.ir();
    let shown = ir.display();
    let on = |partition: &str| json!({"params": {}, "partition": partition}).to_string();
    let is = |flow: &str, request: &str, words: &str| assert_eq!(refused(&compiled, &ir, flow, request), words);
    let has = |flow: &str, request: &str, words: &str| {
        let said = refused(&compiled, &ir, flow, request);
        assert!(said.contains(words), "{said}");
    };
    let none = "`plain` has no schedule, so none of its runs has a partition on a worker: leave the partition out";
    is("plain", &on("2026-12-17"), none);
    let late = "`daily`: no run is due at 2026-12-17T07:00:00Z; the next is due at 2026-12-18T06:00:00Z";
    is("daily", &on("2026-12-17T07:00:00Z"), late);
    has("daily", &on("tomorrow"), "`daily`: `tomorrow` is neither a date");
    for unknown in ["nope", "limits", "../ir/plain", ""] {
        is(unknown, PLAIN, &format!("there is no flow `{unknown}` in {shown}: it has broken, daily, plain"));
    }
    has("broken", PLAIN, "`broken`: invalid IR: ");
    // Every word on the request names its file.
    let file = compiled.request("");
    let request = format!("the request in {}", file.display());
    is("plain", r#"{"params": [1], "partition": null}"#, &format!("{request}: params must be a JSON object"));
    let form = r#"it must be {"params": {...}, "partition": null or a text such as "2026-12-17"}"#;
    let syntax = "is not JSON (key must be a string at line 1 column 2)";
    is("plain", "{params: {}}", &format!("{request} {syntax}: {form}"));
    has("plain", "", &format!("{request} is not JSON (EOF"));
    let unfit = "does not fit (missing field `params` at line 1 column 19)";
    is("plain", r#"{"partition": null}"#, &format!("{request} {unfit}: {form}"));
    std::fs::write(&file, [0xff]).unwrap();
    let said = refused_from(&compiled, &ir, "plain", &file);
    assert!(said.starts_with(&format!("{request}: ")) && said.contains("UTF-8"), "{said}");
    for (file, words) in [(compiled.0.join("none"), "No such file"), (ir.clone(), "Is a directory")] {
        let said = refused_from(&compiled, &ir, "plain", &file);
        assert!(said.starts_with(&format!("the request in {}: {words}", file.display())), "{said}");
    }
    has("plain", r#"{"params": {}, "partitions": null}"#, "unknown field `partitions`");
    // Without the value: what is in the wrong place may be a secret all the same.
    for text in [r#""s3cret""#, " 53237", r#"["s3cret"]"#, r#"[{"n": 1}, null]"#] {
        is("plain", text, &format!("{request} is not a JSON object: {form}"));
    }
    for partition in ["53237", "53.5", "true", r#"["s3cret"]"#, r#"{"s3cret": 1}"#] {
        let unfit = "does not fit (the partition is neither null nor a text)";
        is("plain", &format!(r#"{{"params": {{}}, "partition": {partition}}}"#), &format!("{request} {unfit}: {form}"));
    }
    let large = json!({"params": {"text": "x".repeat(70_000)}, "partition": null}).to_string();
    has("plain", &large, &format!("{request}: params are larger than 65536 bytes"));

    let missing = refused(&compiled, &compiled.0.join("missing"), "plain", PLAIN);
    assert!(missing.contains("/missing: "), "{missing}");
    std::fs::write(ir.join("limits.json"), r#"{"db": -1}"#).unwrap();
    has("plain", PLAIN, "limits.json: ");
    std::fs::remove_file(ir.join("limits.json")).unwrap();
    has("plain", PLAIN, "limits.json: ");
}

/// Its task would wait for ever, and nothing would say why.
#[test]
fn a_limit_without_a_capacity_is_refused() {
    let mut limited = ir("f", &CHAIN, json!({}));
    limited["tasks"][1]["limits"] = json!([{"name": "db", "weight": 1}]);
    let compiled = Compiled::new("nolimit", &[limited], json!({"api": 2}));
    let said = refused(&compiled, &compiled.ir(), "f", PLAIN);
    let file = compiled.ir().join("limits.json");
    let words = "`f`: the task `b` holds the limit `db`, which has no capacity in";
    assert_eq!(
        said,
        format!("{words} {}: compile the flow's module again, into a directory of its own", file.display())
    );
}

/// A schedule whose day has several runs.
#[test]
fn a_date_with_several_or_no_due_times_is_refused_in_the_schedules_words() {
    let hourly = json!({"schedule": {"kind": "cron", "expression": "0 * 1 * *", "tz": "UTC", "interval": false}});
    let compiled = Compiled::new("dates", &[ir("f", &CHAIN, hourly)], json!({}));
    let on = |day: &str| refused(&compiled, &compiled.ir(), "f", &json!({"params": {}, "partition": day}).to_string());
    let several = "`f`: 24 runs are due on 2026-12-01 in UTC: name one, such as 2026-12-01T00:00:00Z";
    assert_eq!(on("2026-12-01"), several);
    let none = "`f`: no run is due on 2026-12-17 in UTC; the next is due at 2027-01-01T00:00:00Z";
    assert_eq!(on("2026-12-17"), none);
}

#[test]
fn a_socket_path_the_system_does_not_take_is_refused() {
    let compiled = Compiled::new("long", &[], json!({}));
    let deep = compiled.0.join("d".repeat(120)).join("ir");
    std::fs::create_dir_all(&deep).unwrap();
    open_to(deep.parent().unwrap(), 0o700);
    std::fs::write(deep.join("f.json"), ir("f", &CHAIN, json!({})).to_string()).unwrap();
    std::fs::write(deep.join("limits.json"), "{}").unwrap();
    // Before the request is read, and so before anything is bound.
    let said = refused(&compiled, &deep, "f", "nonsense");
    let path = deep.parent().unwrap().display();
    assert!(said.starts_with(&format!("the socket's path {path}/ostro-")), "{said}");
    assert!(said.contains(" is too long: ") && said.contains("inside one with a shorter path"), "{said}");
}

#[test]
fn the_command_without_its_arguments_says_how_it_is_used() {
    let output = Command::new(SERVER).args(["local", "ir"]).output().unwrap();
    assert!(!output.status.success());
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(said.contains("ostro-server local DIR FLOW REQUEST_FILE") && said.contains("mode 0600"));
}

/// Asking for the usage is no command to a server, so none is looked for: nothing listens at the address given here.
#[test]
fn asking_for_the_usage_needs_no_server() {
    for flag in ["--help", "-h"] {
        let mut command = Command::new(SERVER);
        command.arg(flag).env("OSTRO_SERVERS", "http://127.0.0.1:1").env_remove("OSTRO_DATABASE_URL");
        let output = command.output().unwrap();
        assert!(output.status.success(), "{flag}: {output:?}");
        let said = String::from_utf8(output.stdout).unwrap();
        assert!(said.starts_with("usage:\n") && said.contains("ostro-server serve"), "{flag}: {said}");
    }
}
