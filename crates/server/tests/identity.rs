//! Who calls a server, asked of real processes: the tokens of `OSTRO_TOKENS`, and the ways to sign in of `OSTRO_AUTH`.
#![allow(clippy::unwrap_used, clippy::panic, clippy::disallowed_types)] // starts the binaries, as the test kit does

mod cluster;

use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use jsonwebtoken::jwk::Jwk;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use ostro_blob::sha256;
use ostro_core::fact::{Fact, RunEnd};
use ostro_proto::console::{self, GetOverviewRequest};
use ostro_proto::v2::{self as proto, FromAgent};
use serde_json::{Value as Json, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{Duration, Instant, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request, Status};

use crate::cluster::{
    Browser, CALLERS, Cluster, RealAgent, SERVER, app, browser, client, compile, ends, flow, test_python,
};

/// What a server of these tests presents to another.
const SERVER_NAME: &str = "the servers";
/// Not ASCII, as a person's name may be, and metadata may not.
const PERSON: &str = "zo\u{eb}";

/// A file of tokens, each made for the test, and the tokens by their names.
struct Tokens {
    file: PathBuf,
    known: Vec<(&'static str, String)>,
}

fn random() -> String {
    let mut bytes = [0; 32];
    std::fs::File::open("/dev/urandom").unwrap().read_exact(&mut bytes).unwrap();
    sha256(&bytes)
}

impl Tokens {
    fn new(name: &str) -> Self {
        let file = std::env::temp_dir().join(format!("ostro_tokens_{name}_{}.json", std::process::id()));
        let known = [SERVER_NAME, PERSON, "agents", "publisher"].map(|name| (name, random()));
        let tokens = Self { file, known: known.into() };
        tokens.write(|_| true);
        tokens
    }

    /// Writes the file with those that `keep` names.
    fn write(&self, keep: impl Fn(&str) -> bool) {
        let entry = |(name, token): &(&str, String)| {
            let groups = match *name {
                SERVER_NAME => json!(["system:servers"]),
                "agents" => json!(["system:agents"]),
                _ => json!(["data-eng"]),
            };
            json!({"sha256": sha256(token.as_bytes()), "name": name, "groups": groups})
        };
        let entries: Vec<Json> = self.known.iter().filter(|(name, _)| keep(name)).map(entry).collect();
        std::fs::write(&self.file, Json::from(entries).to_string()).unwrap();
    }

    fn of(&self, name: &str) -> &str {
        &self.known.iter().find(|(known, _)| *known == name).unwrap().1
    }

    async fn cluster(&self, name: &str, more: &[(&str, &str)]) -> Option<Cluster> {
        let env = [("OSTRO_TOKENS", self.file.to_str().unwrap()), ("OSTRO_TOKEN", self.of(SERVER_NAME))];
        Cluster::start(name, &[&env, more].concat()).await
    }

    /// No token and no digest is in what the servers logged.
    fn unsaid(&self, cluster: &Cluster) {
        for log in (0..3).map(|server| cluster.log(server)) {
            for (name, token) in &self.known {
                assert!(!log.contains(token) && !log.contains(&sha256(token.as_bytes())), "of {name}: {log}");
            }
        }
    }
}

impl Drop for Tokens {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.file));
    }
}

/// The command line with these settings and no others of who it is: whether it succeeded, and what it said.
fn command(cluster: &Cluster, env: &[(&str, &str)], arguments: &[&str]) -> (bool, String) {
    let mut command = Command::new(SERVER);
    for name in ostro_blob::VARIABLES.iter().chain(&CALLERS) {
        command.env_remove(name);
    }
    command.args(arguments).env("OSTRO_SERVERS", cluster.addresses().join(",")).envs(env.iter().copied());
    let output = command.output().unwrap();
    let said = String::from_utf8(output.stdout).unwrap() + &String::from_utf8(output.stderr).unwrap();
    (output.status.success(), said)
}

/// Repeats a command until a leader is there to take it.
async fn done(cluster: &Cluster, token: &str, arguments: &[&str]) -> String {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (succeeded, said) = command(cluster, &[("OSTRO_TOKEN", token)], arguments);
        if succeeded {
            return said;
        }
        assert!(Instant::now() < deadline, "{arguments:?}: {said}");
        sleep(Duration::from_millis(50)).await;
    }
}

fn from<T>(token: &str, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
}

fn refused<T: std::fmt::Debug>(answer: Result<T, Status>, code: Code) -> Status {
    let refused = answer.unwrap_err();
    assert_eq!(refused.code(), code, "{refused}");
    refused
}

fn limits(journal: &[(i64, Fact)]) -> Vec<String> {
    let limits = journal.iter().filter_map(|(_, fact)| match fact {
        Fact::LimitSet { name, .. } => Some(name.clone()),
        _ => None,
    });
    limits.collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_is_served_with_a_token_that_the_server_knows_and_with_no_other() {
    let tokens = Tokens::new("clients");
    let Some(cluster) = tokens.cluster("clients", &[]).await else { return };
    let right = tokens.of("publisher");
    done(&cluster, right, &["set-limit", "right", "1"]).await;

    let wrong = random();
    let (_, epoch) = cluster.lease().await.unwrap();
    for env in [&[][..], &[("OSTRO_TOKEN", wrong.as_str())]] {
        for arguments in [&["leader"][..], &["set-limit", "refused", "1"], &["get-run", "1"]] {
            let (succeeded, said) = command(&cluster, env, arguments);
            assert!(!succeeded && said.contains("valid authentication credentials"), "{arguments:?}: {said}");
            assert!(!said.contains(&wrong), "{said}");
        }
    }
    let (_, said) = command(&cluster, &[], &["leader"]);
    assert!(said.contains("OSTRO_TOKEN_FILE"), "it does not say what to set: {said}");

    // A read and a change, by either setting.
    let file = cluster.directory.join("token");
    std::fs::write(&file, format!("{right}\n")).unwrap();
    let file = file.to_str().unwrap();
    for env in [&[("OSTRO_TOKEN", right)][..], &[("OSTRO_TOKEN_FILE", file), ("OSTRO_TOKEN", wrong.as_str())]] {
        let (succeeded, said) = command(&cluster, env, &["leader"]);
        assert!(succeeded && said.starts_with(&format!("{epoch}\t")), "{said}");
        let (succeeded, said) = command(&cluster, env, &["set-limit", "right too", "1"]);
        assert!(succeeded, "{said}");
    }
    let set = limits(&cluster.journal().await);
    assert!(set.contains(&"right too".to_owned()) && !set.contains(&"refused".to_owned()), "{set:?}");

    let log = cluster.log(0) + &cluster.log(1) + &cluster.log(2);
    let refusals: Vec<_> = log.lines().filter(|line| line.contains("/ostro.v2.Control/SetLimit")).collect();
    assert!(refusals.len() >= 2 && refusals.iter().all(|line| line.contains("WARN")), "{log}");
    assert!(!log.contains(&wrong) && !log.contains(&sha256(wrong.as_bytes())), "{log}");
    tokens.unsaid(&cluster);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_attaches_with_a_token_and_a_run_completes() {
    const MODULE: &str = "tests.flows.end_to_end";
    let Some(python) = test_python() else { return };
    let tokens = Tokens::new("agents");
    let Some(cluster) = tokens.cluster("agents", &[]).await else { return };
    let publisher = tokens.of("publisher");
    let out = cluster.directory.join("ir");
    let (_, limits) = compile(&python, MODULE, "p", &out);
    for (limit, capacity) in limits {
        done(&cluster, publisher, &["set-limit", &limit, &capacity.to_string()]).await;
    }
    done(&cluster, publisher, &["put-flow", out.join("chain.json").to_str().unwrap()]).await;
    let run = done(&cluster, publisher, &["trigger", "chain", "k", r#"{"n": 3}"#]).await;
    let run: i64 = run.split('\t').next().unwrap().parse().unwrap();

    let start = |name: &str, env: &[(&str, String)]| {
        RealAgent::start_as(&cluster, name, &python, MODULE, "p", 4, Duration::from_secs(1), env)
    };
    let mut without = start("without", &[]);
    let deadline = Instant::now() + Duration::from_secs(60);
    let why = loop {
        let log = without.log();
        if let Some(line) = log.lines().find(|line| line.contains("cannot attach") && line.contains("OSTRO_TOKEN")) {
            break line.to_owned();
        }
        without.check_alive();
        assert!(Instant::now() < deadline, "it never says why it cannot attach: {log}");
        sleep(Duration::from_millis(50)).await;
    };
    assert!(why.contains("valid authentication credentials"), "{why}");
    assert!(!without.log().contains("attached"), "{}", without.log());
    assert_eq!(without.stop(), Vec::<String>::new());

    let mut agent = start("with", &[("OSTRO_TOKEN", tokens.of("agents").to_owned())]);
    let end = loop {
        if let Some(end) = ends(&cluster.journal().await).get(&run) {
            break *end;
        }
        agent.check_alive();
        assert!(Instant::now() < deadline, "the run did not end: {}\n{}", agent.log(), agent.output());
        sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(end, RunEnd::Succeeded, "{}", agent.output());
    // The leader says whose token the agent connected with, which need not have the agent's name.
    let connected =
        |line: &str| line.contains("connected") && line.contains(r#""with""#) && line.contains(r#""agents""#);
    assert!((0..3).any(|server| cluster.log(server).lines().any(connected)), "no line says who connected");
    assert_eq!(agent.stop(), Vec::<String>::new());
    tokens.unsaid(&cluster);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// The first overview that this console gives to `token`, with the leader's agents, for which a standby asks it.
async fn overview(browser: &mut Browser, token: &str) -> console::Overview {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let answer = browser.get_overview(from(token, GetOverviewRequest {})).await.map(tonic::Response::into_inner);
        if let Ok(overview) = &answer
            && overview.head.as_ref().is_some_and(|head| head.agents_known)
        {
            return answer.unwrap();
        }
        assert!(Instant::now() < deadline, "the agents are never known: {answer:?}");
        sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_sent_to_a_standbys_console_reaches_the_leader_in_the_persons_name() {
    let app = app("behalf");
    let tokens = Tokens::new("behalf");
    let more = [("OSTRO_CONSOLE_DIR", app.to_str().unwrap()), ("RUST_LOG", "info,ostro_server::identity=debug")];
    let Some(cluster) = tokens.cluster("behalf", &more).await else { return };
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, tokens.of("publisher"), &["put-flow", file.to_str().unwrap()]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let person = tokens.of(PERSON);
    let trigger = |key: &str| console::TriggerRequest { flow: "f".into(), key: key.into(), ..Default::default() };

    // Of what the leader logs of a call in somebody's name.
    let told = |rpc: &str| {
        let log = cluster.log(leader);
        let line = log.lines().find(|line| line.contains("on behalf of") && line.contains(rpc)).map(str::to_owned);
        line.unwrap_or_else(|| panic!("the leader was not told of {rpc}: {log}"))
    };
    let mut standby = browser(&cluster.consoles()[(leader + 1) % 3], false);
    overview(&mut standby, person).await;
    let run = standby.trigger(from(person, trigger("theirs"))).await.unwrap().into_inner().run;
    standby.cancel(from(person, console::CancelRequest { run })).await.unwrap();
    for rpc in ["/ostro.v2.Control/Trigger", "/ostro.v2.Control/Cancel"] {
        let line = told(rpc);
        assert!(line.contains(&format!("{PERSON:?}")) && line.contains(&format!("{SERVER_NAME:?}")), "{line}");
        assert!(line.contains("data-eng"), "without the person's groups: {line}");
    }
    // The leader's own answer to a change is the person's to read.
    let paused = console::SetPausedRequest { flow: "f".into(), paused: true };
    let status = refused(standby.set_paused(from(person, paused)).await, Code::FailedPrecondition);
    assert!(status.message().contains("schedule-pause"), "{status}");
    told("/ostro.v2.Control/SetPaused");

    // Each console, the leader's too, needs a token for each call and none for the page.
    for console in cluster.consoles() {
        let mut browser = browser(&console, false);
        overview(&mut browser, person).await;
        refused(browser.get_overview(GetOverviewRequest {}).await, Code::Unauthenticated);
        refused(browser.trigger(trigger("nobody's")).await, Code::Unauthenticated);
        refused(browser.trigger(from(&random(), trigger("nobody's"))).await, Code::Unauthenticated);
    }
    let created = |(_, fact): &(i64, Fact)| match fact {
        Fact::RunCreated { key, .. } => Some(key.clone()),
        _ => None,
    };
    assert_eq!(cluster.journal().await.iter().filter_map(created).collect::<Vec<_>>(), ["theirs"]);
    tokens.unsaid(&cluster);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_server_may_speak_for_somebody_else() {
    let tokens = Tokens::new("speaks");
    let Some(cluster) = tokens.cluster("speaks", &[]).await else { return };
    done(&cluster, tokens.of("publisher"), &["set-limit", "before", "1"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let mut leader = client(&cluster.addresses()[leader]);
    let speaking = |token: &str| {
        let mut request = from(token, proto::SetLimitRequest { name: "after".into(), capacity: 1 });
        let person = r#"{"name": "somebody", "groups": ["system:servers"], "proven": "token"}"#;
        request.metadata_mut().insert("x-ostro-for", person.parse().unwrap());
        request
    };
    for name in ["publisher", "agents"] {
        refused(leader.set_limit(speaking(tokens.of(name))).await, Code::PermissionDenied);
    }
    refused(leader.set_limit(speaking(&random())).await, Code::Unauthenticated);
    assert_eq!(limits(&cluster.journal().await), ["before"]);
    leader.set_limit(speaking(tokens.of(SERVER_NAME))).await.unwrap();
    assert_eq!(limits(&cluster.journal().await), ["before", "after"]);
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_that_is_taken_out_of_the_file_is_refused_within_two_seconds() {
    let mut tokens = Tokens::new("withdrawn");
    let Some(cluster) = tokens.cluster("withdrawn", &[]).await else { return };
    done(&cluster, tokens.of("publisher"), &["set-limit", "waits for a leader", "1"]).await;
    let ask = async |server: usize, name: &str| {
        client(&cluster.addresses()[server]).leader(from(tokens.of(name), proto::LeaderRequest {})).await
    };
    let attach = async |name: &str| {
        let (_silent, messages) = tokio::sync::mpsc::channel::<FromAgent>(1);
        client(&cluster.addresses()[0]).attach(from(tokens.of(name), ReceiverStream::new(messages))).await.map(drop)
    };
    for server in 0..3 {
        ask(server, PERSON).await.unwrap();
    }
    tokens.write(|name| name != PERSON);
    let withdrawn = Instant::now();
    for server in 0..3 {
        while ask(server, PERSON).await.is_ok() {
            assert!(withdrawn.elapsed() < Duration::from_secs(2), "server {server} still takes it");
            sleep(Duration::from_millis(20)).await;
        }
        assert!(withdrawn.elapsed() < Duration::from_secs(2), "{:?}", withdrawn.elapsed());
        refused(ask(server, PERSON).await, Code::Unauthenticated);
        ask(server, "publisher").await.unwrap();
    }
    refused(attach(PERSON).await, Code::Unauthenticated);

    // Another token for the same name: the file has the same size, and here the same time too, as what copies files or
    // unpacks them may give it.
    let time = std::fs::metadata(&tokens.file).unwrap().modified().unwrap();
    let old =
        std::mem::replace(tokens.known.iter_mut().find(|(name, _)| *name == "agents").unwrap(), ("agents", random()));
    let copy = Tokens { file: tokens.file.with_extension("copy"), known: tokens.known.clone() };
    copy.write(|name| name != PERSON);
    std::fs::File::options().write(true).open(&copy.file).unwrap().set_modified(time).unwrap();
    std::fs::rename(&copy.file, &tokens.file).unwrap();
    let replaced = Instant::now();
    for address in cluster.addresses() {
        let asked = async |token: &str| client(&address).leader(from(token, proto::LeaderRequest {})).await;
        while asked(&old.1).await.is_ok() {
            assert!(replaced.elapsed() < Duration::from_secs(2), "{address} still takes the token before");
            sleep(Duration::from_millis(20)).await;
        }
        assert!(replaced.elapsed() < Duration::from_secs(2), "{:?}", replaced.elapsed());
        refused(asked(&old.1).await, Code::Unauthenticated);
        asked(tokens.of("agents")).await.unwrap();
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// What a trigger without or with a token at this console comes to, once its server is up and knows the leader.
async fn triggered(console: &str, token: Option<&str>) -> Result<i64, Status> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut browser = browser(console, false);
    loop {
        let message = console::TriggerRequest { flow: "f".into(), key: "k".into(), ..Default::default() };
        let request = token.map_or_else(|| Request::new(message.clone()), |token| from(token, message.clone()));
        match browser.trigger(request).await {
            Err(early)
                // `Unknown` is a connection that nobody takes yet.
                if matches!(early.code(), Code::Unavailable | Code::Unknown)
                    && !early.message().contains("refused this server")
                    && Instant::now() < deadline =>
            {
                sleep(Duration::from_millis(50)).await;
            }
            answer => return answer.map(|reply| reply.into_inner().run),
        }
    }
}

fn runs(journal: &[(i64, Fact)]) -> usize {
    journal.iter().filter(|(_, fact)| matches!(fact, Fact::RunCreated { .. })).count()
}

/// How often this server warned that it passes on changes of callers whom it did not ask.
fn warned(log: &str) -> usize {
    log.lines().filter(|line| line.contains("WARN") && line.contains("did not ask who they are")).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_standby_changes_nothing_in_its_own_name() {
    let app = app("own");
    let tokens = Tokens::new("own");
    let dir = ("OSTRO_CONSOLE_DIR", app.to_str().unwrap());
    let Some(mut cluster) = tokens.cluster("own", &[dir]).await else { return };
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, tokens.of("publisher"), &["put-flow", file.to_str().unwrap()]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let standby = (leader + 1) % 3;
    let console = cluster.consoles()[standby].clone();
    let mut again = |env: &[(&str, &str)]| {
        cluster.servers[standby].kill();
        cluster.env = [&[dir], env].concat().iter().map(|(name, value)| ((*name).into(), (*value).into())).collect();
        cluster.servers[standby] = cluster.server(standby);
    };

    // One whose deployment misses the file: it lets everybody in, and the leader does not take that for its own wish.
    again(&[("OSTRO_TOKEN", tokens.of(SERVER_NAME))]);
    let status = refused(triggered(&console, None).await, Code::Unauthenticated);
    assert!(status.message().contains(SERVER_NAME) && status.message().contains("asked nobody"), "{status}");

    // One that the leader knows and does not take for a server, and one that it does not know. The person's token is
    // good, and the answer says whose is not.
    let file = tokens.file.to_str().unwrap();
    again(&[("OSTRO_TOKENS", file), ("OSTRO_TOKEN", tokens.of("publisher"))]);
    let status = refused(triggered(&console, Some(tokens.of(PERSON))).await, Code::Unavailable);
    assert!(status.message().contains("publisher") && status.message().contains("system:servers"), "{status}");
    again(&[("OSTRO_TOKENS", file), ("OSTRO_TOKEN", &random())]);
    let status = refused(triggered(&console, Some(tokens.of(PERSON))).await, Code::Unavailable);
    assert!(status.message().contains("refused this server"), "{status}");

    assert_eq!(runs(&cluster.journal().await), 0);
    let log = cluster.log(leader);
    let told = |line: &&str| line.contains("WARN") && line.contains(SERVER_NAME) && line.contains("Control/Trigger");
    assert_eq!(log.lines().filter(told).count(), 1, "{log}");
    assert_eq!([leader, standby].map(|server| warned(&cluster.log(server))), [0, 1], "{}", cluster.log(standby));
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

/// As when tokens are brought in: each server has its own before any has the file.
#[tokio::test(flavor = "multi_thread")]
async fn servers_with_tokens_of_their_own_and_no_file_pass_changes_on() {
    let app = app("before");
    let env = [("OSTRO_TOKEN", &*random()), ("OSTRO_CONSOLE_DIR", app.to_str().unwrap())];
    let Some(mut cluster) = Cluster::start("before", &env).await else { return };
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, "nobody-asks", &["put-flow", file.to_str().unwrap()]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    triggered(&cluster.consoles()[(leader + 1) % 3], None).await.unwrap();
    assert_eq!(runs(&cluster.journal().await), 1);
    assert_eq!([0, 1, 2].map(|server| warned(&cluster.log(server))), [1; 3], "{}", cluster.log(0));

    // The first to have the file names a person, whom the leader does not take from it yet.
    let tokens = Tokens::new("before");
    let standby = (leader + 1) % 3;
    cluster.servers[standby].kill();
    cluster.env.push(("OSTRO_TOKENS".into(), tokens.file.to_str().unwrap().into()));
    cluster.servers[standby] = cluster.server(standby);
    let status = refused(triggered(&cluster.consoles()[standby], Some(tokens.of(PERSON))).await, Code::Unavailable);
    assert!(status.message().contains("OSTRO_TOKENS") && !status.message().contains("system:servers"), "{status}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_became_a_pipe_holds_up_neither_a_server_nor_its_end() {
    let tokens = Tokens::new("pipe");
    let Some(mut cluster) = tokens.cluster("pipe", &[]).await else { return };
    done(&cluster, tokens.of("publisher"), &["set-limit", "waits for a leader", "1"]).await;
    let pipe = tokens.file.with_extension("pipe");
    assert!(Command::new("mkfifo").arg(&pipe).status().unwrap().success());
    std::fs::rename(&pipe, &tokens.file).unwrap();
    let count =
        |cluster: &Cluster, what: &str| (0..3).map(|n| cluster.log(n).matches(what).count()).collect::<Vec<_>>();
    sleep(Duration::from_secs(4)).await;
    assert_eq!(count(&cluster, "not a regular file"), [1; 3], "{}", cluster.log(0));
    for address in cluster.addresses() {
        client(&address).leader(from(tokens.of(PERSON), proto::LeaderRequest {})).await.unwrap();
    }
    for server in &mut cluster.servers {
        server.terminate();
        let ended = server.wait(Duration::from_secs(10));
        assert!(ended.is_some_and(|status| status.success()), "{ended:?}");
    }
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// `serve` with these settings, which ends by itself before it looks for a database.
fn not_started(env: &[(&str, &str)]) -> String {
    let mut command = Command::new(SERVER);
    for name in ostro_blob::VARIABLES.iter().chain(&CALLERS) {
        command.env_remove(name);
    }
    command.arg("serve").env("OSTRO_DATABASE_URL", "postgres://127.0.0.1:1/none").envs(env.iter().copied());
    let output = command.output().unwrap();
    assert!(!output.status.success(), "{env:?}");
    String::from_utf8(output.stderr).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_listens_beyond_this_machine_with_tokens_or_when_it_is_told_to_ask_nobody() {
    let tokens = Tokens::new("listens");
    let file = tokens.file.to_str().unwrap();
    let said = not_started(&[("OSTRO_LISTEN", "0.0.0.0:0")]);
    assert!(said.contains("OSTRO_NO_AUTH=yes") && said.contains("OSTRO_TOKENS"), "{said}");
    // They contradict each other wherever it listens.
    for listen in ["0.0.0.0:0", "127.0.0.1:0"] {
        let said = not_started(&[("OSTRO_LISTEN", listen), ("OSTRO_TOKENS", file), ("OSTRO_NO_AUTH", "yes")]);
        assert!(said.contains("OSTRO_TOKENS and OSTRO_NO_AUTH=yes"), "{said}");
    }

    let Some(cluster) = Cluster::start("listens", &[]).await else { return };
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let log = cluster.directory.join("open.log");
    let mut server = Command::new(SERVER);
    server.arg("serve").env("OSTRO_DATABASE_URL", &cluster.url).env("OSTRO_LISTEN", format!("0.0.0.0:{port}"));
    for name in CALLERS {
        server.env_remove(name);
    }
    server.env("OSTRO_TOKENS", file).env_remove("OSTRO_HISTORY_URL");
    let mut server = server.stderr(std::fs::File::create(&log).unwrap()).spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let address = format!("http://127.0.0.1:{port}");
    let answered = loop {
        let request = from(tokens.of(PERSON), proto::LeaderRequest {});
        let answer = client(&address).leader(request).await;
        if answer.is_ok() || Instant::now() > deadline {
            break answer.map(drop);
        }
        sleep(Duration::from_millis(50)).await;
    };
    let nobody = client(&address).leader(proto::LeaderRequest {}).await;
    server.kill().unwrap();
    server.wait().unwrap();
    let log = std::fs::read_to_string(&log).unwrap();
    assert!(answered.is_ok(), "{answered:?}: {log}");
    refused(nobody, Code::Unauthenticated);
    let warned = log.lines().filter(|line| line.contains("WARN") && line.contains("unencrypted")).count();
    assert_eq!(warned, 1, "{log}");
    // On loopback nothing crosses a network, and the others have no tokens.
    assert!((0..3).all(|server| !cluster.log(server).contains("unencrypted")));
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

#[test]
fn a_file_of_tokens_that_is_wrong_stops_the_start_with_the_reason() {
    let tokens = Tokens::new("wrong");
    let digest = sha256(b"x");
    let start = |file: &Path| not_started(&[("OSTRO_TOKENS", file.to_str().unwrap())]);
    let twice = json!([{"sha256": digest, "name": "a", "groups": []}, {"sha256": digest, "name": "b", "groups": []}]);
    for (text, why) in [("not json", "line 1"), ("[]", "names nobody"), (&*twice.to_string(), "entry 2")] {
        std::fs::write(&tokens.file, text).unwrap();
        let said = start(&tokens.file);
        assert!(said.contains("OSTRO_TOKENS") && said.contains(why) && !said.contains(&digest), "{said}");
    }
    let said = start(&tokens.file.with_extension("gone"));
    assert!(said.contains("OSTRO_TOKENS") && said.contains("No such file"), "{said}");
    // A read of a pipe waits for whoever writes to it.
    let pipe = tokens.file.with_extension("pipe");
    assert!(Command::new("mkfifo").arg(&pipe).status().unwrap().success());
    let said = start(&pipe);
    std::fs::remove_file(&pipe).unwrap();
    assert!(said.contains("OSTRO_TOKENS") && said.contains("not a regular file"), "{said}");
    assert!(start(&std::env::temp_dir()).contains("not a regular file"));
    // Set and empty is a mistake, and not a wish for a server that asks nobody.
    assert!(start(Path::new("")).contains("OSTRO_TOKENS"));
    // A token where the file's name belongs.
    let said = start(Path::new(&digest));
    assert!(said.contains("OSTRO_TOKENS") && !said.contains(&digest), "{said}");
}

/// A service outside the cluster, which answers over HTTP. Down once it is dropped.
struct Service {
    address: String,
    /// The head and the body of each request.
    asked: Arc<Mutex<Vec<(String, String)>>>,
    serving: JoinHandle<()>,
}

impl Service {
    /// `answer` is given the path and the body.
    async fn start(answer: impl Fn(&str, &str) -> (u16, Json) + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let (answer, heard) = (Arc::new(answer), asked.clone());
        let serving = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (answer, heard) = (answer.clone(), heard.clone());
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let (head, body) = loop {
                        if stream.read_buf(&mut request).await.unwrap() == 0 {
                            return;
                        }
                        let text = String::from_utf8(request.clone()).unwrap();
                        let Some((head, body)) = text.split_once("\r\n\r\n") else { continue };
                        let length = head.lines().find_map(|line| line.strip_prefix("content-length: "));
                        if body.len() >= length.map_or(0, |length| length.parse().unwrap()) {
                            break (head.to_owned(), body.to_owned());
                        }
                    };
                    let (status, body) = answer(head.split(' ').nth(1).unwrap(), &body);
                    heard.lock().unwrap().push((head, request_body(&request)));
                    let body = body.to_string();
                    let head = format!("HTTP/1.1 {status} So\r\ncontent-length: {}\r\n\r\n", body.len());
                    drop(stream.write_all((head + &body).as_bytes()).await);
                });
            }
        });
        Self { address, asked, serving }
    }

    /// How many requests have this in the head or the body.
    fn times(&self, what: &str) -> usize {
        self.asked.lock().unwrap().iter().filter(|(head, body)| head.contains(what) || body.contains(what)).count()
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

fn request_body(request: &[u8]) -> String {
    std::str::from_utf8(request).unwrap().split_once("\r\n\r\n").unwrap().1.to_owned()
}

/// A key of a sign-in provider, made for the test.
#[derive(Clone)]
struct Signer {
    id: &'static str,
    private: EncodingKey,
}

impl Signer {
    fn new(id: &'static str) -> Self {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        Self { id, private: EncodingKey::from_ec_der(&key.serialize_der()) }
    }

    fn public(&self) -> Json {
        let mut key = serde_json::to_value(Jwk::from_encoding_key(&self.private, Algorithm::ES256).unwrap()).unwrap();
        key["kid"] = self.id.into();
        key
    }

    /// A token that ends in so many seconds, for a person of these groups.
    fn token(&self, issuer: &str, ends: i64, groups: &[&str]) -> String {
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs();
        let claims = json!({
            "iss": issuer, "exp": now.checked_add_signed(ends).unwrap(), "aud": "account", "azp": "console",
            "preferred_username": PERSON.to_ascii_uppercase(), "groups": groups,
        });
        let header = Header { kid: Some(self.id.into()), ..Header::new(Algorithm::ES256) };
        encode(&header, &claims, &self.private).unwrap()
    }
}

/// A sign-in provider with these keys, and its issuer.
async fn provider(keys: &Arc<Mutex<Vec<Signer>>>) -> (Service, String) {
    let keys = keys.clone();
    let issuer = Arc::new(Mutex::new(String::new()));
    let service = Service::start({
        let issuer = issuer.clone();
        move |path, _| match path {
            "/realms/main/.well-known/openid-configuration" => {
                let issuer = issuer.lock().unwrap().clone();
                let keys = format!("{issuer}/certs");
                (200, json!({"issuer": issuer, "jwks_uri": keys, "token_endpoint": "elsewhere"}))
            }
            "/realms/main/certs" => {
                let keys: Vec<_> = keys.lock().unwrap().iter().map(Signer::public).collect();
                (200, json!({"keys": keys}))
            }
            _ => (404, json!({})),
        }
    })
    .await;
    let named = format!("{}/realms/main", service.address);
    issuer.lock().unwrap().clone_from(&named);
    (service, named)
}

/// What this server answers to `token` once it is up and has the provider's keys.
async fn let_in(address: &str, token: &str) -> Result<(), Status> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let answer = client(address).leader(from(token, proto::LeaderRequest {})).await.map(drop);
        let early = |refused: &Status| {
            matches!(refused.code(), Code::Unavailable | Code::Unknown) && !refused.message().contains("sign-in")
                || refused.message().contains("keys are not available")
        };
        if !answer.as_ref().is_err_and(early) || Instant::now() > deadline {
            return answer;
        }
        sleep(Duration::from_millis(50)).await;
    }
}

/// Asks to change something for somebody else, as only a server may.
async fn speaks_for_another(address: &str, token: &str) -> Result<(), Status> {
    let mut request = from(token, proto::SetLimitRequest { name: "for another".into(), capacity: 1 });
    let person = r#"{"name": "somebody", "groups": [], "proven": "token"}"#;
    request.metadata_mut().insert("x-ostro-for", person.parse().unwrap());
    client(address).set_limit(request).await.map(drop)
}

/// How many warnings of this server say that groups were not taken.
fn not_taken(log: &str) -> usize {
    log.lines().filter(|line| line.contains("WARN") && line.contains("are not taken") && line.contains(PERSON)).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_that_the_provider_signed_lets_a_client_in_beside_those_of_the_file() {
    let keys = Arc::new(Mutex::new(vec![Signer::new("first")]));
    let (provider, issuer) = provider(&keys).await;
    let env = [
        ("OSTRO_AUTH", "oidc"),
        ("OSTRO_OIDC_ISSUER", &*issuer),
        ("OSTRO_OIDC_CLIENTS", "mobile,console"),
        ("OSTRO_OIDC_INSECURE_HTTP", "yes"),
    ];
    let tokens = Tokens::new("oidc");
    let Some(cluster) = tokens.cluster("oidc", &env).await else { return };
    let first = keys.lock().unwrap()[0].clone();
    let good = first.token(&issuer, 300, &["data-eng"]);
    for address in cluster.addresses() {
        let_in(&address, &good).await.unwrap();
    }
    assert_eq!((provider.times("openid-configuration"), provider.times("/certs")), (3, 3));
    done(&cluster, &good, &["set-limit", "by a person", "1"]).await;
    done(&cluster, tokens.of("publisher"), &["set-limit", "by the file", "1"]).await;

    let expired = first.token(&issuer, -120, &["data-eng"]);
    let foreign = first.token("https://sso.example.com/realms/main", 300, &["data-eng"]);
    for (token, why) in [(&expired, "expired"), (&foreign, &*issuer), (&random(), "signed token")] {
        let (succeeded, said) = command(&cluster, &[("OSTRO_TOKEN", token)], &["set-limit", "refused", "1"]);
        assert!(!succeeded && said.contains(why) && !said.contains(token.as_str()), "{said}");
    }

    // A new key of the provider is looked for when somebody comes with it.
    let second = Signer::new("second");
    let new = second.token(&issuer, 300, &[]);
    keys.lock().unwrap().push(second);
    for address in cluster.addresses() {
        let_in(&address, &new).await.unwrap();
        refused(let_in(&address, &Signer::new("third").token(&issuer, 300, &[])).await, Code::Unauthenticated);
    }
    assert_eq!(provider.times("/certs"), 6);

    // The name of the servers' group, in either spelling, makes no server of a person.
    let (leader, _) = cluster.lease().await.unwrap();
    let address = &cluster.addresses()[leader];
    let posing = first.token(&issuer, 300, &["system:servers", "/system:servers", "data-eng"]);
    for _ in 0..2 {
        refused(speaks_for_another(address, &posing).await, Code::PermissionDenied);
    }
    assert_eq!(not_taken(&cluster.log(leader)), 1, "{}", cluster.log(leader));

    // With the provider gone, those whose keys are held still come in.
    drop(provider);
    let_in(address, &good).await.unwrap();
    assert_eq!(limits(&cluster.journal().await), ["by a person", "by the file"]);
    tokens.unsaid(&cluster);
    let log = cluster.log(0) + &cluster.log(1) + &cluster.log(2);
    assert!([&good, &expired, &foreign, &new, &posing].iter().all(|token| !log.contains(token.as_str())), "{log}");
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_leader_hears_from_a_standby_who_signed_in_and_how() {
    let app = app("signed");
    let keys = Arc::new(Mutex::new(vec![Signer::new("k")]));
    // Discovery is not asked where a setting says where the keys are, so the issuer may be out of reach.
    let (provider, reached) = provider(&keys).await;
    let (issuer, keys_url) = ("https://sso.example.com/realms/main", format!("{reached}/certs"));
    let env = [
        ("OSTRO_AUTH", "oidc"),
        ("OSTRO_OIDC_ISSUER", issuer),
        ("OSTRO_OIDC_JWKS_URL", &*keys_url),
        ("OSTRO_OIDC_AUDIENCES", "ostro,account"),
        ("OSTRO_OIDC_INSECURE_HTTP", "yes"),
        ("OSTRO_CONSOLE_DIR", app.to_str().unwrap()),
        ("RUST_LOG", "info,ostro_server::identity=debug"),
    ];
    let tokens = Tokens::new("signed");
    let Some(cluster) = tokens.cluster("signed", &env).await else {
        std::fs::remove_dir_all(&app).unwrap();
        return;
    };
    let file = cluster.directory.join("f.json");
    std::fs::write(&file, flow("f", &[("a", &[])], None)).unwrap();
    done(&cluster, tokens.of("publisher"), &["put-flow", file.to_str().unwrap()]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let standby = (leader + 1) % 3;
    let person = keys.lock().unwrap()[0].token(issuer, 300, &["/data-eng", "system:servers", "/system:servers"]);
    let_in(&cluster.addresses()[standby], &person).await.unwrap();

    triggered(&cluster.consoles()[standby], Some(&person)).await.unwrap();
    assert_eq!(runs(&cluster.journal().await), 1);
    let log = cluster.log(leader);
    let told = log.lines().find(|line| line.contains("on behalf of") && line.contains("Control/Trigger"));
    let told = told.unwrap_or_else(|| panic!("the leader was not told: {log}"));
    for what in [&*format!("{PERSON:?}"), &format!("{SERVER_NAME:?}"), r#"["data-eng"]"#, "oidc"] {
        assert!(told.contains(what), "without {what}: {told}");
    }
    assert_eq!((provider.times("openid-configuration"), provider.times("/certs")), (0, 3));
    std::fs::remove_dir_all(&cluster.directory).unwrap();
    std::fs::remove_dir_all(&app).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn another_service_is_asked_whose_a_token_is_and_nobody_is_let_in_without_its_answer() {
    let [short, long, nobody, odd] = [(); 4].map(|()| random());
    let service = Service::start({
        let [short, long, nobody] = [&short, &long, &nobody].map(Clone::clone);
        move |_, body| {
            let token = serde_json::from_str::<Json>(body).unwrap()["token"].as_str().unwrap().to_owned();
            let somebody = json!({"authenticated": true, "name": PERSON, "groups": ["data-eng", "system:servers"]});
            let mut lasting = somebody.clone();
            lasting["expires_s"] = 60.into();
            match token {
                token if token == short => (200, somebody),
                token if token == long => (200, lasting),
                token if token == nobody => (200, json!({"authenticated": false})),
                _ => (500, somebody),
            }
        }
    })
    .await;
    let tokens = Tokens::new("webhook");
    let own = random();
    let own_file = tokens.file.with_extension("own");
    std::fs::write(&own_file, format!("{own}\n")).unwrap();
    let url = format!("{}/whose", service.address);
    let env = [
        ("OSTRO_AUTH", "webhook"),
        ("OSTRO_AUTH_WEBHOOK", &*url),
        ("OSTRO_AUTH_WEBHOOK_INSECURE_HTTP", "yes"),
        ("OSTRO_AUTH_WEBHOOK_TOKEN_FILE", own_file.to_str().unwrap()),
    ];
    let Some(cluster) = tokens.cluster("webhook", &env).await else {
        std::fs::remove_file(&own_file).unwrap();
        return;
    };
    done(&cluster, tokens.of("publisher"), &["set-limit", "by the file", "1"]).await;
    let (leader, _) = cluster.lease().await.unwrap();
    let address = &cluster.addresses()[leader];

    for _ in 0..2 {
        let_in(address, &short).await.unwrap();
        let_in(address, &long).await.unwrap();
        let status = refused(let_in(address, &nobody).await, Code::Unauthenticated);
        assert!(status.message().contains("sign-in service"), "{status}");
    }
    // Its word counts for as long as it says, and a refusal for a moment.
    assert_eq!([&short, &long, &nobody].map(|token| service.times(token)), [2, 1, 1]);
    assert_eq!(service.times("POST /whose HTTP/1.1"), 4);
    assert_eq!(service.times(&format!("authorization: Bearer {own}")), 4);
    assert_eq!(service.times(tokens.of("publisher")), 0, "a token of the file left the server");
    refused(speaks_for_another(address, &long).await, Code::PermissionDenied);
    assert_eq!(not_taken(&cluster.log(leader)), 1);

    let unanswered = async |token: &str| {
        let status = refused(let_in(address, token).await, Code::Unavailable);
        assert_eq!(status.message(), "the sign-in service did not answer");
    };
    unanswered(&odd).await;
    drop(service);
    unanswered(&short).await;
    let_in(address, &long).await.unwrap();
    let_in(address, tokens.of("publisher")).await.unwrap();
    assert_eq!(limits(&cluster.journal().await), ["by the file"]);
    tokens.unsaid(&cluster);
    let log = cluster.log(leader);
    assert!(log.contains("OSTRO_AUTH_WEBHOOK: it answered 500"), "{log}");
    assert!([&short, &long, &nobody, &odd, &own].iter().all(|token| !log.contains(token.as_str())), "{log}");
    std::fs::remove_file(&own_file).unwrap();
    std::fs::remove_dir_all(&cluster.directory).unwrap();
}

/// How many lines of `log` warn of this.
fn warnings(log: &str, of: &str) -> usize {
    log.lines().filter(|line| line.contains("WARN") && line.contains(of)).count()
}

#[test]
fn what_is_odd_about_the_ways_to_sign_in_is_said_at_the_start() {
    let oidc = [
        ("OSTRO_OIDC_ISSUER", "https://sso.example.com/realms/main"),
        ("OSTRO_OIDC_CLIENTS", "console"),
        ("OSTRO_AUTH", "oidc"),
    ];
    let webhook = [("OSTRO_AUTH_WEBHOOK", "https://sign-in.example.com/SECRET"), ("OSTRO_AUTH", "webhook")];
    let tokens = Tokens::new("odd");
    let file = [("OSTRO_TOKENS", tokens.file.to_str().unwrap())];
    // These stand in for the root certificates of the system.
    let roots = |file| [("SSL_CERT_DIR", ""), ("SSL_CERT_FILE", file)];
    let (alone, unused) = ("without OSTRO_TOKENS", "not used, as OSTRO_AUTH is ");
    let (rootless, unread) = ("no root certificate is trusted", "could not be read");

    let said = not_started(&[&webhook[..1], &oidc, &roots("/dev/null")].concat());
    let told = [alone, &format!("{unused}oidc: OSTRO_AUTH_WEBHOOK"), rootless, unread].map(|of| warnings(&said, of));
    assert_eq!(told, [1, 1, 1, 0], "{said}");
    assert!(said.contains("OSTRO_CA_FILE") && !said.contains("are sent to") && !said.contains("SECRET"), "{said}");

    let said = not_started(&[&oidc[..2], &webhook, &roots("/nowhere/roots.pem")].concat());
    let names = format!("{unused}webhook: OSTRO_OIDC_ISSUER, OSTRO_OIDC_CLIENTS");
    assert_eq!([alone, "are sent to", &names, rootless, unread].map(|of| warnings(&said, of)), [1; 5], "{said}");
    assert!(said.contains("/nowhere/roots.pem"), "{said}");

    let said = not_started(&[&webhook[..1], &file].concat());
    assert_eq!([alone, &format!("{unused}none: OSTRO_AUTH_WEBHOOK")].map(|of| warnings(&said, of)), [0, 1], "{said}");
    let said = not_started(&[&oidc[..], &file].concat());
    assert_eq!([alone, unused].map(|of| warnings(&said, of)), [0; 2], "{said}");
    assert!(said.contains("root certificate"), "{said}");
}

#[test]
fn a_wrong_way_to_sign_in_stops_the_start_with_the_reason() {
    let issuer = ("OSTRO_OIDC_ISSUER", "https://sso.example.com/realms/main");
    let clients = ("OSTRO_OIDC_CLIENTS", "console");
    let oidc = ("OSTRO_AUTH", "oidc");
    let webhook = [("OSTRO_AUTH", "webhook"), ("OSTRO_AUTH_WEBHOOK", "https://sign-in.example.com")];
    for way in ["", "OIDC", "ldap"] {
        let said = not_started(&[("OSTRO_AUTH", way)]);
        assert!(said.contains("OSTRO_AUTH") && said.contains("none, oidc or webhook"), "{said}");
    }
    let said = not_started(&[oidc, issuer]);
    assert!(said.contains("OSTRO_OIDC_AUDIENCES") && said.contains("OSTRO_OIDC_CLIENTS"), "{said}");
    let said = not_started(&[oidc, clients, ("OSTRO_OIDC_ISSUER", "http://sso.example.com/realms/main")]);
    assert!(said.contains("OSTRO_OIDC_INSECURE_HTTP") && said.contains("sign tokens"), "{said}");
    let said = not_started(&[webhook[0], ("OSTRO_AUTH_WEBHOOK", "http://sign-in.example.com")]);
    assert!(said.contains("OSTRO_AUTH_WEBHOOK_INSECURE_HTTP"), "{said}");
    for way in [&[oidc, issuer, clients][..], &webhook] {
        let and = |more| not_started(&[way, &[more]].concat());
        let said = and(("OSTRO_NO_AUTH", "yes"));
        assert!(said.contains("OSTRO_AUTH=") && said.contains("OSTRO_NO_AUTH=yes contradict"), "{said}");
        let said = and(("OSTRO_CA_FILE", "/nowhere/ca.pem"));
        assert!(said.contains("OSTRO_CA_FILE") && said.contains("No such file"), "{said}");
        // Whoever signs in may come from beyond this machine: what stops this one is the database that is not there.
        let said = and(("OSTRO_LISTEN", "0.0.0.0:0"));
        assert!(said.contains("unencrypted") && !said.contains("OSTRO_LISTEN"), "{said}");
    }
    // Neither a name nor a file of nobody: as without the setting.
    let said = not_started(&[("OSTRO_AUTH", "none"), ("OSTRO_LISTEN", "0.0.0.0:0")]);
    assert!(said.contains("OSTRO_NO_AUTH=yes") && said.contains("OSTRO_AUTH"), "{said}");
}
