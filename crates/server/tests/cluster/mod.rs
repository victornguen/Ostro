//! Three real server processes on a real Postgres, and agents played by the test: a manual one that says only what
//! the test makes it say, and an honest one that speaks the whole protocol and logs when user code ran.
// Not every suite uses everything.
#![allow(clippy::unwrap_used, clippy::panic, clippy::disallowed_types, dead_code)]

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use base64::prelude::{BASE64_STANDARD, BASE64_URL_SAFE_NO_PAD};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use jsonwebtoken::jwk::Jwk;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use ostro_blob::sha256;
use ostro_core::fact::{self, Cause, Fact, RunEnd};
use ostro_proto::console::console_client::ConsoleClient;
use ostro_proto::v2::control_client::ControlClient;
use ostro_proto::v2::{self as proto, FromAgent, ToAgent, from_agent, to_agent};
use serde_json::{Value as Json, json};
use sha2::{Digest as _, Sha256};
use sqlx::PgPool;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::body::Body;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status, Streaming};
use tonic_web::{GrpcWebCall, GrpcWebClientLayer, GrpcWebClientService};
use tower::Layer as _;

/// The server built from these sources.
pub const SERVER: &str = env!("CARGO_BIN_EXE_ostro-server");

/// How long data is kept.
pub const KEEP: [&str; 3] = ["OSTRO_KEEP_JOURNAL_DAYS", "OSTRO_KEEP_HISTORY_DAYS", "OSTRO_KEEP_AUDIT_DAYS"];

/// Who calls and who may: each test's to say, not that of whoever runs it.
pub const CALLERS: [&str; 32] = [
    "OSTRO_ADMINS",
    "OSTRO_TOKENS",
    "OSTRO_TOKEN",
    "OSTRO_TOKEN_FILE",
    "OSTRO_NO_AUTH",
    "OSTRO_AUTH",
    "OSTRO_OIDC_ISSUER",
    "OSTRO_OIDC_JWKS_URL",
    "OSTRO_OIDC_AUDIENCES",
    "OSTRO_OIDC_CLIENTS",
    "OSTRO_OIDC_NAME_CLAIMS",
    "OSTRO_OIDC_UNVERIFIED_EMAIL",
    "OSTRO_OIDC_GROUPS_CLAIM",
    "OSTRO_OIDC_LEEWAY_S",
    "OSTRO_OIDC_INSECURE_HTTP",
    "OSTRO_OIDC_CLIENT_ID",
    "OSTRO_OIDC_CLIENT_SECRET_FILE",
    "OSTRO_OIDC_SCOPES",
    "OSTRO_OIDC_AUTH_URL",
    "OSTRO_OIDC_TOKEN_URL",
    "OSTRO_SESSION_KEY_FILE",
    "OSTRO_SESSION_HOURS",
    "OSTRO_CONSOLE_URL",
    "OSTRO_CONSOLE_INSECURE_HTTP",
    "OSTRO_CA_FILE",
    "OSTRO_AUTH_WEBHOOK",
    "OSTRO_AUTH_WEBHOOK_INSECURE_HTTP",
    "OSTRO_AUTH_WEBHOOK_TOKEN_FILE",
    "OSTRO_AUTHZ",
    "OSTRO_AUTHZ_WEBHOOK",
    "OSTRO_AUTHZ_WEBHOOK_INSECURE_HTTP",
    "OSTRO_AUTHZ_WEBHOOK_TOKEN_FILE",
];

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

/// Its database and directory are named after the test and this process, so runs of one test from two checkouts do
/// not meet. A cluster dropped while its test passes drops its database and its directory; a failed run leaves both,
/// for its journal and logs. To clean up after one, drop only the database the failure names (the last component of
/// its `see ...` path) with `drop database NAME with (force)`, and remove that directory: other names may belong to
/// runs still going on (one whose pid is a live process is).
///
/// The test must run on the multi-threaded runtime (`#[tokio::test(flavor = "multi_thread")]`): dropping a cluster
/// blocks to drop its database.
pub struct Cluster {
    pub directory: PathBuf,
    pub url: String,
    pub db: PgPool,
    admin_url: String,
    database: String,
    ports: Vec<u16>,
    /// Where each server's console listens, if `OSTRO_CONSOLE_DIR` is among the settings.
    consoles: Vec<u16>,
    /// What each server is started with, `{console}` standing for the host and the port of its own console. A test may
    /// change it between two of them.
    pub env: Vec<(String, String)>,
    pub servers: Vec<Process>,
}

impl Cluster {
    /// A database of its own, and three servers on it. `None`, after saying so, without `TEST_DATABASE_URL`.
    pub async fn start(name: &str, env: &[(&str, &str)]) -> Option<Self> {
        let admin_url = admin_url()?;
        Some(Self::start_on(&admin_url, SERVER, name, env).await)
    }

    /// `start` on the Postgres that `admin_url` names, with servers of `binary`.
    pub async fn start_on(admin_url: &str, binary: &str, name: &str, env: &[(&str, &str)]) -> Self {
        let database = format!("ostro_test_server_{name}_{}", std::process::id());
        let url = make_database(admin_url, &database).await;
        let directory = std::env::temp_dir().join(&database);
        drop(std::fs::remove_dir_all(&directory));
        std::fs::create_dir_all(&directory).unwrap();
        let free_port = |_| std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let mut cluster = Self {
            directory,
            db: PgPool::connect(&url).await.unwrap(),
            url,
            admin_url: admin_url.into(),
            database,
            ports: (0..3).map(free_port).collect(),
            consoles: (0..3).map(free_port).collect(),
            env: env.iter().map(|(name, value)| ((*name).into(), (*value).into())).collect(),
            servers: vec![],
        };
        for server in 0..3 {
            let process = cluster.server_from(server, binary);
            cluster.servers.push(process);
        }
        cluster
    }

    pub fn server(&self, number: usize) -> Process {
        self.server_from(number, SERVER)
    }

    /// Server `number` from another build of `ostro-server`, as in an upgrade.
    pub fn server_from(&self, number: usize, binary: &str) -> Process {
        let mut command = Command::new(binary);
        // One of whoever runs the tests would have every cluster write to one history, or remove what a test looks at.
        command.env_remove("OSTRO_HISTORY_URL");
        for name in ostro_blob::VARIABLES.iter().chain(&CALLERS).chain(&KEEP) {
            command.env_remove(name);
        }
        let console = format!("127.0.0.1:{}", self.consoles[number]);
        let env = self.env.iter().map(|(name, value)| (name, value.replace("{console}", &console)));
        command.arg("serve").env("OSTRO_DATABASE_URL", &self.url).envs(env);
        command.env("OSTRO_LISTEN", format!("127.0.0.1:{}", self.ports[number]));
        if self.env.iter().any(|(name, _)| name == "OSTRO_CONSOLE_DIR") {
            command.env("OSTRO_CONSOLE_LISTEN", format!("127.0.0.1:{}", self.consoles[number]));
        }
        let log = self.directory.join(format!("server{number}.log"));
        let log = std::fs::OpenOptions::new().create(true).append(true).open(log).unwrap();
        Process(command.stderr(Stdio::from(log)).spawn().unwrap())
    }

    pub fn addresses(&self) -> Vec<String> {
        self.ports.iter().map(|port| format!("http://127.0.0.1:{port}")).collect()
    }

    /// Where a browser finds each server's console.
    pub fn consoles(&self) -> Vec<String> {
        self.consoles.iter().map(|port| format!("http://127.0.0.1:{port}")).collect()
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

    /// Waits until each server takes calls: one can be up well after the one that leads.
    pub async fn up(&self, token: &str) {
        let deadline = Instant::now() + Duration::from_secs(60);
        for (server, address) in self.addresses().iter().enumerate() {
            while let Err(early) = client(address).leader(from(token, proto::LeaderRequest {})).await {
                assert!(Instant::now() < deadline, "server {server}: {early}: {}", self.log(server));
                sleep(Duration::from_millis(50)).await;
            }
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

impl Drop for Cluster {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        let flavor = tokio::runtime::Handle::current().runtime_flavor();
        assert_eq!(flavor, tokio::runtime::RuntimeFlavor::MultiThread, "a Cluster needs a multi-threaded runtime");
        self.servers.clear();
        drop_database(&self.admin_url, &self.database);
        drop(std::fs::remove_dir_all(&self.directory)); // a test may have done it
    }
}

fn drop_database(admin_url: &str, database: &str) {
    // `force` also ends the sessions the test itself still holds.
    let sql = format!("drop database if exists {database} with (force)");
    // Drop cannot await; every suite runs on the multi-threaded runtime, where this may block.
    tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(async move {
            // Best effort: the Postgres-failover test has removed its Postgres by now.
            if let Ok(admin) = PgPool::connect(admin_url).await {
                drop(sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await);
            }
        });
    });
}

/// An empty database for the servers' run history. As a cluster's, it is dropped with the test that passes, and stays
/// after one that fails. Declare it before the cluster, so that the servers are gone first.
pub struct HistoryDatabase {
    pub url: String,
    pub db: PgPool,
    admin_url: String,
    database: String,
}

impl HistoryDatabase {
    /// `None`, after saying so, without `TEST_DATABASE_URL`.
    pub async fn make(name: &str) -> Option<Self> {
        let admin_url = admin_url()?;
        let database = format!("ostro_test_server_{name}_history_{}", std::process::id());
        let url = make_database(&admin_url, &database).await;
        Some(Self { db: PgPool::connect(&url).await.unwrap(), url, admin_url, database })
    }

    pub async fn seq(&self) -> i64 {
        history_seq(&self.db).await
    }

    /// Waits until history holds the journal up to `seq`.
    pub async fn reaches(&self, seq: i64) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while self.seq().await < seq {
            assert!(
                Instant::now() < deadline,
                "history is at {}, not at {seq}, see {}",
                self.seq().await,
                self.database
            );
            sleep(Duration::from_millis(20)).await;
        }
    }

    /// The end of every run that history says has ended, by run.
    pub async fn ends(&self) -> HashMap<i64, RunEnd> {
        let sql = "select run, state from history.run where shard = 0 and ended_at_ms is not null";
        let rows: Vec<(i64, String)> = sqlx::query_as(sql).fetch_all(&self.db).await.unwrap();
        rows.into_iter().map(|(run, state)| (run, serde_json::from_value(state.into()).unwrap())).collect()
    }
}

impl Drop for HistoryDatabase {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            drop_database(&self.admin_url, &self.database);
        }
    }
}

/// The seq up to which the history in this database holds the journal; 0 also while it has no tables yet.
pub async fn history_seq(db: &PgPool) -> i64 {
    let sql = "select seq from history.projected where shard = 0";
    sqlx::query_scalar(sql).fetch_optional(db).await.unwrap_or_default().unwrap_or_default()
}

/// An empty database of this name, in the place of any that is there; its URL.
async fn make_database(admin_url: &str, database: &str) -> String {
    let admin = PgPool::connect(admin_url).await.unwrap();
    for sql in [format!("drop database if exists {database} with (force)"), format!("create database {database}")] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
    }
    format!("{}/{database}", admin_url.rsplit_once('/').unwrap().0)
}

/// Stands in for the address of a read-write database service: one port that the test points at the current
/// primary. Repointing drops every open connection, as a real move of the service does. A target is `HOST:PORT`: the
/// tests' Postgres need not be on this machine.
pub struct Forwarder {
    pub port: u16,
    target: tokio::sync::watch::Sender<String>,
    silent: tokio::sync::watch::Sender<()>,
    task: JoinHandle<()>,
}

impl Forwarder {
    pub async fn start(target: String) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (target, moved) = tokio::sync::watch::channel(target);
        let (silent, silenced) = tokio::sync::watch::channel(());
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else { continue };
                let mut moved = moved.clone();
                let to = moved.borrow_and_update().clone();
                let mut silenced = silenced.clone();
                silenced.mark_unchanged();
                tokio::spawn(async move {
                    let Ok(mut outbound) = tokio::net::TcpStream::connect(to).await else { return };
                    tokio::select! {
                        biased; // one that fell silent stays so when the others move
                        // Holds both ends open for as long as the forwarder is there. Postgres waits up to a minute for
                        // one that was still logging in, and drops no database meanwhile.
                        _ = silenced.changed() => while silenced.changed().await.is_ok() {},
                        _ = moved.changed() => {}
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                    }
                });
            }
        });
        Self { port, target, silent, task }
    }

    /// Passes nothing more on the connections that are open, and closes none, as when a host vanishes. New ones work.
    pub fn fall_silent(&self) {
        self.silent.send_replace(());
    }

    /// As [`Forwarder::fall_silent`], and nothing answers on new ones either, for as long as the listener is there.
    pub async fn vanish(&self) -> TcpListener {
        let nobody = TcpListener::bind("127.0.0.1:0").await.unwrap();
        self.fall_silent();
        self.repoint(nobody.local_addr().unwrap().to_string());
        nobody
    }

    pub fn repoint(&self, target: String) {
        self.target.send_replace(target);
    }

    /// `url` with this port, which is on this machine, in the place of its server.
    pub fn url(&self, url: &str) -> String {
        url.replacen(&format!("@{}/", place(url)), &format!("@127.0.0.1:{}/", self.port), 1)
    }
}

/// The server in `postgres://WHO@HOST:PORT/NAME`, as written there.
fn place(url: &str) -> &str {
    url.split_once('@').unwrap().1.split_once('/').unwrap().0
}

/// The same as a target of [`Forwarder`].
pub fn address(url: &str) -> String {
    let place = place(url);
    if place.contains(':') { place.into() } else { format!("{place}:5432") }
}

impl Drop for Forwarder {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The test kit's Postgres primary and standby, `a` and `b`, made and changed by `scripts/pg_pair.sh`. Removed when
/// dropped, their logs saved in `logs` first; left up after a failed assertion, for its journal.
pub struct Pair {
    pub logs: PathBuf,
}

impl Pair {
    pub fn up(mode: &str) -> Self {
        let pair = Self { logs: std::env::temp_dir().join(format!("ostro_gate_logs_{}", std::process::id())) };
        // What an earlier run left is removed without saving its logs: they are not this run's.
        drop(pair.command(&["down"]).env_remove("OSTRO_GATE_LOGS").status());
        drop(std::fs::remove_dir_all(&pair.logs));
        pair.run(&["up", mode]);
        pair
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/pg_pair.sh"));
        command.args(args).env("OSTRO_GATE_LOGS", &self.logs);
        command
    }

    pub fn run(&self, args: &[&str]) -> String {
        let output = self.command(args).output().unwrap();
        let text = String::from_utf8_lossy(&output.stdout).into_owned() + &String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "pg_pair.sh {args:?} failed: {text}");
        text
    }

    pub fn address(node: &str) -> String {
        format!("127.0.0.1:{}", if node == "a" { 55441 } else { 55442 })
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("the Postgres pair is left up to be looked into; `scripts/pg_pair.sh down` removes it");
            return;
        }
        drop(self.command(&["down"]).status());
    }
}

pub fn client(address: &str) -> ControlClient<Channel> {
    // Of an `http://` address or, for a local node, a `unix:` one.
    let channel = Endpoint::from_shared(address.to_owned()).unwrap().connect_lazy();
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

pub async fn enable_feature(addresses: &[String], name: &str) {
    let request = proto::EnableFeatureRequest { name: name.into() };
    ask(addresses, |mut c| {
        let request = request.clone();
        async move { c.enable_feature(request).await }
    })
    .await;
}

/// Returns once the run is committed, so it must never get lost.
pub async fn trigger(addresses: &[String], flow: &str, key: &str) -> proto::TriggerReply {
    trigger_with(addresses, flow, key, "").await
}

/// `trigger` with the run's parameters, a JSON object.
pub async fn trigger_with(addresses: &[String], flow: &str, key: &str, params_json: &str) -> proto::TriggerReply {
    let request = proto::TriggerRequest { flow: flow.into(), key: key.into(), params_json: params_json.into() };
    ask(addresses, |mut c| {
        let request = request.clone();
        async move { c.trigger(request).await }
    })
    .await
}

pub type Web = GrpcWebClientService<Client<HttpConnector, GrpcWebCall<Body>>>;
pub type Origin = Box<dyn FnMut(Request<()>) -> Result<Request<()>, Status> + Send>;
pub type Browser = ConsoleClient<InterceptedService<Web, Origin>>;

/// What the app does in a browser that loaded it from this console.
pub fn browser(console: &str, http2: bool) -> Browser {
    ConsoleClient::with_origin(web(console, http2), console.parse().unwrap())
}

/// What carries a call of that app, whichever it is. A request that names an origin keeps it.
pub fn web(console: &str, http2: bool) -> InterceptedService<Web, Origin> {
    let web = GrpcWebClientLayer::new().layer(Client::builder(TokioExecutor::new()).http2_only(http2).build_http());
    let origin: tonic::metadata::AsciiMetadataValue = console.parse().unwrap();
    let own: Origin = Box::new(move |mut request| {
        if !request.metadata().contains_key("origin") {
            request.metadata_mut().insert("origin", origin.clone());
        }
        Ok(request)
    });
    InterceptedService::new(web, own)
}

/// A directory with a page, for `OSTRO_CONSOLE_DIR`.
pub fn app(name: &str) -> PathBuf {
    let app = std::env::temp_dir().join(format!("ostro_app_{name}_{}", std::process::id()));
    std::fs::create_dir_all(&app).unwrap();
    std::fs::write(app.join("index.html"), "the page").unwrap();
    app
}

/// A bucket of the test's own in the store of the test kit, and the settings that name it.
pub fn bucket(store: &(String, String, String), name: &str) -> (String, Vec<(&'static str, String)>) {
    let bucket = ostro_blob::testing::bucket(store, name, true);
    let values = [store.0.clone(), bucket.clone(), "us-east-1".to_owned(), store.1.clone(), store.2.clone()];
    (bucket, ostro_blob::VARIABLES.into_iter().zip(values).collect())
}

/// `ostro-server put-flow`, with these storage settings and no others.
pub fn put_flow_command(cluster: &Cluster, file: &Path, storage: &[(&str, String)]) -> std::process::Output {
    let mut command = Command::new(SERVER);
    command.arg("put-flow").arg(file).env("OSTRO_SERVERS", cluster.addresses().join(","));
    for name in ostro_blob::VARIABLES.iter().chain(&CALLERS) {
        command.env_remove(name);
    }
    command.envs(storage.iter().map(|(name, value)| (name, value))).output().unwrap()
}

/// What a server of these tests presents to another.
pub const SERVER_NAME: &str = "the servers";

/// Not ASCII, as a person's name may be, and metadata may not.
pub const PERSON: &str = "zo\u{eb}";
/// For the tests of who calls: whoever is known there may do everything, as is the caller that a server names.
pub const ADMINS: (&str, &str) = ("OSTRO_ADMINS", "group:data-eng,user:token:somebody");

/// A file of tokens, each made for the test, and the tokens by their names.
pub struct Tokens {
    pub file: PathBuf,
    pub known: Vec<(&'static str, String)>,
    /// By name.
    pub groups: HashMap<&'static str, Vec<&'static str>>,
}

pub fn random() -> String {
    let mut bytes = [0; 32];
    std::fs::File::open("/dev/urandom").unwrap().read_exact(&mut bytes).unwrap();
    sha256(&bytes)
}

impl Tokens {
    pub fn new(name: &str) -> Self {
        Self::with(name, &[(PERSON, &["data-eng"]), ("publisher", &["data-eng"])])
    }

    /// For the servers, the agents and these callers with their groups.
    pub fn with(name: &str, callers: &[(&'static str, &[&'static str])]) -> Self {
        let file = std::env::temp_dir().join(format!("ostro_tokens_{name}_{}.json", std::process::id()));
        let system: [(_, &[_]); 2] = [(SERVER_NAME, &["system:servers"]), ("agents", &["system:agents"])];
        let all = [&system, callers].concat();
        let known = all.iter().map(|(name, _)| (*name, random())).collect();
        let tokens = Self { file, known, groups: all.iter().map(|(name, groups)| (*name, groups.to_vec())).collect() };
        tokens.write(|_| true);
        tokens
    }

    /// Writes the file with those that `keep` names.
    pub fn write(&self, keep: impl Fn(&str) -> bool) {
        let entry = |(name, token): &(&str, String)| json!({"sha256": sha256(token.as_bytes()), "name": name, "groups": self.groups[name]});
        let entries: Vec<Json> = self.known.iter().filter(|(name, _)| keep(name)).map(entry).collect();
        std::fs::write(&self.file, Json::from(entries).to_string()).unwrap();
    }

    pub fn of(&self, name: &str) -> &str {
        &self.known.iter().find(|(known, _)| *known == name).unwrap().1
    }

    pub async fn cluster(&self, name: &str, more: &[(&str, &str)]) -> Option<Cluster> {
        let env = [("OSTRO_TOKENS", self.file.to_str().unwrap()), ("OSTRO_TOKEN", self.of(SERVER_NAME)), ADMINS];
        Cluster::start(name, &[&env, more].concat()).await
    }

    /// No token and no digest is in what the servers logged.
    pub fn unsaid(&self, cluster: &Cluster) {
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
pub fn command(cluster: &Cluster, env: &[(&str, &str)], arguments: &[&str]) -> (bool, String) {
    let output = command_line(cluster, env, arguments).output().unwrap();
    let said = String::from_utf8(output.stdout).unwrap() + &String::from_utf8(output.stderr).unwrap();
    (output.status.success(), said)
}

/// The same for one that may never end: it is ended then.
pub fn command_within(within: Duration, cluster: &Cluster, env: &[(&str, &str)], arguments: &[&str]) -> (bool, String) {
    let mut command = command_line(cluster, env, arguments);
    let mut child = command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    let (mut out, mut err) = (child.stdout.take().unwrap(), child.stderr.take().unwrap());
    let Some(status) = Process(child).wait(within) else { return (false, format!("it did not end in {within:?}")) };
    let mut said = String::new();
    std::io::Read::read_to_string(&mut out, &mut said).unwrap();
    std::io::Read::read_to_string(&mut err, &mut said).unwrap();
    (status.success(), said)
}

fn command_line(cluster: &Cluster, env: &[(&str, &str)], arguments: &[&str]) -> Command {
    let mut command = Command::new(SERVER);
    for name in ostro_blob::VARIABLES.iter().chain(&CALLERS) {
        command.env_remove(name);
    }
    command.args(arguments).env("OSTRO_SERVERS", cluster.addresses().join(",")).envs(env.iter().copied());
    command
}

/// Repeats a command until a leader is there to take it.
pub async fn done(cluster: &Cluster, token: &str, arguments: &[&str]) -> String {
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

pub fn from<T>(token: &str, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
}

pub fn refused<T: std::fmt::Debug>(answer: Result<T, Status>, code: Code) -> Status {
    let refused = answer.unwrap_err();
    assert_eq!(refused.code(), code, "{refused}");
    refused
}

/// `serve` with these settings, which ends by itself before it looks for a database.
pub fn not_started(env: &[(&str, &str)]) -> String {
    let mut command = Command::new(SERVER);
    for name in ostro_blob::VARIABLES.iter().chain(&CALLERS).chain(&KEEP) {
        command.env_remove(name);
    }
    command.arg("serve").env("OSTRO_DATABASE_URL", "postgres://127.0.0.1:1/none").envs(env.iter().copied());
    let output = command.output().unwrap();
    assert!(!output.status.success(), "{env:?}");
    String::from_utf8(output.stderr).unwrap()
}

/// A service outside the cluster, which answers over HTTP. Down once it is dropped.
pub struct Service {
    pub address: String,
    /// The head and the body of each request.
    pub asked: Arc<Mutex<Vec<(String, String)>>>,
    serving: JoinHandle<()>,
}

impl Service {
    /// `answer` is given the path and the body.
    pub async fn start(answer: impl Fn(&str, &str) -> (u16, Json) + Send + Sync + 'static) -> Self {
        Self::start_whole(move |head, body| {
            let (status, body) = answer(head.split(' ').nth(1).unwrap(), body);
            (status, String::new(), body)
        })
        .await
    }

    /// `answer` is given the whole head and the body, and may add lines to the head of the answer.
    pub async fn start_whole(answer: impl Fn(&str, &str) -> (u16, String, Json) + Send + Sync + 'static) -> Self {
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
                    let (status, more, body) = answer(&head, &body);
                    heard.lock().unwrap().push((head, request_body(&request)));
                    let body = body.to_string();
                    let head = format!("HTTP/1.1 {status} So\r\n{more}content-length: {}\r\n\r\n", body.len());
                    drop(stream.write_all((head + &body).as_bytes()).await);
                });
            }
        });
        Self { address, asked, serving }
    }

    /// How many requests have this in the head or the body.
    pub fn times(&self, what: &str) -> usize {
        self.asked.lock().unwrap().iter().filter(|(head, body)| head.contains(what) || body.contains(what)).count()
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

/// A key of a sign-in provider, made for the test.
#[derive(Clone)]
pub struct Signer {
    pub id: &'static str,
    private: EncodingKey,
}

impl Signer {
    pub fn new(id: &'static str) -> Self {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        Self { id, private: EncodingKey::from_ec_der(&key.serialize_der()) }
    }

    fn public(&self) -> Json {
        let mut key = serde_json::to_value(Jwk::from_encoding_key(&self.private, Algorithm::ES256).unwrap()).unwrap();
        key["kid"] = self.id.into();
        key
    }

    /// A token that ends in so many seconds, for a person of these groups.
    pub fn token(&self, issuer: &str, ends: i64, groups: &[&str]) -> String {
        self.sign(&json!({
            "iss": issuer, "exp": seconds().checked_add_signed(ends).unwrap(), "aud": "account", "azp": "console",
            "preferred_username": PERSON.to_ascii_uppercase(), "groups": groups,
        }))
    }

    pub fn sign(&self, claims: &Json) -> String {
        let header = Header { kid: Some(self.id.into()), ..Header::new(Algorithm::ES256) };
        encode(&header, claims, &self.private).unwrap()
    }
}

/// Seconds since 1970.
pub fn seconds() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::SystemTime::UNIX_EPOCH).unwrap().as_secs()
}

/// The client of the provider that the tests' consoles are, and its secret, which has what a form would change.
pub const CLIENT: (&str, &str) = ("console", "s%+:/&=x");

/// A sign-in provider of the test's own: discovery, its keys, and the code flow, which lets in whoever asks.
pub struct Provider {
    pub service: Service,
    pub issuer: String,
    /// What the next ID tokens say in place of the usual. A null takes a claim away.
    pub claims: Arc<Mutex<Json>>,
    /// Every code, ID token and access token that it gave.
    pub gave: Arc<Mutex<Vec<String>>>,
}

fn fields(form: &str) -> HashMap<String, String> {
    form_urlencoded::parse(form.as_bytes()).into_owned().collect()
}

impl Provider {
    pub async fn start(keys: &Arc<Mutex<Vec<Signer>>>) -> Self {
        let (keys, issuer) = (keys.clone(), Arc::new(Mutex::new(String::new())));
        let claims = Arc::new(Mutex::new(json!({})));
        let gave = Arc::new(Mutex::new(vec![]));
        // What was asked with, by the code that was given for it. A code is good once.
        let codes = Mutex::new(HashMap::<String, HashMap<String, String>>::new());
        let service = Service::start_whole({
            let (named, claims, gave) = (issuer.clone(), claims.clone(), gave.clone());
            move |head, body| {
                let issuer = named.lock().unwrap().clone();
                let target = head.split(' ').nth(1).unwrap();
                let (path, query) = target.split_once('?').unwrap_or((target, ""));
                let plain = |status, body| (status, String::new(), body);
                match path {
                    "/realms/main/.well-known/openid-configuration" => plain(
                        200,
                        json!({
                            "issuer": issuer, "jwks_uri": format!("{issuer}/certs"),
                            "authorization_endpoint": format!("{issuer}/auth"), "token_endpoint": format!("{issuer}/token"),
                            "token_endpoint_auth_methods_supported": ["client_secret_post", "client_secret_basic"],
                        }),
                    ),
                    "/realms/main/certs" => {
                        let keys: Vec<_> = keys.lock().unwrap().iter().map(Signer::public).collect();
                        plain(200, json!({"keys": keys}))
                    }
                    "/realms/main/auth" => {
                        let asked = fields(query);
                        for (name, value) in
                            [("response_type", "code"), ("client_id", CLIENT.0), ("code_challenge_method", "S256")]
                        {
                            assert_eq!(asked[name], value, "{query}");
                        }
                        assert!(asked["scope"].split(' ').any(|scope| scope == "openid"), "{query}");
                        let code = random();
                        gave.lock().unwrap().push(code.clone());
                        let to = format!("{}?code={code}&state={}", asked["redirect_uri"], asked["state"]);
                        codes.lock().unwrap().insert(code, asked);
                        (302, format!("location: {to}\r\n"), json!({}))
                    }
                    "/realms/main/token" => {
                        let given = fields(body);
                        // Each is encoded as in a form before the two are put together (RFC 6749, 2.3.1).
                        let basic = BASE64_STANDARD.encode(format!("{}:s%25%2B%3A%2F%26%3Dx", CLIENT.0));
                        if !head.contains(&format!("authorization: Basic {basic}")) || given.contains_key("client_secret") {
                            return plain(401, json!({"error": "invalid_client"}));
                        }
                        let asked = codes.lock().unwrap().remove(&given["code"]);
                        let proof = BASE64_URL_SAFE_NO_PAD.encode(Sha256::digest(&given["code_verifier"]));
                        let asked = asked.filter(|asked| {
                            given["grant_type"] == "authorization_code"
                                && asked["code_challenge"] == proof
                                && asked["redirect_uri"] == given["redirect_uri"]
                        });
                        let Some(asked) = asked else { return plain(400, json!({"error": "invalid_grant"})) };
                        let mut said = json!({
                            "iss": issuer, "exp": seconds() + 300, "aud": CLIENT.0, "azp": CLIENT.0,
                            "preferred_username": PERSON.to_ascii_uppercase(), "groups": ["/data-eng", "system:servers"],
                            "nonce": asked["nonce"],
                        });
                        for (name, value) in claims.lock().unwrap().as_object().unwrap() {
                            said[name] = value.clone();
                        }
                        said.as_object_mut().unwrap().retain(|_, value| !value.is_null());
                        let (token, access) = (keys.lock().unwrap()[0].sign(&said), random());
                        gave.lock().unwrap().extend([token.clone(), access.clone()]);
                        plain(200, json!({"id_token": token, "access_token": access, "token_type": "Bearer"}))
                    }
                    _ => plain(404, json!({})),
                }
            }
        })
        .await;
        let named = format!("{}/realms/main", service.address);
        issuer.lock().unwrap().clone_from(&named);
        Self { service, issuer: named, claims, gave }
    }
}

fn request_body(request: &[u8]) -> String {
    std::str::from_utf8(request).unwrap().split_once("\r\n\r\n").unwrap().1.to_owned()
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
    /// Says Up to the leader, as an agent of a build from before it said its protocol and its features.
    pub async fn attach(addresses: &[String], agent: &str, capacity: u32) -> Self {
        let up = proto::Up { agent: agent.into(), pool: "p".into(), capacity, ..Default::default() };
        Self::attach_as(addresses, up).await
    }

    pub async fn attach_as(addresses: &[String], up: proto::Up) -> Self {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            for address in addresses {
                let (to_core, messages) = mpsc::channel(100);
                let up = from_agent::Message::Up(up.clone());
                to_core.send(FromAgent { message: Some(up) }).await.unwrap();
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
    /// Every `Assign` heard: it leaves the leader only once its `TaskAssigned` is committed.
    pub assigned: Vec<proto::Token>,
    /// Attempts whose success was answered `Settled`.
    pub settled: Vec<proto::Token>,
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
/// renews, sends its result until Settled, drops messages of an older epoch, and reconnects to the next leader. Every
/// failure it sends gives a reason, which the leader drops until the `failure-cause` feature is enabled.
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
/// How often the test agent asks again for what it has not heard back about, such as the `Start` of a prepared attempt.
pub const AGAIN: Duration = Duration::from_secs(2);

impl TestAgent {
    /// `work` says how long the user code of an attempt runs.
    pub fn start(
        name: &str,
        capacity: u32,
        addresses: Vec<String>,
        work: fn(&proto::Token) -> Duration,
        db: PgPool,
    ) -> Self {
        Self::start_failing(name, capacity, addresses, work, |_| false, db)
    }

    /// `start`, and the user code of the attempts that `fails` picks ends in a failure, with retry.
    pub fn start_failing(
        name: &str,
        capacity: u32,
        addresses: Vec<String>,
        work: fn(&proto::Token) -> Duration,
        fails: fn(&proto::Token) -> bool,
        db: PgPool,
    ) -> Self {
        let log = Arc::new(Mutex::new(Log::default()));
        let mut agent = Agent {
            name: name.into(),
            capacity,
            work,
            fails,
            db,
            log: log.clone(),
            attempts: HashMap::new(),
            renewals: 0,
        };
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
    fails: fn(&proto::Token) -> bool,
    db: PgPool,
    log: Arc<Mutex<Log>>,
    attempts: HashMap<Key, Attempt>,
    renewals: u64,
}

impl Agent {
    async fn run(&mut self, addresses: &[String]) {
        let (done, mut finished) = mpsc::channel::<(Key, proto::result::Outcome)>(1000);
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
                    Some((key, outcome)) = finished.recv() => self.finish(key, outcome, &to_core).await,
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
                    ..Default::default()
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
        done: &mpsc::Sender<(Key, proto::result::Outcome)>,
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
                self.log.lock().unwrap().assigned.push(token);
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
                // Retried: the database may be in the middle of a failover. The code starts only after the read.
                let committed: i64 = loop {
                    match sqlx::query_scalar("select last_seq from core_lease").fetch_one(&self.db).await {
                        Ok(seq) => break seq,
                        Err(_) => sleep(Duration::from_millis(50)).await,
                    }
                };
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
                let outcome = if (self.fails)(&token) {
                    failure(ON_PURPOSE)
                } else {
                    proto::result::Outcome::Success(proto::Success { outputs: vec![] })
                };
                attempt.code = Some(tokio::spawn(async move {
                    sleep(work).await;
                    let _ = done.send((key(&token), outcome)).await;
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
                    self.finish(key(&token), failure("the leader told the test agent to kill it"), to_core).await;
                }
                Some(Phase::Prepared) => drop(self.attempts.remove(&key(&token))),
                _ => {}
            },
            to_agent::Message::Settled(token) => {
                let attempt = self.attempts.remove(&key(&token));
                if attempt.is_some_and(|a| matches!(a.result, Some(proto::result::Outcome::Success(_)))) {
                    self.log.lock().unwrap().settled.push(token);
                }
            }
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
            self.finish(key, failure("its lease ran out on the test agent"), to_core).await;
        }
    }
}

/// The reason of a failure that `TestAgent::start_failing` was asked for.
pub const ON_PURPOSE: &str = "the test agent fails this attempt on purpose";

/// The task's own failure, with retry.
fn failure(reason: &str) -> proto::result::Outcome {
    proto::result::Outcome::Failure(proto::Failure { retry: true, infra: false, reason: reason.into() })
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

/// Every task of the flow holds one slot of it.
pub const LIMIT: u32 = 8;
/// extract -> four in parallel -> load
pub const TASKS: [(&str, &[&str]); 6] = [
    ("extract", &[]),
    ("t1", &["extract"]),
    ("t2", &["extract"]),
    ("t3", &["extract"]),
    ("t4", &["extract"]),
    ("load", &["t1", "t2", "t3", "t4"]),
];
/// Runs triggered together after each disruption: their tasks are more than `LIMIT`, so the limit binds while the
/// next leader works from what it read in the journal.
pub const BURST: usize = 8;

/// A run key and the run id its trigger was answered with.
pub type Triggered = (String, i64);

/// Triggers a run every `every` until stopped, and remembers the runs.
pub struct Load {
    stop: Arc<AtomicBool>,
    runs: Arc<Mutex<Vec<Triggered>>>,
    task: JoinHandle<()>,
}

impl Load {
    pub fn start(addresses: &[String], every: Duration) -> Self {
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

    pub async fn burst(&self, addresses: &[String], name: &str) {
        let runs = burst(addresses, name).await;
        self.runs.lock().unwrap().extend(runs);
    }

    /// The runs triggered so far.
    pub fn runs(&self) -> Vec<Triggered> {
        self.runs.lock().unwrap().clone()
    }

    pub async fn stop(self) -> Vec<Triggered> {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await.unwrap();
        self.runs.lock().unwrap().clone()
    }
}

/// Triggers `BURST` runs at once.
pub async fn burst(addresses: &[String], name: &str) -> Vec<Triggered> {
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

/// What the agents were told: every `Assign` and `Start` they heard, and every success answered `Settled`.
#[derive(Default)]
pub struct Told {
    pub assigned: Vec<proto::Token>,
    pub started: Vec<proto::Token>,
    pub settled: Vec<proto::Token>,
}

/// What a client or an agent was told is recorded but the journal lacks: the trigger answered with a run id (its
/// `RunCreated`, with that key), an `Assign` (its `TaskAssigned`), a `Start` (the `TaskRunning` of that assignment) and
/// a success answered `Settled` (its `TaskSucceeded`, for that very attempt: in these tests only an attempt that
/// failed is ever replaced, though `Settled` also answers a stale one).
pub fn lost(journal: &[(i64, Fact)], runs: &[Triggered], told: &[Told]) -> Vec<String> {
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
        let missing = told.assigned.iter().filter(|token| !assigned.contains_key(&key(token)));
        lost.extend(missing.map(|token| format!("Assign {token:?} was sent")));
        let missing =
            told.started.iter().filter(|token| assigned.get(&key(token)).is_none_or(|at| !started.contains(at)));
        lost.extend(missing.map(|token| format!("Start {token:?} was sent")));
        let missing = told.settled.iter().filter(|token| !succeeded.contains(&key(token)));
        lost.extend(missing.map(|token| format!("the success of {token:?} was settled")));
    }
    lost
}

/// Fails if anything told is missing from the journal. The journal is read after what was told, so a fact missing
/// from it was lost, not late. Returns the journal.
pub async fn check_acknowledged(cluster: &Cluster, runs: &[Triggered], agents: &[TestAgent]) -> Vec<(i64, Fact)> {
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

/// How long `settle` waits at most for `outstanding` runs to end. 8 slots finished 1,930 tasks a minute after 100
/// leader kills, about 250 ms per task and slot (`docs/evidence/raw/gate-leader-kills-backlog.txt`). The margin is
/// twice that, because the machine may be shared and the 10 s tasks hold slots longer; plus the 120 s that the last
/// run alone may take.
pub fn settle_bound(outstanding: usize) -> Duration {
    let per_task = Duration::from_millis(250) * 2 / LIMIT;
    Duration::from_secs(120) + per_task * u32::try_from(outstanding * TASKS.len()).unwrap()
}

/// Checks what was acknowledged, waits until every run has finished, then checks invariants 5, 6, 7 and 9 and what was
/// acknowledged meanwhile. Returns the journal.
pub async fn settle(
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
    // Running tasks survive a leader's loss: no attempt is started twice. Each attempt that ran either succeeded or
    // failed as its agent reported; one lost with its leader and run again would be one execution too many.
    let reported = journal.iter().filter(|(_, fact)| matches!(fact, Fact::TaskFailed { cause: Cause::User, .. }));
    let ended = succeeded.len() + reported.count();
    assert_eq!(executions.len(), ended, "attempts ran again, see {}", cluster.directory.display());
    let (after, most) = check_executions(&journal, &executions, disrupted);
    assert!(most <= LIMIT as usize, "invariant 9: {most} tasks ran in {LIMIT} slots");
    assert_eq!(after, LIMIT as usize, "the limit was never full after the disruption, so it was not tested");
    check_acknowledged(cluster, triggered, agents).await
}

/// `p50`, `p95`, ... of a list of durations, in milliseconds.
pub fn percentiles(mut values: Vec<f64>) -> String {
    values.sort_by(f64::total_cmp);
    let at = |share: f64| values[((values.len() - 1) as f64 * share) as usize];
    format!("min {:.0}, p50 {:.0}, p95 {:.0}, p99 {:.0}, max {:.0}", at(0.0), at(0.5), at(0.95), at(0.99), at(1.0))
}

/// The database's clock minus this machine's, in ms, and within how many ms it was read: the core's times come from
/// the database's clock.
pub async fn clock_offset(cluster: &Cluster) -> (f64, f64) {
    let wall = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64() * 1e3;
    let before = wall();
    let database: f64 = cluster.count("select (extract(epoch from clock_timestamp()) * 1000)::bigint").await as f64;
    let after = wall();
    (database - (before + after) / 2.0, after - before)
}

/// The three servers' logs.
pub fn logs(cluster: &Cluster) -> String {
    (0..3).map(|server| format!("server {server}:\n{}", cluster.log(server))).collect()
}

/// A number that shapes a measurement, from the environment.
pub fn setting(name: &str, default: u32) -> u32 {
    std::env::var(name).map_or(default, |text| text.parse().unwrap())
}

/// The repository's Python project. The runner host runs in it, so that it imports flow modules from it.
pub fn python_project() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python")
}

/// Says that a suite skips for want of a service. In CI, where a skipped suite would show as a pass, it fails.
pub fn skip(why: &str) {
    assert!(std::env::var_os("CI").is_none(), "SKIPPED: {why} (and CI is set, so the suite fails)");
    eprintln!("SKIPPED: {why}");
}

/// The Postgres of the tests. `None`, after saying so, without `TEST_DATABASE_URL`.
pub fn admin_url() -> Option<String> {
    let url = std::env::var("TEST_DATABASE_URL").ok();
    if url.is_none() {
        skip("TEST_DATABASE_URL is not set");
    }
    url
}

/// The interpreter named by `OSTRO_TEST_PYTHON`. `None`, after saying so, without it.
pub fn test_python() -> Option<String> {
    let python = std::env::var("OSTRO_TEST_PYTHON").ok();
    if python.is_none() {
        skip("OSTRO_TEST_PYTHON is not set");
    }
    python
}

/// Cargo hands a test only its own package's binaries: the agent is built here and found next to the server.
pub fn agent_binary() -> PathBuf {
    let mut build = Command::new(env!("CARGO"));
    build.args(["build", "-q", "--locked", "-p", "ostro-agent"]);
    if !cfg!(debug_assertions) {
        build.arg("--release");
    }
    assert!(build.status().unwrap().success(), "cannot build the agent");
    Path::new(env!("CARGO_BIN_EXE_ostro-server")).with_file_name("ostro-agent")
}

/// Compiles every flow of `module` with the SDK, for agents of `pool`: their IR by flow id, and the capacities of
/// the limits they declare.
pub fn compile(python: &str, module: &str, pool: &str, out: &Path) -> (HashMap<String, String>, HashMap<String, u32>) {
    let mut command = Command::new(python);
    command.args(["-m", "ostro", "compile", module, "--image", "test", "--pool", pool, "--out"]).arg(out);
    assert!(command.current_dir(python_project()).status().unwrap().success(), "cannot compile {module}");
    let mut flows: HashMap<String, String> = std::fs::read_dir(out)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file()) // beside them is the directory of the tasks' source
        .map(|path| (path.file_stem().unwrap().to_string_lossy().into_owned(), std::fs::read_to_string(&path).unwrap()))
        .collect();
    let limits = serde_json::from_str(&flows.remove("limits").unwrap()).unwrap();
    (flows, limits)
}

/// The first line of a task of `python/tests/flows/end_to_end.py`.
#[derive(Debug, Clone)]
pub struct Stamp {
    pub what: String,
    pub wall_ns: i128,
    pub idempotency_key: String,
    pub attempt: u32,
    pub pid: u32,
}

/// The agent's binary, which starts the real runner host `python -m ostro.runner MODULE` itself. It is stopped when
/// the test ends, also by a failed assertion; not when the test's own process is killed (as when CI cancels a job),
/// which leaves the agent and its runner as it leaves the servers.
pub struct RealAgent {
    child: Child,
    pub directory: PathBuf,
    log: PathBuf,
    /// The store and the bucket the agent ships its tasks' logs to.
    storage: Option<((String, String, String), String)>,
    ended: bool,
}

impl RealAgent {
    /// `grace`: how long the agent waits between the soft signal and the kill when it ends a task. `env`: more of the
    /// agent's settings.
    pub fn start(
        cluster: &Cluster,
        python: &str,
        module: &str,
        pool: &str,
        capacity: u32,
        grace: Duration,
        env: &[(&str, String)],
    ) -> Self {
        Self::start_as(cluster, "real", python, module, pool, capacity, grace, env)
    }

    /// `start`, for one of several agents: each has its own `name`, directory and log.
    #[allow(clippy::too_many_arguments)]
    pub fn start_as(
        cluster: &Cluster,
        name: &str,
        python: &str,
        module: &str,
        pool: &str,
        capacity: u32,
        grace: Duration,
        env: &[(&str, String)],
    ) -> Self {
        // Short: the runner's socket is in it, and a Unix socket's path has at most about 104 bytes.
        let (directory, log) = match name {
            "real" => (cluster.directory.join("a"), cluster.directory.join("agent.log")),
            _ => (cluster.directory.join(name), cluster.directory.join(format!("{name}.log"))),
        };
        let output = OpenOptions::new().create(true).append(true).open(&log).unwrap();
        let mut command = Command::new(agent_binary());
        // No wrapper: the agent accepts the host only from the process it started.
        command.args([python, "-m", "ostro.runner", module]).current_dir(python_project());
        command.env("OSTRO_AGENT", name).env("OSTRO_AGENT_DIR", &directory);
        command.env("OSTRO_SERVERS", cluster.addresses().join(",")).env("OSTRO_POOL", pool);
        command.env("OSTRO_CAPACITY", capacity.to_string()).env("OSTRO_KILL_AFTER_MS", grace.as_millis().to_string());
        for name in CALLERS {
            command.env_remove(name);
        }
        command.envs(env.iter().map(|(name, value)| (name, value)));
        command.stdin(Stdio::null()).stdout(output.try_clone().unwrap()).stderr(output);
        // From this process's environment too, which the agent inherits.
        let given = |name: &str| env.iter().find(|(known, _)| *known == name).map(|(_, value)| value.clone());
        let [endpoint, bucket, _, key, secret] =
            ostro_blob::VARIABLES.map(|name| given(name).or_else(|| std::env::var(name).ok()));
        let storage = endpoint.zip(bucket).zip(key.zip(secret));
        let storage = storage.map(|((endpoint, bucket), (key, secret))| ((endpoint, key, secret), bucket));
        Self { child: command.spawn().unwrap(), directory, log, storage, ended: false }
    }

    pub fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// What the runner host and its tasks wrote: with storage, a part of an attempt's log may be in it twice.
    pub fn output(&self) -> String {
        // The store last: a log leaves this machine only once all of it is there.
        let mut output = self.local_output();
        if let Some((store, bucket)) = &self.storage {
            let mut keys = ostro_blob::testing::versions(store, bucket, "logs/");
            keys.dedup();
            keys.retain(|key| !key.ends_with("/end"));
            if !keys.is_empty() {
                output += &ostro_blob::testing::lines(store, bucket, &keys);
            }
        }
        output
    }

    /// The files that the runner host and its tasks write to, which lock them.
    fn output_files(&self) -> Vec<PathBuf> {
        let logs = std::fs::read_dir(self.directory.join("logs")).into_iter().flatten().flatten();
        let logs = logs.map(|entry| entry.path()).filter(|path| path.extension().is_none());
        [self.directory.join("processes")].into_iter().chain(logs).collect()
    }

    /// Without what is only in the store.
    fn local_output(&self) -> String {
        let read = |path: PathBuf| std::fs::read(path).unwrap_or_default();
        let files = self.output_files().into_iter().map(read);
        files.map(|bytes| String::from_utf8_lossy(&bytes).into_owned() + "\n").collect()
    }

    pub fn stamps(&self) -> Vec<Stamp> {
        Self::stamps_in(&self.output())
    }

    fn stamps_in(output: &str) -> Vec<Stamp> {
        // A line has the time in ns: the same line again is the same line.
        let lines: BTreeSet<&str> = output.lines().collect();
        let stamps = lines.into_iter().filter_map(|line| {
            let mut words = line.strip_prefix("ostro-e2e ")?.split(' ');
            Some(Stamp {
                what: words.next()?.into(),
                wall_ns: words.next()?.parse().ok()?,
                idempotency_key: words.next()?.into(),
                attempt: words.next()?.parse().ok()?,
                pid: words.next()?.parse().ok()?,
            })
        });
        let mut stamps: Vec<Stamp> = stamps.collect();
        stamps.sort_by_key(|stamp| stamp.wall_ns);
        stamps
    }

    /// Fails at once, with the agent's log, if the agent has exited: waiting for its work would only time out.
    pub fn check_alive(&mut self) {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!("the agent exited ({status}):\n{}\n{}", self.log(), self.output());
        }
    }

    /// The first stamp of task `what`, waiting for it.
    pub async fn stamp(&mut self, what: &str, within: Duration) -> Stamp {
        let deadline = Instant::now() + within;
        loop {
            if let Some(stamp) = self.stamps().into_iter().find(|stamp| stamp.what == what) {
                return stamp;
            }
            self.check_alive();
            assert!(Instant::now() < deadline, "no task `{what}` ran:\n{}\n{}", self.log(), self.output());
            sleep(Duration::from_millis(20)).await;
        }
    }

    /// SIGKILL: no cleanup, and what it started is left. Another agent may take its directory.
    pub fn crash(mut self) {
        self.ended = true;
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// Stops the agent as a supervisor does. Returns the processes it started that outlived it, which are killed now:
    /// none when all is well.
    pub fn stop(mut self) -> Vec<String> {
        self.end()
    }

    /// Never panics: it also runs while a failed test unwinds.
    fn end(&mut self) -> Vec<String> {
        self.ended = true;
        // Taken before the stop: the host's children are reparented once it ends. The stamps name tasks that may
        // have ended since, so a pid is taken for one of ours only while it runs the runner.
        let mut ours = descendants(self.child.id());
        // A log that is only in the store has no process any more.
        ours.extend(Self::stamps_in(&self.local_output()).iter().map(|stamp| stamp.pid));
        drop(Command::new("kill").args(["-TERM", &self.child.id().to_string()]).status());
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while matches!(self.child.try_wait(), Ok(None)) && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        drop(self.child.kill());
        drop(self.child.wait());
        // Every process the agent started holds the lock on a file of output, so the locks also find a process whose
        // pid the test never saw.
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            let left: Vec<u32> = ours.iter().copied().filter(|&pid| runs_the_runner(pid)).collect();
            let unlocked = self.output_unlocked();
            if left.is_empty() && unlocked {
                return vec![];
            }
            if std::time::Instant::now() > deadline {
                for pid in &left {
                    drop(Command::new("kill").args(["-KILL", &pid.to_string()]).status());
                }
                let mut found: Vec<String> = left.iter().map(|pid| format!("runner process {pid}")).collect();
                if !unlocked {
                    found.push("a process that holds a file of output".into());
                }
                return found;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn output_unlocked(&self) -> bool {
        // One that is not there is held by nobody: the agent did not come that far, or has removed it since.
        self.output_files()
            .iter()
            .all(|path| std::fs::File::open(path).is_ok_and(|file| file.try_lock().is_ok()) || !path.exists())
    }
}

impl Drop for RealAgent {
    fn drop(&mut self) {
        if !self.ended {
            let left = self.end();
            if !left.is_empty() {
                eprintln!("killed what the agent left: {left:?}");
            }
        }
    }
}

/// Whether `pid` lives and is a runner host or one of its task processes (forks of the host).
pub fn runs_the_runner(pid: u32) -> bool {
    let output = Command::new("ps").args(["-o", "stat=,command=", "-p", &pid.to_string()]).output();
    output.is_ok_and(|output| {
        let line = String::from_utf8_lossy(&output.stdout);
        // A zombie has ended: only its parent has not reaped it yet.
        output.status.success() && line.contains("ostro.runner") && !line.trim_start().starts_with('Z')
    })
}

/// Every process below `root`, by the parent links of the moment.
pub fn descendants(root: u32) -> BTreeSet<u32> {
    let Ok(output) = Command::new("ps").args(["-A", "-o", "pid=,ppid="]).output() else { return BTreeSet::new() };
    let text = String::from_utf8_lossy(&output.stdout);
    let links: Vec<(u32, u32)> = text
        .lines()
        .filter_map(|line| {
            let mut numbers = line.split_whitespace().map(str::parse);
            Some((numbers.next()?.ok()?, numbers.next()?.ok()?))
        })
        .collect();
    let mut found = BTreeSet::from([root]);
    // Bounded: each round adds a generation, and a tree is not deeper than the table is long.
    for _ in 0..links.len() {
        let before = found.len();
        found
            .extend(links.iter().filter(|(_, parent)| found.contains(parent)).map(|(pid, _)| *pid).collect::<Vec<_>>());
        if found.len() == before {
            break;
        }
    }
    found.remove(&root);
    found
}
