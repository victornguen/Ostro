//! Real server and agent processes on a real Postgres, for the tests that need all of them.
// Not every suite uses everything.
#![allow(clippy::unwrap_used, clippy::panic, clippy::disallowed_types, dead_code)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use ostro_proto::control_client::ControlClient;
use ostro_proto::{FromAgent, Hello, ToAgent, from_agent, to_agent};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status, Streaming};

pub struct Process(Child);

impl Process {
    pub fn id(&self) -> u32 {
        self.0.id()
    }

    /// SIGTERM, as a supervisor sends it.
    pub fn terminate(&self) {
        assert!(Command::new("kill").args(["-TERM", &self.id().to_string()]).status().unwrap().success());
    }

    /// How the process ended, if it did within `within`.
    pub fn wait(&mut self, within: Duration) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if let Some(status) = self.0.try_wait().unwrap() {
                return Some(status);
            }
            std::thread::sleep(Duration::from_millis(20));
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
    binary: PathBuf,
    agent_env: Vec<(String, String)>,
    pub servers: Vec<Process>,
    pub agents: Vec<Process>,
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

impl Cluster {
    pub async fn start(name: &str, agents: usize, agent_env: &[(&str, &str)]) -> Option<Self> {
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
        let mut cluster = Self {
            directory,
            url,
            db,
            ports: (0..3).map(free_port).collect(),
            binary: agent_binary(),
            agent_env: agent_env.iter().map(|(name, value)| ((*name).into(), (*value).into())).collect(),
            servers: vec![],
            agents: vec![],
        };
        for server in 0..3 {
            let process = cluster.server(server);
            cluster.servers.push(process);
            // The first one creates the tables; migrations wait for each other anyway.
        }
        for agent in 0..agents {
            let process = cluster.agent(agent);
            cluster.agents.push(process);
        }
        Some(cluster)
    }

    fn log(&self, name: &str) -> Stdio {
        let path = self.directory.join(name);
        std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap().into()
    }

    pub fn server(&self, number: usize) -> Process {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ostro-server"));
        command.arg("serve").env("OSTRO_DATABASE_URL", &self.url);
        command.env("OSTRO_LISTEN", format!("127.0.0.1:{}", self.ports[number]));
        Process(command.stderr(self.log(&format!("server{number}.log"))).spawn().unwrap())
    }

    pub fn agent(&self, number: usize) -> Process {
        let mut command = Command::new(&self.binary);
        command.env("OSTRO_SERVERS", self.addresses().join(",")).current_dir(&self.directory);
        command.env("OSTRO_AGENT_DIR", self.directory.join(format!("agent{number}")));
        command.env("OSTRO_WORKER", format!("agent{number}")).envs(self.agent_env.iter().cloned());
        Process(command.stderr(self.log(&format!("agent{number}.log"))).spawn().unwrap())
    }

    pub fn addresses(&self) -> Vec<String> {
        self.ports.iter().map(|port| format!("http://127.0.0.1:{port}")).collect()
    }

    pub async fn count(&self, sql: &'static str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(&self.db).await.unwrap()
    }

    /// The node that holds the lease and has written something in its epoch, which is later than `after`.
    pub async fn active(&self, after: i64) -> (usize, i64) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let sql = "select holder, epoch from core_lease l where expires_at > clock_timestamp() and epoch > $1
                       and exists (select from event e where e.epoch = l.epoch)";
            if let Ok(Some((holder, epoch))) =
                sqlx::query_as::<_, (String, i64)>(sql).bind(after).fetch_optional(&self.db).await
            {
                return (self.node(&holder), epoch);
            }
            assert!(Instant::now() < deadline, "no core became active, see {}", self.directory.display());
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// Who holds the lease now, in which epoch: written or not.
    pub async fn lease(&self) -> (usize, i64) {
        let sql = "select holder, epoch from core_lease";
        let (holder, epoch): (String, i64) = sqlx::query_as(sql).fetch_one(&self.db).await.unwrap();
        (self.node(&holder), epoch)
    }

    fn node(&self, holder: &str) -> usize {
        let port: u16 = holder.split(['/', ':']).nth(1).unwrap().parse().unwrap();
        self.ports.iter().position(|&p| p == port).unwrap()
    }
}

/// An agent played by the test: it says only what the test makes it say.
pub struct FakeAgent {
    pub to_core: mpsc::Sender<FromAgent>,
    from_core: Streaming<ToAgent>,
}

impl FakeAgent {
    /// Says Hello to the active node.
    pub async fn attach(addresses: &[String], worker: &str, capacity: u32) -> Self {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            for address in addresses {
                let Ok(mut client) = ControlClient::connect(address.clone()).await else { continue };
                let (to_core, messages) = mpsc::channel(100);
                let hello = Hello { worker: worker.into(), group: "default".into(), capacity, seq: 1, known: vec![] };
                to_core.send(FromAgent { message: Some(from_agent::Message::Hello(hello)) }).await.unwrap();
                match client.attach(ReceiverStream::new(messages)).await {
                    Ok(from_core) => return Self { to_core, from_core: from_core.into_inner() },
                    Err(status) if status.code() == Code::Unavailable => {}
                    Err(status) => panic!("{status}"),
                }
            }
            assert!(Instant::now() < deadline, "nobody accepts an agent");
            sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn say(&self, message: from_agent::Message) {
        self.to_core.send(FromAgent { message: Some(message) }).await.unwrap();
    }

    /// Whether the core ends the stream within `within`. Messages before the end are skipped.
    pub async fn ends(&mut self, within: Duration) -> bool {
        let end = async { while let Ok(Some(_)) = self.from_core.message().await {} };
        tokio::time::timeout(within, end).await.is_ok()
    }

    /// The next message, or `None` if none comes in time. Panics when the stream ends.
    pub async fn next(&mut self, within: Duration) -> Option<to_agent::Message> {
        let message = tokio::time::timeout(within, self.from_core.message()).await.ok()?;
        let Some(message) = message.unwrap() else { panic!("the core closed the stream") };
        Some(message.message.unwrap())
    }
}

/// Repeats a request on all nodes until the active one answers.
pub async fn ask<T, F>(addresses: &[String], request: impl Fn(ControlClient<tonic::transport::Channel>) -> F) -> T
where
    F: Future<Output = Result<T, Status>>,
{
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        for address in addresses {
            let Ok(client) = ControlClient::connect(address.clone()).await else { continue };
            match request(client).await {
                Ok(answer) => return answer,
                Err(status) if matches!(status.code(), Code::Unavailable | Code::Cancelled) => {}
                // The connection broke, typically because the node was killed. A server never sends this one.
                Err(status)
                    if std::error::Error::source(&status).is_some_and(|s| s.is::<tonic::transport::Error>()) => {}
                Err(status) => panic!("{status}"),
            }
        }
        assert!(Instant::now() < deadline, "nobody answers");
        sleep(Duration::from_millis(100)).await;
    }
}
