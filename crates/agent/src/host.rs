//! The Python process that starts all others, see `python/launch.py`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::{Context, bail};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot};

use crate::spool::PROCESSES;

const LAUNCH: &str = include_str!("../python/launch.py");
const WAIT: &str = include_str!("../python/ostro_wait.py");
/// The bundle with the DAG file of the same name.
pub const WAIT_BUNDLE: &str = "ostro";
pub const WAIT_FILE: &str = "ostro_wait.py";
/// The bundle with the user's DAG files.
pub const BUNDLE: &str = "dags";

pub struct Settings {
    pub python: String,
    pub dags: PathBuf,
    /// Modules to import ahead of time.
    pub preload: Vec<String>,
}

type Ends = Arc<Mutex<HashMap<i64, oneshot::Sender<()>>>>;

pub struct Host {
    orders: mpsc::UnboundedSender<Value>,
    ends: Ends,
}

impl Host {
    /// The second value ends when the process does. Then nothing is known about the attempts any more, and the agent
    /// has to start over.
    pub async fn start(
        settings: &Settings,
        directory: &Path,
    ) -> anyhow::Result<(Self, impl Future<Output = anyhow::Error> + use<>)> {
        let directory = directory.canonicalize()?;
        let dags = settings.dags.canonicalize().with_context(|| format!("{}", settings.dags.display()))?;
        let (scripts, bundle) = (directory.join("python"), directory.join("bundle"));
        for (directory, name, source) in [(&scripts, "launch.py", LAUNCH), (&bundle, WAIT_FILE, WAIT)] {
            std::fs::create_dir_all(directory)?;
            std::fs::write(directory.join(name), source)?;
        }
        let bundles: Vec<_> = [(BUNDLE, &dags), (WAIT_BUNDLE, &bundle)]
            .map(|(name, path)| {
                let classpath = "airflow.dag_processing.bundles.local.LocalDagBundle";
                json!({"name": name, "classpath": classpath, "kwargs": {"path": path}})
            })
            .into();
        let mut command = Command::new(&settings.python);
        command.arg("-P").arg(scripts.join("launch.py")).arg(directory.join(PROCESSES)).args(&settings.preload);
        command.env("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST", Value::from(bundles).to_string());
        // As in Airflow, code next to the DAG files can be imported, also by triggers.
        let path = std::env::var_os("PYTHONPATH").unwrap_or_default();
        let path =
            std::iter::once(dags).chain(std::env::split_paths(&path).filter(|path| !path.as_os_str().is_empty()));
        command.env("PYTHONPATH", std::env::join_paths(path)?);
        // There is no metadata database, and nothing may try to use one.
        command.env("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "sqlite:////nonexistent/airflow.db");
        // While the control plane is away the facade lets a call wait, longer than any outage that tasks survive.
        for (name, value) in [
            ("AIRFLOW_HOME", directory.join("airflow").into_os_string()),
            ("AIRFLOW__CORE__LOAD_EXAMPLES", "False".into()),
            ("AIRFLOW__WORKERS__EXECUTION_API_TIMEOUT", "900".into()),
            // Heartbeats only go to this agent. In about 2% of all tasks the SDK notices the end of a task no sooner than
            // at the next one, which would hold up everything after it for 5 s.
            ("AIRFLOW__WORKERS__MIN_HEARTBEAT_INTERVAL", "1".into()),
        ] {
            if std::env::var_os(name).is_none() {
                command.env(name, value);
            }
        }
        // Its own group, so that Ctrl+C reaches only the agent.
        let mut child = command.process_group(0).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
        let stdout = child.stdout.take().context("no stdout")?;
        let mut stdin = child.stdin.take().context("no stdin")?;
        let mut lines = BufReader::new(stdout).lines();
        if lines.next_line().await?.is_none() {
            bail!("{} did not start: {}", settings.python, child.wait().await?);
        }
        let (orders, mut queue) = mpsc::unbounded_channel::<Value>();
        tokio::spawn(async move {
            while let Some(order) = queue.recv().await {
                if stdin.write_all(format!("{order}\n").as_bytes()).await.is_err() {
                    return; // it died, which `listen` notices
                }
            }
        });
        let ends = Ends::default();
        Ok((Self { orders, ends: ends.clone() }, listen(child, lines, ends)))
    }

    /// The answer comes when the attempt's processes are gone.
    pub fn run(&self, attempt: i64, fresh: bool, env: &Value, task: &Value) -> oneshot::Receiver<()> {
        self.order(attempt, json!({"attempt": attempt, "fresh": fresh, "env": env, "task": task}))
    }

    /// Like `run`, but ends what runs. An answer to `run` that is still due will not come.
    pub fn kill(&self, attempt: i64, pid: Option<i32>) -> oneshot::Receiver<()> {
        self.order(attempt, json!({"attempt": attempt, "kill": pid.as_slice()}))
    }

    fn order(&self, attempt: i64, order: Value) -> oneshot::Receiver<()> {
        let (end, ended) = oneshot::channel();
        self.ends.lock().unwrap_or_else(PoisonError::into_inner).insert(attempt, end);
        drop(self.orders.send(order));
        ended
    }
}

async fn listen(mut child: Child, mut lines: Lines<BufReader<ChildStdout>>, ends: Ends) -> anyhow::Error {
    while let Ok(Some(line)) = lines.next_line().await {
        let attempt = serde_json::from_str(&line).ok().and_then(|message: Value| message["attempt"].as_i64());
        let Some(attempt) = attempt else { continue };
        if let Some(end) = ends.lock().unwrap_or_else(PoisonError::into_inner).remove(&attempt) {
            end.send(()).ok();
        }
    }
    anyhow::anyhow!("the Python host died: {:?}", child.wait().await)
}
