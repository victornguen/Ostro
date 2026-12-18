//! The Python process that starts all others. Its module description in `python/launch.py` is the protocol.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot};
use tracing::warn;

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

/// Orders that wait for their answer, by `seq`. `None` once the host is gone, so that every waiter, also a later one,
/// gets an error at once.
type Waiting = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<()>>>>>;

pub struct Host {
    orders: mpsc::UnboundedSender<Value>,
    waiting: Waiting,
    seq: AtomicU64,
}

/// The task's own process, as the facade heard of it. Only a process that started within this window is the task: by
/// the time of a kill, its pid may belong to another one.
#[derive(Clone, Copy, Debug)]
pub struct TaskProcess {
    pub pid: i32,
    pub born_after: SystemTime,
    pub born_before: SystemTime,
}

#[derive(Deserialize)]
struct EndAnswer {
    seq: u64,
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
        let stdout = BufReader::new(child.stdout.take().context("no stdout")?);
        let stdin = child.stdin.take().context("no stdin")?;
        let (host, listen) = match Self::over(stdin, stdout).await {
            Ok(started) => started,
            Err(reason) => bail!("{} did not start: {reason:#}, {}", settings.python, child.wait().await?),
        };
        Ok((host, async move {
            listen.await;
            anyhow::anyhow!("the Python host died: {:?}", child.wait().await)
        }))
    }

    /// Talks to a host through these pipes. The second value ends when its stdout does.
    async fn over(
        mut stdin: impl AsyncWrite + Unpin + Send + 'static,
        stdout: impl AsyncBufRead + Unpin,
    ) -> anyhow::Result<(Self, impl Future<Output = ()>)> {
        let mut lines = stdout.lines();
        let first = lines.next_line().await?.context("no answer")?;
        if serde_json::from_str::<Value>(&first).ok() != Some(json!({"ready": true})) {
            bail!("the first line is not the ready line: {first:?}");
        }
        let (orders, mut queue) = mpsc::unbounded_channel::<Value>();
        tokio::spawn(async move {
            while let Some(order) = queue.recv().await {
                if stdin.write_all(format!("{order}\n").as_bytes()).await.is_err() {
                    return; // it died, which the listener notices
                }
            }
        });
        let waiting = Waiting::new(Mutex::new(Some(HashMap::new())));
        let listen = {
            let waiting = waiting.clone();
            async move {
                while let Ok(Some(line)) = lines.next_line().await {
                    match serde_json::from_str::<EndAnswer>(&line) {
                        Ok(EndAnswer { seq }) => {
                            let mut waiting = waiting.lock().unwrap_or_else(PoisonError::into_inner);
                            if let Some(end) = waiting.as_mut().and_then(|waiting| waiting.remove(&seq)) {
                                end.send(()).ok(); // nobody may wait any more
                            }
                        }
                        Err(reason) => warn!("the Python host said {line:?}: {reason}"),
                    }
                }
                waiting.lock().unwrap_or_else(PoisonError::into_inner).take();
            }
        };
        Ok((Self { orders, waiting, seq: AtomicU64::new(0) }, listen))
    }

    /// The answer comes when the attempt's supervisor is gone. An error means that the host is gone.
    pub fn run(&self, attempt: i64, fresh: bool, env: &Value, task: &Value) -> oneshot::Receiver<()> {
        self.order(json!({"attempt": attempt, "fresh": fresh, "env": env, "task": task}))
    }

    /// Ends what runs. The answer comes when the processes that the kill reached are gone.
    pub fn kill(&self, attempt: i64, task: Option<TaskProcess>) -> oneshot::Receiver<()> {
        let seconds = |at: SystemTime| at.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64();
        let task = task.map(|task| {
            json!({"pid": task.pid, "born_after": seconds(task.born_after), "born_before": seconds(task.born_before)})
        });
        self.order(json!({"attempt": attempt, "kill": Vec::from_iter(task)}))
    }

    fn order(&self, mut order: Value) -> oneshot::Receiver<()> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        if let Value::Object(fields) = &mut order {
            fields.insert("seq".into(), seq.into());
        }
        let (end, ended) = oneshot::channel();
        if let Some(waiting) = self.waiting.lock().unwrap_or_else(PoisonError::into_inner).as_mut() {
            waiting.insert(seq, end);
        }
        drop(self.orders.send(order));
        ended
    }
}

/// A host without a process: the test reads the orders and writes the answers.
#[cfg(test)]
pub struct Fake {
    pub orders: tokio::io::Lines<BufReader<tokio::io::DuplexStream>>,
    pub answers: tokio::io::DuplexStream,
}

#[cfg(test)]
impl Fake {
    pub async fn start() -> (Host, Self) {
        let (stdin, orders) = tokio::io::duplex(1 << 20);
        let (mut answers, stdout) = tokio::io::duplex(1 << 20);
        answers.write_all(b"{\"ready\": true}\n").await.unwrap();
        let (host, listen) = Host::over(stdin, BufReader::new(stdout)).await.unwrap();
        tokio::spawn(listen);
        (host, Self { orders: BufReader::new(orders).lines(), answers })
    }

    pub async fn order(&mut self) -> Value {
        let line = tokio::time::timeout(std::time::Duration::from_secs(10), self.orders.next_line()).await;
        serde_json::from_str(&line.unwrap().unwrap().unwrap()).unwrap()
    }

    pub async fn answer(&mut self, order: &Value) {
        self.answers.write_all(format!("{}\n", json!({"seq": order["seq"]})).as_bytes()).await.unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command as Std;
    use std::time::{Duration, Instant};
    use tokio::task::JoinHandle;
    use tokio::time::timeout;

    /// Imported by every interpreter that the host starts, and by the host itself: `python` puts it on their path.
    const SITE: &str = r#"
import os, threading, time
# A thread keeps the host from forking, so that every platform starts supervisors the same way: as new
# interpreters, which import this file again.
threading.Thread(target=time.sleep, args=(1e6,), daemon=True).start()
mode = os.environ.get("OSTRO_TEST_SUPERVISOR")
if mode:
    with open(os.environ["OSTRO_TEST_PIDS"], "a") as pids:
        pids.write(f"{os.getpid()}\n")
    if mode == "sleep":
        time.sleep(300)
    os._exit(0)
"#;

    fn python() -> Option<String> {
        let python = std::env::var("OSTRO_TEST_PYTHON").ok();
        if python.is_none() {
            eprintln!("SKIPPED: OSTRO_TEST_PYTHON is not set");
        }
        python
    }

    fn directory(name: &str, site: &str) -> PathBuf {
        let directory = std::env::temp_dir().join(format!("ostro-host-{name}-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&directory));
        for part in ["dags", "site"] {
            std::fs::create_dir_all(directory.join(part)).unwrap();
        }
        std::fs::write(directory.join("site/sitecustomize.py"), site).unwrap();
        directory
    }

    async fn host(python: String, directory: &Path) -> anyhow::Result<(Host, JoinHandle<anyhow::Error>)> {
        host_with(python, directory, Vec::new()).await
    }

    async fn host_with(
        python: String,
        directory: &Path,
        preload: Vec<String>,
    ) -> anyhow::Result<(Host, JoinHandle<anyhow::Error>)> {
        let wrapper = directory.join("site/python");
        let script = format!("#!/bin/sh\nPYTHONPATH='{}' exec '{python}' \"$@\"\n", directory.join("site").display());
        std::fs::write(&wrapper, script).unwrap();
        std::fs::set_permissions(&wrapper, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        let python = wrapper.to_string_lossy().into_owned();
        let settings = Settings { python, dags: directory.join("dags"), preload };
        let (host, died) = Host::start(&settings, directory).await?;
        Ok((host, tokio::spawn(died)))
    }

    /// An order for a supervisor that only writes down its pid and then sleeps or exits.
    fn supervisor(host: &Host, attempt: i64, mode: &str, directory: &Path) -> oneshot::Receiver<()> {
        let pids = directory.join(format!("{attempt}.pids"));
        let env = json!({"OSTRO_TEST_SUPERVISOR": mode, "OSTRO_TEST_PIDS": pids});
        host.run(attempt, false, &env, &json!({}))
    }

    /// Waits without letting other tasks of this runtime run.
    fn wait_for_pid(directory: &Path, attempt: i64) -> String {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let pids = std::fs::read_to_string(directory.join(format!("{attempt}.pids"))).unwrap_or_default();
            if let Some(pid) = pids.lines().next() {
                return pid.to_owned();
            }
            assert!(Instant::now() < deadline, "the supervisor did not start");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn alive(pid: &str) -> bool {
        Std::new("kill").args(["-0", pid]).status().unwrap().success()
    }

    #[tokio::test]
    async fn only_the_ready_line_starts_the_host() {
        let Some(python) = python() else { return };
        let directory = directory("noise", "print('noise', flush=True)\n");
        let started = host(python, &directory).await;
        assert!(started.is_err(), "took noise for the ready line");
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// Airflow puts the DAG files at the end of the path. At the front, a file there named like a module that the host
    /// imports would stop every task.
    #[tokio::test]
    async fn a_file_next_to_the_dags_does_not_replace_a_module_of_the_standard_library() {
        let Some(python) = python() else { return };
        let directory = directory("shadow", SITE);
        std::fs::write(directory.join("dags/json.py"), "raise SystemExit('this is not the standard library')\n")
            .unwrap();
        let started = host(python, &directory).await;
        assert!(started.is_ok(), "{:?}", started.err());
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// Modules are preloaded on Linux only: elsewhere this passes without them.
    #[tokio::test]
    async fn a_preloaded_module_that_prints_does_not_disturb_the_answers() {
        let Some(python) = python() else { return };
        let directory = directory("print", SITE);
        std::fs::write(directory.join("dags/noisy.py"), "print('noise', flush=True)\n").unwrap();
        let (host, _died) = host_with(python, &directory, vec!["noisy".into()]).await.unwrap();
        let ran = supervisor(&host, 1, "exit", &directory);
        timeout(Duration::from_secs(60), ran).await.unwrap().unwrap();
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_late_answer_to_a_run_does_not_end_a_kill() {
        let Some(python) = python() else { return };
        let directory = directory("late", SITE);
        let (host, _died) = host(python, &directory).await.unwrap();
        let mut task = Std::new("sleep").arg("300").spawn().unwrap();
        let _ran = supervisor(&host, 1, "exit", &directory);
        tokio::task::yield_now().await; // the order goes out, and nothing reads the answer until the next await
        let pid = wait_for_pid(&directory, 1);
        while alive(&pid) {
            std::thread::sleep(Duration::from_millis(20));
        }
        std::thread::sleep(Duration::from_millis(500)); // the host reaps the supervisor and answers the run
        let now = std::time::SystemTime::now();
        let pid = i32::try_from(task.id()).unwrap();
        let task_process = TaskProcess { pid, born_after: now - Duration::from_secs(60), born_before: now };
        timeout(Duration::from_secs(60), host.kill(1, Some(task_process))).await.unwrap().unwrap();
        let ended = task.try_wait().unwrap();
        drop(task.kill());
        assert!(ended.is_some(), "the kill was taken for done while its process was still there");
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// The task's process has ended and another one got its pid.
    #[tokio::test]
    async fn a_kill_spares_a_process_that_only_has_the_pid_of_the_task() {
        let Some(python) = python() else { return };
        let directory = directory("reused", SITE);
        let (host, _died) = host(python, &directory).await.unwrap();
        let mut stranger = Std::new("sleep").arg("300").spawn().unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let started = std::time::SystemTime::now(); // the attempt starts after the stranger
        let ran = supervisor(&host, 1, "exit", &directory);
        timeout(Duration::from_secs(60), ran).await.unwrap().unwrap();
        let task =
            TaskProcess { pid: i32::try_from(stranger.id()).unwrap(), born_after: started, born_before: started };
        timeout(Duration::from_secs(60), host.kill(1, Some(task))).await.unwrap().unwrap();
        let ended = stranger.try_wait().unwrap();
        drop(stranger.kill());
        assert!(ended.is_none(), "killed a process that is not the attempt's");
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_bad_order_ends_the_host_and_everything_it_started() {
        let Some(python) = python() else { return };
        let directory = directory("bad", SITE);
        let (host, died) = host(python, &directory).await.unwrap();
        let ran = supervisor(&host, 1, "sleep", &directory);
        let pid = wait_for_pid(&directory, 1);
        host.orders.send(json!("not an order")).unwrap();
        timeout(Duration::from_secs(60), died).await.unwrap().unwrap();
        let answer = timeout(Duration::from_secs(1), ran).await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while alive(&pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let survived = alive(&pid);
        drop(Std::new("kill").args(["-9", &pid]).status());
        assert!(!survived, "the supervisor outlived its host");
        assert!(matches!(answer, Ok(Err(_))), "a waiter did not hear that the host is gone");
        std::fs::remove_dir_all(directory).unwrap();
    }
}
