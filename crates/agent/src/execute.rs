//! Runs one attempt.

use std::fs::File;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ostro_proto::{Empty, Start, Success, XCom, finished::Outcome};
use serde_json::json;
use tokio::sync::oneshot;
use tracing::{error, warn};

use crate::facade::{Attempt, Deferred, End, Facade, Phase};
use crate::host::{BUNDLE, Host, WAIT_BUNDLE, WAIT_FILE};

/// After this, a task that was told to stop is killed. The SDK notices the request within 5 s, sends SIGTERM, which
/// only operators with `on_kill` react to, and SIGKILL after 60 s. The core waits 120 s before it starts the task
/// elsewhere.
const STOP_GRACE: Duration = Duration::from_secs(75);

pub struct Report {
    pub outcome: Outcome,
    pub xcoms: Vec<XCom>,
}

pub enum Executor {
    /// Does nothing for a while: to test and measure the control plane without Python.
    Stub { lasts: Duration, log: Option<File> },
    /// The real Task SDK in processes of their own.
    Python { host: Host, facade: Arc<Facade>, logs: PathBuf },
}

impl Executor {
    /// `begun` is called when the task's code starts. Returns when the attempt's processes are gone, at the latest
    /// `STOP_GRACE` after `stop`.
    pub async fn run(
        &self,
        start: Start,
        begun: impl FnOnce() + Send + 'static,
        stop: oneshot::Receiver<()>,
    ) -> Report {
        match self {
            Self::Stub { lasts, log } => {
                begun();
                note(log.as_ref(), "start", &start);
                let outcome = tokio::select! {
                    () = tokio::time::sleep(*lasts) => Outcome::Success(Success { length: None, skip: Vec::new() }),
                    _ = stop => Outcome::Lost(Empty {}),
                };
                note(log.as_ref(), "end", &start);
                Report { outcome, xcoms: Vec::new() }
            }
            Self::Python { host, facade, logs } => {
                let number = start.attempt;
                let attempt = match facade.open(start, begun) {
                    Ok(attempt) => attempt,
                    Err(reason) => {
                        error!(attempt = number, "cannot start: {reason}");
                        return Report { outcome: Outcome::Lost(Empty {}), xcoms: Vec::new() };
                    }
                };
                let process = Process { host, facade, logs, attempt: &attempt };
                let outcome = tokio::select! {
                    outcome = process.run() => outcome,
                    () = async { _ = stop.await; attempt.stop(); tokio::time::sleep(STOP_GRACE).await } => {
                        warn!(attempt = number, "killing a task that does not stop");
                        drop(host.kill(number, attempt.pid()).await);
                        Outcome::Lost(Empty {})
                    }
                };
                facade.close(&attempt);
                drop(std::fs::remove_file(wait_file(logs, number))); // it may hold secrets
                // A task that fails because it was stopped says nothing about the task.
                let outcome = match outcome {
                    Outcome::Success(_) => outcome,
                    _ if attempt.is_stopped() => Outcome::Lost(Empty {}),
                    _ => outcome,
                };
                Report { outcome, xcoms: attempt.take_xcoms() }
            }
        }
    }
}

struct Process<'a> {
    host: &'a Host,
    facade: &'a Facade,
    logs: &'a PathBuf,
    attempt: &'a Attempt,
}

impl Process<'_> {
    // ponytail: a deferred task keeps its slot while it waits, and its trigger gets a process of its own. One shared
    // process for all triggers is the upgrade when many tasks defer.
    async fn run(&self) -> Outcome {
        loop {
            let deferred = match self.phase(Phase::Task, None).await {
                End::Done(outcome) => return outcome,
                End::Deferred(deferred) => deferred,
            };
            if let End::Done(outcome) = self.phase(Phase::Wait, Some(&deferred)).await
                && !matches!(outcome, Outcome::Success(_))
            {
                return outcome;
            }
            match self.attempt.resume(deferred) {
                Ok(None) => {}
                Ok(Some(outcome)) => return outcome,
                Err(reason) => {
                    error!(attempt = self.attempt.start.attempt, "the trigger left no event: {reason:#}");
                    return Outcome::Lost(Empty {});
                }
            }
        }
    }

    async fn phase(&self, phase: Phase, deferred: Option<&Deferred>) -> End {
        let (attempt, start) = (self.attempt, &self.attempt.start);
        attempt.enter(phase);
        if attempt.is_stopped() {
            return End::Done(Outcome::Lost(Empty {}));
        }
        let run = start.run.as_ref();
        let (dag_id, run_key) = run.map_or(("", ""), |run| (&run.dag_id, &run.run_key));
        // In a file, because the environment has a size limit.
        let wait = wait_file(self.logs, start.attempt);
        let mut env = json!({});
        if let Some(deferred) = deferred {
            let spec = json!({
                "dag_id": dag_id, "task_id": start.task_id, "classpath": deferred.classpath,
                "trigger_kwargs": deferred.trigger_kwargs.as_ref().map(|kwargs| kwargs.get()),
                "trigger_timeout": deferred.trigger_timeout,
            });
            if let Err(reason) = write_private(&wait, &spec.to_string()) {
                error!(attempt = start.attempt, "cannot write {}: {reason}", wait.display());
                return End::Done(Outcome::Lost(Empty {}));
            }
            env = json!({"OSTRO_WAIT": wait});
        }
        let (bundle, file) = if deferred.is_some() { (WAIT_BUNDLE, WAIT_FILE) } else { (BUNDLE, start.file.as_str()) };
        let task = json!({
            "ti": {
                "id": attempt.id, "task_id": start.task_id, "dag_id": dag_id, "run_id": run_key,
                "try_number": start.try_number, "map_index": start.key.map_or(-1, |key| key.map),
                // Airflow's own number of the DAG version. Nothing here asks for it.
                "dag_version_id": "00000000-0000-4000-8000-000000000000",
            },
            "bundle": bundle, "file": file, "token": attempt.token, "server": self.facade.url,
            "log": self.logs.join(format!("{}.log", start.attempt)),
        });
        if self.host.run(start.attempt, start.process, &env, &task).await.is_err() {
            return std::future::pending().await; // the host is dead, and so is this agent
        }
        if let Some(end) = attempt.take_end() {
            return end;
        }
        // The supervisor is gone and said nothing. The task itself may still be there.
        error!(attempt = start.attempt, "the supervisor died without a result");
        drop(self.host.kill(start.attempt, attempt.pid()).await);
        End::Done(Outcome::Lost(Empty {}))
    }
}

fn wait_file(logs: &Path, attempt: i64) -> PathBuf {
    logs.join(format!("{attempt}.wait"))
}

fn write_private(path: &Path, text: &str) -> std::io::Result<()> {
    let mut options = File::options();
    options.write(true).create(true).truncate(true).mode(0o600).open(path)?.write_all(text.as_bytes())
}

/// One line per event, in a single write, so a killed agent leaves no half lines.
fn note(log: Option<&File>, what: &str, start: &Start) {
    if let (Some(mut log), Some(key)) = (log, start.key) {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_micros();
        let line = format!("{now} {what} {} {} {} {}\n", start.attempt, key.run, key.task, key.map);
        drop(log.write_all(line.as_bytes()));
    }
}
