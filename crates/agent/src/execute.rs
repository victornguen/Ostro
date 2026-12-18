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
                        if host.kill(number, attempt.pid()).await.is_err() {
                            // The host is dead and the task may live on: nothing may say it is gone.
                            return std::future::pending().await;
                        }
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
                // The core drops the XComs of a lost attempt, and they could make the report too large to send.
                let xcoms = if matches!(outcome, Outcome::Lost(_)) { Vec::new() } else { attempt.take_xcoms() };
                Report { outcome, xcoms }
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
                // Airflow counts the trigger's timeout from here.
                "deferred_at": deferred.at.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64(),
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
        if deferred.is_some() {
            drop(std::fs::remove_file(&wait)); // it may hold secrets, and its reader is gone
        }
        if let Some(end) = attempt.take_end() {
            return end;
        }
        // The supervisor is gone and said nothing. The task itself may still be there.
        error!(attempt = start.attempt, "the supervisor died without a result");
        if self.host.kill(start.attempt, attempt.pid()).await.is_err() {
            return std::future::pending().await; // as above
        }
        End::Done(Outcome::Lost(Empty {}))
    }
}

fn wait_file(logs: &Path, attempt: i64) -> PathBuf {
    logs.join(format!("{attempt}.wait"))
}

/// What an agent that died during a wait left behind. Call only when no task of an earlier agent runs any more.
pub fn remove_wait_files(logs: &Path) -> std::io::Result<()> {
    let Ok(entries) = std::fs::read_dir(logs) else { return Ok(()) }; // no attempt ran here yet
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "wait") {
            std::fs::remove_file(path)?;
        }
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::facade::replay::{call, start};
    use crate::host::Fake;
    use crate::testing::Core;
    use axum::http::StatusCode;
    use serde_json::Value;
    use std::time::Duration;
    use tokio::task::JoinHandle;
    use tokio::time::timeout;

    struct Running {
        facade: Arc<Facade>,
        host: Fake,
        logs: PathBuf,
        report: JoinHandle<Report>,
        _stop: oneshot::Sender<()>,
        _core: Core,
    }

    impl Drop for Running {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.logs));
        }
    }

    /// An attempt of task `t` on a fake host.
    async fn running(name: &str) -> Running {
        let core = Core::start().await;
        let facade = Facade::start(std::slice::from_ref(&core.address)).await.unwrap().0;
        let (host, fake) = Fake::start().await;
        let logs = std::env::temp_dir().join(format!("ostro-execute-{name}-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&logs));
        std::fs::create_dir_all(&logs).unwrap();
        let executor = Executor::Python { host, facade: facade.clone(), logs: logs.clone() };
        let (stop, stopped) = oneshot::channel();
        let report = tokio::spawn(async move { executor.run(start("t", -1, 1, 0), || {}, stopped).await });
        Running { facade, host: fake, logs, report, _stop: stop, _core: core }
    }

    impl Running {
        async fn call(&self, order: &Value, method: &str, path: &str, body: &str) -> StatusCode {
            let token = order["task"]["token"].as_str().unwrap();
            let path = path.replace("TI", order["task"]["ti"]["id"].as_str().unwrap());
            call(&self.facade, token, method, &path, &[], body).await.status
        }
    }

    #[test]
    fn wait_files_left_behind_are_removed() {
        let logs = std::env::temp_dir().join(format!("ostro-execute-left-{}", std::process::id()));
        drop(std::fs::remove_dir_all(&logs));
        remove_wait_files(&logs).unwrap();
        std::fs::create_dir_all(&logs).unwrap();
        for name in ["1.wait", "1.log"] {
            std::fs::write(logs.join(name), "").unwrap();
        }
        remove_wait_files(&logs).unwrap();
        let left: Vec<_> = std::fs::read_dir(&logs).unwrap().map(|entry| entry.unwrap().file_name()).collect();
        assert_eq!(left, ["1.log"]);
        std::fs::remove_dir_all(logs).unwrap();
    }

    #[tokio::test]
    async fn a_lost_attempt_reports_no_xcoms() {
        let mut attempt = running("lost").await;
        let run = attempt.host.order().await;
        assert_eq!(attempt.call(&run, "POST", "xcoms/probe/manual__1/t/return_value", "1").await, StatusCode::CREATED);
        attempt.host.answer(&run).await; // the supervisor ended and said nothing
        let kill = attempt.host.order().await;
        assert!(kill["kill"].is_array(), "{kill}");
        attempt.host.answer(&kill).await;
        let report = timeout(Duration::from_secs(10), &mut attempt.report).await.unwrap().unwrap();
        assert!(matches!(report.outcome, Outcome::Lost(_)));
        assert_eq!(report.xcoms, [], "the core drops them, and they can make the report too large");
    }

    #[tokio::test]
    async fn the_trigger_spec_is_gone_when_the_wait_ends() {
        let mut attempt = running("wait").await;
        let task = attempt.host.order().await;
        let deferred = r#"{"state": "deferred", "classpath": "a.Trigger", "trigger_kwargs": {"secret": 1},
                           "trigger_timeout": null, "next_method": "resume", "next_kwargs": {}}"#;
        assert_eq!(attempt.call(&task, "PATCH", "task-instances/TI/state", deferred).await, StatusCode::NO_CONTENT);
        attempt.host.answer(&task).await;
        let wait = attempt.host.order().await;
        let spec_file = PathBuf::from(wait["env"]["OSTRO_WAIT"].as_str().unwrap());
        let spec: Value = serde_json::from_str(&std::fs::read_to_string(&spec_file).unwrap()).unwrap();
        let event = r#"{"event": 1}"#;
        assert_eq!(
            attempt.call(&wait, "POST", "xcoms/probe/manual__1/t/return_value", event).await,
            StatusCode::CREATED
        );
        let success = r#"{"state": "success"}"#;
        assert_eq!(attempt.call(&wait, "PATCH", "task-instances/TI/state", success).await, StatusCode::NO_CONTENT);
        attempt.host.answer(&wait).await;
        attempt.host.order().await; // the task goes on with the event
        assert!(!spec_file.exists(), "the trigger's arguments outlive the wait");
        assert!(spec["deferred_at"].as_f64().is_some(), "{spec}");
    }
}
