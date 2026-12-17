//! Runs one attempt.

use std::fs::File;
use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ostro_proto::{Empty, Start, Success, XCom, finished::Outcome};
use tokio::sync::oneshot;

pub struct Report {
    pub outcome: Outcome,
    pub xcoms: Vec<XCom>,
}

pub enum Executor {
    /// Does nothing for a while: to test and measure the control plane without Python.
    Stub { lasts: Duration, log: Option<File> },
}

impl Executor {
    /// `begun` is called when the task's code starts. Returns when the attempt's process is gone, at the latest some
    /// seconds after `stop`.
    pub async fn run(&self, start: Start, begun: impl FnOnce(), stop: oneshot::Receiver<()>) -> Report {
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
        }
    }
}

/// One line per event, in a single write, so a killed agent leaves no half lines.
fn note(log: Option<&File>, what: &str, start: &Start) {
    if let (Some(mut log), Some(key)) = (log, start.key) {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_micros();
        let line = format!("{now} {what} {} {} {} {}\n", start.attempt, key.run, key.task, key.map);
        drop(log.write_all(line.as_bytes()));
    }
}
