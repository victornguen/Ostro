//! Between the messages on the wire and the types of the core.

use std::collections::BTreeSet;

use ostro_core::graph::Mode;
use ostro_core::model::{self, Effect, Outcome, RunKind, RunRow, RunState, TaskKey, WorkerId};
use ostro_proto::{self as proto, finished, to_agent::Message};
use ostro_store::MAX_XCOM_BYTES;
use tonic::Status;

pub fn to_agent(effect: Effect) -> (WorkerId, proto::ToAgent) {
    let (worker, message) = match effect {
        Effect::Start { worker, start } => (worker, Message::Start(to_start(*start))),
        Effect::Stop { worker, attempt } => (worker, Message::Stop(proto::Stop { attempt })),
        Effect::Accepted { worker, attempt } => (worker, Message::Accepted(proto::Answer { attempt })),
        Effect::Rejected { worker, attempt } => (worker, Message::Rejected(proto::Answer { attempt })),
        Effect::Heard { worker, seq } => (worker, Message::Heard(proto::Heard { seq })),
        Effect::Reconnect { worker } => (worker, Message::Reconnect(proto::Empty {})),
    };
    (worker, proto::ToAgent { message: Some(message) })
}

fn to_start(start: model::Start) -> proto::Start {
    let run = start.run;
    proto::Start {
        key: Some(proto::TaskKey { run: start.key.run, task: start.key.task.into(), map: start.key.map }),
        attempt: start.attempt,
        heard: start.heard,
        task_id: start.task_id,
        file: start.file,
        process: start.mode == Mode::Process,
        try_number: start.try_number,
        max_tries: start.max_tries,
        reschedules: start.reschedules,
        try_started_at: start.try_started_at,
        run: Some(to_run(run)),
    }
}

pub fn to_run(run: RunRow) -> proto::Run {
    proto::Run {
        dag_id: run.dag_id,
        version: run.version,
        run_key: run.run_key,
        manual: run.kind == RunKind::Manual,
        logical_at: run.logical_at,
        interval_start: run.interval_start,
        interval_end: run.interval_end,
        run_after: run.run_after,
        started_at: run.started_at.unwrap_or(run.created_at),
        conf_json: run.conf.to_string(),
    }
}

pub fn run_state(state: RunState) -> &'static str {
    match state {
        RunState::Queued => "queued",
        RunState::Running => "running",
        RunState::Success => "success",
        RunState::Failed => "failed",
    }
}

pub fn from_key(key: Option<proto::TaskKey>) -> Result<TaskKey, Status> {
    let key = key.ok_or_else(|| Status::invalid_argument("the task key is missing"))?;
    let task = u16::try_from(key.task).map_err(|_| Status::invalid_argument("no such task"))?;
    Ok(TaskKey { run: key.run, task, map: key.map })
}

pub fn from_outcome(outcome: Option<finished::Outcome>) -> Result<Outcome, Status> {
    Ok(match outcome.ok_or_else(|| Status::invalid_argument("the outcome is missing"))? {
        finished::Outcome::Success(success) => Outcome::Success {
            length: success.length,
            skip: success.skip.into_iter().map(|skip| (skip.task_id, skip.map)).collect(),
        },
        finished::Outcome::Skipped(_) => Outcome::Skipped,
        finished::Outcome::Failed(failed) => Outcome::Failed { retry: failed.retry, delay_ms: failed.delay_ms },
        finished::Outcome::Reschedule(reschedule) => Outcome::Reschedule { at: reschedule.at },
        finished::Outcome::Lost(_) => Outcome::Lost,
    })
}

// The checks below keep out what the journal would refuse. It refuses whole batches, so one such value would fail the
// work of others, make the core step down, and do the same to the next one.

/// As in Airflow.
const LONGEST_NAME: usize = 250;
const LONGEST_XCOM_KEY: usize = 512;
/// Rows per result. The size of a message bounds the bytes.
const MOST_XCOMS: usize = 1000;

pub fn check_name(what: &str, name: &str) -> Result<(), Status> {
    if name.is_empty() || name.len() > LONGEST_NAME || name.contains('\0') {
        return Err(Status::invalid_argument(format!(
            "{what}: must have 1 to {LONGEST_NAME} bytes and no zero character"
        )));
    }
    Ok(())
}

pub fn check_json(what: &str, text: &str) -> Result<(), Status> {
    if text.contains("\\u0000") {
        return Err(Status::invalid_argument(format!("{what}: the journal cannot store the zero character")));
    }
    Ok(())
}

pub fn check_xcoms(xcoms: &[proto::XCom]) -> Result<(), Status> {
    if xcoms.len() > MOST_XCOMS {
        return Err(Status::invalid_argument(format!("more than {MOST_XCOMS} XComs")));
    }
    let mut keys = BTreeSet::new();
    for proto::XCom { key, value } in xcoms {
        let reason = if value.len() > MAX_XCOM_BYTES {
            "is too large"
        } else if key.is_empty() || key.len() > LONGEST_XCOM_KEY {
            "has a key of the wrong length"
        } else if key.contains('\0') || value.contains('\0') {
            "contains a zero character"
        } else if !keys.insert(key) {
            "is there twice"
        } else {
            continue;
        };
        return Err(Status::invalid_argument(format!("XCom {key:?} {reason}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_the_journal_would_refuse_is_kept_out() {
        let xcom = |key: &str, value: String| proto::XCom { key: key.into(), value };
        assert!(check_xcoms(&[xcom("a", "1".into()), xcom("b", "x".repeat(MAX_XCOM_BYTES))]).is_ok());
        let many = |n: usize| (0..n).map(|n| xcom(&n.to_string(), "1".into())).collect::<Vec<_>>();
        assert!(check_xcoms(&many(MOST_XCOMS)).is_ok() && check_xcoms(&many(MOST_XCOMS + 1)).is_err());
        for bad in [
            vec![xcom("a", "1".into()), xcom("a", "2".into())],
            vec![xcom("a", "x".repeat(MAX_XCOM_BYTES + 1))],
            vec![xcom("", "1".into())],
            vec![xcom(&"k".repeat(513), "1".into())],
            vec![xcom("a\0", "1".into())],
            vec![xcom("a", "\0".into())],
        ] {
            assert!(check_xcoms(&bad).is_err(), "{bad:?}");
        }
        assert!(check_name("run key", "manual__1").is_ok());
        assert!(check_name("run key", "").is_err() && check_name("run key", "a\0").is_err());
        assert!(check_json("conf", r#"{"a": "\u0001"}"#).is_ok());
        assert!(check_json("conf", r#"{"a": "\u0000"}"#).is_err());
    }
}
