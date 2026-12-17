//! Between the messages on the wire and the types of the core.

use ostro_core::graph::Mode;
use ostro_core::model::{self, Effect, Outcome, RunKind, TaskKey, WorkerId};
use ostro_proto::{self as proto, finished, to_agent::Message};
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
        run: Some(proto::Run {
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
        }),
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
