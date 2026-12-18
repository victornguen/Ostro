//! What a worker reports about an attempt: it started, it finished with a result, or it is gone.

use super::Core;
use crate::graph::{Dag, Task};
use crate::model::{AttemptId, Effect, Ms, Outcome, TaskKey, TaskRow, TaskState, WorkerId};

/// Ten years. The delay comes from a task, so it may be anything.
const LONGEST_SLEEP: Ms = 10 * 366 * 24 * 3_600_000;

impl Core {
    pub(super) fn started(&mut self, key: TaskKey, attempt: AttemptId, now: Ms) {
        if self.row(key).is_some_and(|row| row.attempt == Some(attempt) && row.started_at.is_none()) {
            self.update(key, |row| {
                row.started_at = Some(now);
                row.try_started_at.get_or_insert(now);
            });
        }
    }

    pub(super) fn finished(&mut self, worker: WorkerId, key: TaskKey, attempt: AttemptId, outcome: Outcome, now: Ms) {
        let row = self.row(key);
        if row.is_some_and(|row| row.accepted == Some(attempt)) {
            return self.out.effects.push(Effect::Accepted { worker, attempt });
        }
        if row.is_none_or(|row| row.attempt != Some(attempt)) {
            return self.out.effects.push(Effect::Rejected { worker, attempt });
        }
        self.out.effects.push(Effect::Accepted { worker, attempt });
        if outcome == Outcome::Lost {
            return self.lose(key, now);
        }
        self.out.accepted = Some(key);
        let Some(run) = self.runs.get(&key.run) else { return };
        let dag = run.dag.clone();
        let task = dag.task(key.task);
        let mut dirty = match &outcome {
            Outcome::Success { skip, .. } => self.apply_skips(key, &dag, skip, now),
            _ => Vec::new(),
        };
        self.update(key, |row| settle(row, task, outcome, now));
        if self.row(key).is_some_and(|row| row.state.is_final()) {
            dirty.extend(&dag.next[usize::from(key.task)]);
        }
        self.advance(key.run, dirty, now);
    }

    /// Skips the tasks a branch decided against, unless they have started. Returns the tasks that follow them, to be
    /// looked at again.
    fn apply_skips(&mut self, key: TaskKey, dag: &Dag, skip: &[(String, i32)], now: Ms) -> Vec<u16> {
        let mut dirty = Vec::new();
        for (task_id, map) in skip {
            let Some(position) = dag.position(task_id) else { continue };
            let target = TaskKey { run: key.run, task: position, map: *map };
            let open = |state| matches!(state, TaskState::Waiting | TaskState::Ready | TaskState::Sleeping);
            if target != key && self.row(target).is_some_and(|row| open(row.state)) {
                self.update(target, |row| {
                    row.state = TaskState::Skipped;
                    row.finished_at = Some(now);
                });
                dirty.extend(&dag.next[usize::from(position)]);
            }
        }
        dirty
    }

    /// The attempt is gone without a result. Call only when its process cannot be running any more.
    pub(super) fn lose(&mut self, key: TaskKey, now: Ms) {
        let limit = self.config.max_losses;
        self.update(key, |row| {
            row.attempt = None;
            row.worker = None;
            row.losses += 1;
            if row.losses < limit {
                row.state = TaskState::Ready;
                row.ready_at = Some(now);
            } else {
                row.state = TaskState::Failed;
                row.finished_at = Some(now);
            }
        });
        if self.row(key).is_some_and(|row| row.state.is_final()) {
            let dirty = self.runs.get(&key.run).map(|run| run.dag.next[usize::from(key.task)].clone());
            self.advance(key.run, dirty.unwrap_or_default(), now);
        }
    }
}

/// Records an accepted result in the task's row: the next state, with the bookkeeping that goes with it.
fn settle(row: &mut TaskRow, task: &Task, outcome: Outcome, now: Ms) {
    row.accepted = row.attempt.take();
    row.worker = None;
    row.state = match outcome {
        Outcome::Success { length, .. } => {
            row.length = length;
            TaskState::Success
        }
        Outcome::Skipped => TaskState::Skipped,
        Outcome::Failed { retry: true, delay_ms } if row.try_number <= task.retries => {
            let delay = delay_ms.unwrap_or_else(|| retry_delay(task, row.try_number));
            row.wake_at = Some(now + delay.clamp(0, LONGEST_SLEEP));
            row.try_number += 1;
            row.reschedules = 0;
            row.try_started_at = None;
            TaskState::Sleeping
        }
        Outcome::Reschedule { at } => {
            row.wake_at = Some(at.clamp(now, now + LONGEST_SLEEP));
            row.reschedules += 1;
            TaskState::Sleeping
        }
        Outcome::Failed { .. } | Outcome::Lost => TaskState::Failed,
    };
    if row.state.is_final() {
        row.finished_at = Some(now);
    }
}

fn retry_delay(task: &Task, try_number: u32) -> i64 {
    let factor = task.retry_backoff.max(1.0).powi(i32::try_from(try_number - 1).unwrap_or(i32::MAX));
    let delay = (task.retry_delay_ms as f64 * factor).min(task.max_retry_delay_ms.unwrap_or(24 * 3_600_000) as f64);
    delay as i64
}
