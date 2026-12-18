//! Everything that happens at a time is one entry of `Core::timers`: a task waking up, a DAG's next run falling due,
//! a worker's lease running out.

use super::Core;
use crate::model::{Ms, TaskKey, TaskState, WorkerId};

/// A DAG that finishes at once could otherwise catch up on years in one batch. The rest is due at the next tick.
const MAX_TIMERS_PER_EVENT: usize = 1000;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Timer {
    Task(TaskKey),
    Dag(String),
    Worker(WorkerId),
}

impl Core {
    pub(super) fn run_timers(&mut self, now: Ms) {
        for _ in 0..MAX_TIMERS_PER_EVENT {
            let Some((at, timer)) = self.timers.first().cloned() else { return };
            if at > now {
                return;
            }
            self.timers.pop_first();
            match timer {
                Timer::Task(key) => self.update(key, |row| {
                    row.state = TaskState::Ready;
                    row.ready_at = Some(now);
                    row.wake_at = None;
                }),
                Timer::Dag(dag_id) => self.create_due_run(&dag_id, now),
                Timer::Worker(id) => self.worker_gone(&id, now),
            }
        }
    }
}
