//! A run: its task rows, and how they become ready, skipped or expanded until the run itself is over.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::Core;
use super::queues::Lane;
use crate::graph::{Dag, LengthSource};
use crate::model::{Change, Ms, RunId, RunRow, RunState, TaskKey, TaskRow, TaskState};
use crate::trigger::{Upstream, Verdict};

#[derive(Debug)]
pub(super) struct Run {
    pub(super) row: RunRow,
    pub(super) dag: Arc<Dag>,
    pub(super) tasks: BTreeMap<(u16, i32), TaskRow>,
    pub(super) unfinished: usize,
    /// Tasks that will change state without another task finishing first.
    pub(super) busy: usize,
    /// Limited by `max_active_tasks`.
    pub(super) running: usize,
    /// Ready tasks by pool.
    pub(super) lanes: BTreeMap<String, Lane>,
}

/// How many instances a task has.
enum Instances {
    /// An ordinary task.
    Single,
    /// A mapped task with this many.
    Count(u32),
    /// A mapped task whose count cannot be known: a source has no length yet, or the product is too large.
    Unknown,
}

impl Run {
    pub(super) fn new(row: RunRow, dag: Arc<Dag>) -> Self {
        Self { row, dag, tasks: BTreeMap::new(), unfinished: 0, busy: 0, running: 0, lanes: BTreeMap::new() }
    }

    fn rows(&self, task: u16) -> impl Iterator<Item = &TaskRow> {
        self.tasks.range((task, -1)..=(task, i32::MAX)).map(|(_, row)| row)
    }

    // ponytail: counts all upstream instances each time one finishes, so a fan-in of n costs n^2 in total.
    // Keep running counts per task if runs with thousands of mapped instances become slow.
    fn count(&self, upstream: &[u16]) -> Upstream {
        let mut up = Upstream::default();
        for &task in upstream {
            let setup = usize::from(self.dag.task(task).setup);
            for row in self.rows(task).filter(|row| row.state != TaskState::Expanded) {
                up.total += 1;
                up.setups += setup;
                match row.state {
                    TaskState::Success => {
                        up.success += 1;
                        up.setups_success += setup;
                    }
                    TaskState::Skipped => {
                        up.skipped += 1;
                        up.setups_skipped += setup;
                    }
                    TaskState::Failed => up.failed += 1,
                    TaskState::UpstreamFailed => up.upstream_failed += 1,
                    _ => {}
                }
            }
        }
        up
    }

    fn verdict(&self, task: u16) -> Verdict {
        let at = usize::from(task);
        let spec = self.dag.task(task);
        let direct = spec.trigger_rule.decide(self.count(&self.dag.after[at]));
        if spec.teardown {
            let scope = self.count(&self.dag.scope[at]);
            let done = scope.success + scope.skipped + scope.failed + scope.upstream_failed == scope.total;
            return if direct == Verdict::Run && !done { Verdict::Wait } else { direct };
        }
        let setups = self.count(&self.dag.setups[at]);
        if setups.failed + setups.upstream_failed > 0 {
            Verdict::UpstreamFailed
        } else if setups.skipped > 0 {
            Verdict::Skip
        } else if direct == Verdict::Run && setups.success < setups.total {
            Verdict::Wait
        } else {
            direct
        }
    }

    /// Like Airflow, this does not wait for a source that is not finished: a trigger rule that fires before then
    /// fails the task.
    fn instances(&self, task: u16) -> Instances {
        let Some(sources) = self.dag.lengths[usize::from(task)].as_ref() else { return Instances::Single };
        let length = |source: &LengthSource| match *source {
            LengthSource::Literal(literal) => Some(literal),
            LengthSource::Task(task) if self.dag.lengths[usize::from(task)].is_some() => {
                // Before expansion the only row is the unfinished placeholder.
                if self.rows(task).any(|row| !row.state.is_final()) {
                    return None;
                }
                u32::try_from(self.rows(task).filter(|row| row.state == TaskState::Success).count()).ok()
            }
            LengthSource::Task(task) => self.tasks.get(&(task, -1))?.length,
        };
        match sources.iter().try_fold(1u32, |product, source| product.checked_mul(length(source)?)) {
            Some(count) => Instances::Count(count),
            None => Instances::Unknown,
        }
    }
}

impl TaskRow {
    pub(super) fn new(key: TaskKey) -> Self {
        Self {
            key,
            state: TaskState::Waiting,
            try_number: 1,
            losses: 0,
            attempt: None,
            worker: None,
            accepted: None,
            ready_at: None,
            started_at: None,
            try_started_at: None,
            reschedules: 0,
            wake_at: None,
            finished_at: None,
            length: None,
        }
    }
}

impl Core {
    /// Looks again at the tasks in `dirty` and at everything that follows from them.
    pub(super) fn advance(&mut self, run_id: RunId, mut dirty: Vec<u16>, now: Ms) {
        while let Some(task) = dirty.pop() {
            let Some(run) = self.runs.get(&run_id) else { return };
            let key = TaskKey { run: run_id, task, map: -1 };
            if run.tasks.get(&(task, -1)).is_none_or(|row| row.state != TaskState::Waiting) {
                continue;
            }
            let state = match run.verdict(task) {
                Verdict::Wait => continue,
                Verdict::Skip => TaskState::Skipped,
                Verdict::UpstreamFailed => TaskState::UpstreamFailed,
                Verdict::Run => match run.instances(task) {
                    Instances::Single => TaskState::Ready,
                    Instances::Count(0) => TaskState::Skipped,
                    Instances::Count(count) if count <= self.config.max_map_length => {
                        self.expand(key, count, now);
                        continue;
                    }
                    Instances::Count(_) | Instances::Unknown => TaskState::UpstreamFailed,
                },
            };
            if state.is_final() {
                dirty.extend(&run.dag.next[usize::from(task)]);
            }
            self.update(key, |row| {
                row.state = state;
                if state == TaskState::Ready {
                    row.ready_at = Some(now);
                } else {
                    row.finished_at = Some(now);
                }
            });
        }
        self.finish_run(run_id, now);
    }

    fn expand(&mut self, key: TaskKey, count: u32, now: Ms) {
        // Instances first: the run must never look finished in between.
        for map in 0..count as i32 {
            let mut row = TaskRow::new(TaskKey { map, ..key });
            row.state = TaskState::Ready;
            row.ready_at = Some(now);
            self.insert(row);
        }
        self.update(key, |row| {
            row.state = TaskState::Expanded;
            row.finished_at = Some(now);
        });
    }

    fn finish_run(&mut self, run_id: RunId, now: Ms) {
        let Some(run) = self.runs.get_mut(&run_id) else { return };
        // Nothing is left to do, or what is left waits for something that cannot happen any more.
        if run.busy > 0 {
            return;
        }
        let broken = |state| matches!(state, TaskState::Failed | TaskState::UpstreamFailed);
        let failed = run.unfinished > 0
            || run.tasks.values().any(|row| run.dag.leaf[usize::from(row.key.task)] && broken(row.state));
        run.row.state = if failed { RunState::Failed } else { RunState::Success };
        run.row.finished_at = Some(now);
        self.out.changes.push(Change::Run(run.row.clone()));
        let dag_id = run.row.dag_id.clone();
        self.disarm(&dag_id);
        self.runs.remove(&run_id);
        if let Some(entry) = self.dags.get_mut(&dag_id) {
            entry.running.remove(&run_id);
        }
        self.promote(&dag_id, now);
        self.arm(&dag_id);
    }
}
