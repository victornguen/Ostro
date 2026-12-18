//! The state machine. Every change of a task goes through [`Core::update`], which keeps the queues, pool usage,
//! timers and worker load in step with the rows. [`Core::restore`] builds all of those from the rows alone.
//!
//! One `impl Core` block per concern, each in its own module:
//! - `dags`: DAG versions, pausing, and when a scheduled or manual run is created and started
//! - `runs`: a run's task rows, and how they become ready, skipped or expanded until the run finishes
//! - `queues`: task rows with the indexes derived from them, and handing ready tasks to workers
//! - `workers`: worker leases and what each worker runs
//! - `attempts`: what a worker reports about an attempt, and what is done about a lost one
//! - `timers`: everything that happens at a time
//! - `restore` and `snapshot`: rebuilding the state from rows, and comparing two states

mod attempts;
mod dags;
mod queues;
mod restore;
mod runs;
mod snapshot;
mod timers;
mod workers;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::graph::Dag;
use crate::model::{Change, DagRow, Event, Ms, Output, PoolRow, RunId, RunRow, TaskRow, WorkerId};

use dags::DagEntry;
use queues::{Pool, Queues};
use runs::Run;
use timers::Timer;
use workers::Worker;

pub use snapshot::Snapshot;

/// Run keys that start with this belong to the schedule: a manual run must not take one.
pub const SCHEDULED: &str = "scheduled__";

#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// How long after the last sign of life a worker counts as dead. Must exceed the agent's own stop deadline.
    pub lease_ms: i64,
    /// How many attempts a task may lose together with their workers.
    pub max_losses: u32,
    /// Most instances one mapped task may have.
    pub max_map_length: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self { lease_ms: 12 * 60_000, max_losses: 3, max_map_length: 1024 }
    }
}

/// Everything a new core needs to continue: the rows of the journal that are still in use.
#[derive(Debug, Clone, Default)]
pub struct Rows {
    pub versions: Vec<Arc<Dag>>,
    pub dags: Vec<DagRow>,
    pub pools: Vec<PoolRow>,
    /// Unfinished runs only.
    pub runs: Vec<RunRow>,
    /// Tasks of those runs.
    pub tasks: Vec<TaskRow>,
}

#[derive(Debug, thiserror::Error)]
#[error("journal is inconsistent: {0}")]
pub struct RestoreError(String);

#[derive(Debug, thiserror::Error)]
#[error("this lease epoch has issued all its ids")]
pub struct IdsExhausted;

/// The scheduler. It owns all state; [`Core::handle`] is the only way to change it.
#[derive(Debug)]
pub struct Core {
    config: Config,
    epoch: i64,
    /// Ids are `epoch << 32 | issued`: once this is spent, the next one would repeat an id of another epoch.
    issued: u32,
    dags: BTreeMap<String, DagEntry>,
    pools: BTreeMap<String, Pool>,
    runs: BTreeMap<RunId, Run>,
    workers: BTreeMap<WorkerId, Worker>,
    /// Connected workers with room, by group; the least loaded is last.
    idle: BTreeMap<String, BTreeSet<(u32, WorkerId)>>,
    /// Ready tasks by pool and worker group. Empty queues are removed.
    queues: Queues,
    timers: BTreeSet<(Ms, Timer)>,
    out: Output,
}

impl Core {
    /// Fails once this epoch has issued all its ids. The core then creates no runs and starts no tasks, and the
    /// caller has to give up the lease: the next epoch starts over.
    pub fn ids_left(&self) -> Result<(), IdsExhausted> {
        if self.issued == u32::MAX { Err(IdsExhausted) } else { Ok(()) }
    }

    /// When [`Event::Tick`] has something to do next.
    pub fn next_wakeup(&self) -> Option<Ms> {
        self.timers.first().map(|(at, _)| *at)
    }

    /// Whether a queued or running run of the DAG has this key.
    pub fn has_active_run(&self, dag_id: &str, run_key: &str) -> bool {
        self.dags.get(dag_id).is_some_and(|entry| {
            let runs = entry.queued.iter().chain(&entry.running);
            runs.filter_map(|id| self.runs.get(id)).any(|run| run.row.run_key == run_key)
        })
    }

    /// Whether any version of the DAG has been put.
    pub fn has_dag(&self, dag_id: &str) -> bool {
        self.dags.contains_key(dag_id)
    }

    /// (ready tasks waiting in queues, running tasks, unfinished runs)
    pub fn load(&self) -> (usize, usize, usize) {
        let waiting = self.queues.values().map(BTreeSet::len).sum();
        (waiting, self.workers.values().map(|w| w.running.len()).sum(), self.runs.len())
    }

    /// Applies one event at time `now`. The rows to commit and the messages to send afterwards are in the output.
    pub fn handle(&mut self, event: Event, now: Ms) -> Output {
        match event {
            Event::PutDag(dag) => self.put_dag(dag, now),
            Event::PauseDag { dag_id, paused } => self.pause_dag(&dag_id, paused, now),
            Event::PutPool(row) => {
                self.pools.entry(row.name.clone()).or_default().slots = Some(row.slots);
                self.out.changes.push(Change::Pool(row));
            }
            Event::Trigger { dag_id, run_key, logical_at, conf } => {
                self.trigger(&dag_id, run_key, logical_at, conf, now)
            }
            Event::Tick => {}
            Event::WorkerUp { worker, group, capacity, seq, known } => {
                self.worker_up(worker, group, capacity, seq, &known, now)
            }
            Event::Heartbeat { worker, seq } => self.heartbeat(worker, seq, now),
            Event::WorkerCut { worker } => self.with_worker(&worker, |w| w.connected = false),
            Event::WorkerGone { worker } => self.worker_gone(&worker, now),
            Event::Started { key, attempt } => self.started(key, attempt, now),
            Event::Finished { worker, key, attempt, outcome } => self.finished(worker, key, attempt, outcome, now),
        }
        self.run_timers(now);
        self.dispatch();
        std::mem::take(&mut self.out)
    }

    fn issue(&mut self) -> Option<i64> {
        self.issued = self.issued.checked_add(1)?;
        Some((self.epoch << 32) | i64::from(self.issued))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::model::Effect;

    const T0: Ms = 1_767_225_600_000;

    /// Tasks `a` and `b` after it, pool `p` with room, and a worker with room.
    pub(super) fn core() -> Core {
        let task = |id: &str, after: &[&str]| {
            json!({"id": id, "after": after, "pool": "p", "pool_slots": 1, "priority": 1, "retries": 0,
                   "retry_delay_ms": 0, "retry_backoff": 1.0, "max_retry_delay_ms": null})
        };
        let graph = json!({"format": 1, "dag_id": "d", "file": "d.py", "worker_group": "default", "schedule": null,
                           "catchup": false, "start_ms": T0, "end_ms": null, "max_active_runs": 16,
                           "max_active_tasks": 16, "tasks": [task("a", &[]), task("b", &["a"])]});
        let dag = Dag::new(serde_json::from_value(graph).unwrap(), "1".into()).unwrap();
        let mut core = Core::restore(2, Config::default(), Rows::default(), T0).unwrap();
        core.handle(Event::PutPool(PoolRow { name: "p".into(), slots: 100 }), T0);
        core.handle(Event::PutDag(Arc::new(dag)), T0);
        core
    }

    pub(super) fn trigger(core: &mut Core) -> Output {
        let event = Event::Trigger { dag_id: "d".into(), run_key: "one".into(), logical_at: None, conf: json!({}) };
        core.handle(event, T0)
    }

    pub(super) fn worker_up(core: &mut Core) -> Output {
        let up = Event::WorkerUp { worker: "w".into(), group: "default".into(), capacity: 100, seq: 1, known: vec![] };
        core.handle(up, T0)
    }

    #[test]
    fn an_epoch_never_issues_an_id_of_the_next_one() {
        let mut core = core();
        worker_up(&mut core);
        core.issued = u32::MAX - 1;
        let output = trigger(&mut core);
        let ids = output.changes.iter().flat_map(|change| match change {
            Change::Run(row) => vec![row.id],
            Change::Task(row) => [row.key.run].into_iter().chain(row.attempt).collect(),
            _ => vec![],
        });
        for id in ids {
            assert_eq!(id >> 32, 2, "id {id:#x} belongs to another epoch");
        }
        assert!(core.ids_left().is_err(), "the server must give up the lease");
        assert!(!output.effects.iter().any(|effect| matches!(effect, Effect::Start { .. })), "{:?}", output.effects);
    }
}
