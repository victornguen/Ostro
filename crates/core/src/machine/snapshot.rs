//! A core's state in a form that can be compared with another's.

use std::collections::{BTreeMap, BTreeSet};

use super::Core;
use super::queues::{Lane, Queues};
use super::timers::Timer;
use crate::model::{AttemptId, DagRow, Ms, RunId, RunRow, TaskKey, TaskRow, WorkerId};

/// The durable part of the state and every index derived from it, for comparing a live core with a rebuilt one.
/// Worker timers are left out: a rebuilt core gives every worker a fresh lease.
#[derive(Debug, PartialEq)]
pub struct Snapshot {
    dags: BTreeMap<String, DagState>,
    pools: BTreeMap<String, PoolState>,
    runs: BTreeMap<RunId, RunRow>,
    counts: BTreeMap<RunId, Counts>,
    /// By run and pool.
    lanes: BTreeMap<(RunId, String), Lane>,
    tasks: BTreeMap<TaskKey, TaskRow>,
    /// Attempts that workers run, by attempt.
    live: BTreeMap<AttemptId, Live>,
    timers: BTreeSet<(Ms, Timer)>,
    queues: Queues,
}

#[derive(Debug, PartialEq)]
struct DagState {
    row: DagRow,
    queued: BTreeSet<RunId>,
    running: BTreeSet<RunId>,
}

#[derive(Debug, PartialEq)]
struct PoolState {
    slots: Option<u32>,
    used: u32,
}

/// Unfinished, busy and running tasks of a run.
#[derive(Debug, PartialEq)]
struct Counts {
    unfinished: usize,
    busy: usize,
    running: usize,
}

#[derive(Debug, PartialEq)]
struct Live {
    worker: WorkerId,
    key: TaskKey,
}

impl Core {
    /// The state to compare with a core that [`Core::restore`] built from the committed rows.
    pub fn snapshot(&self) -> Snapshot {
        let tasks = self.runs.values().flat_map(|run| run.tasks.values());
        Snapshot {
            queues: self.queues.clone(),
            dags: self
                .dags
                .iter()
                .map(|(id, entry)| {
                    let state = DagState {
                        row: entry.row.clone(),
                        queued: entry.queued.clone(),
                        running: entry.running.clone(),
                    };
                    (id.clone(), state)
                })
                .collect(),
            pools: self
                .pools
                .iter()
                .filter(|(_, pool)| pool.slots.is_some() || pool.used > 0)
                .map(|(name, pool)| (name.clone(), PoolState { slots: pool.slots, used: pool.used }))
                .collect(),
            runs: self.runs.iter().map(|(&id, run)| (id, run.row.clone())).collect(),
            counts: self
                .runs
                .iter()
                .map(|(&id, run)| (id, Counts { unfinished: run.unfinished, busy: run.busy, running: run.running }))
                .collect(),
            lanes: self
                .runs
                .iter()
                .flat_map(|(&id, run)| run.lanes.iter().map(move |(pool, lane)| ((id, pool.clone()), lane.clone())))
                .collect(),
            tasks: tasks.map(|row| (row.key, row.clone())).collect(),
            live: self
                .workers
                .iter()
                .flat_map(|(id, worker)| {
                    worker.running.iter().map(|(&attempt, &key)| (attempt, Live { worker: id.clone(), key }))
                })
                .collect(),
            timers: self.timers.iter().filter(|(_, timer)| !matches!(timer, Timer::Worker(_))).cloned().collect(),
        }
    }
}
