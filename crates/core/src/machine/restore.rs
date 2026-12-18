//! Building a core from the rows of the journal.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::dags::DagEntry;
use super::runs::Run;
use super::timers::Timer;
use super::workers::Worker;
use super::{Config, Core, RestoreError, Rows};
use crate::graph::Dag;
use crate::model::{Ms, Output, RunRow, RunState, TaskRow, TaskState};

type Versions = BTreeMap<(String, String), Arc<Dag>>;

impl Core {
    /// `epoch` is the lease epoch. It must grow with every takeover: it makes new ids unique.
    pub fn restore(epoch: i64, config: Config, rows: Rows, now: Ms) -> Result<Self, RestoreError> {
        let mut core = Self {
            config,
            epoch,
            issued: 0,
            dags: BTreeMap::new(),
            pools: BTreeMap::new(),
            runs: BTreeMap::new(),
            workers: BTreeMap::new(),
            idle: BTreeMap::new(),
            queues: BTreeMap::new(),
            timers: BTreeSet::new(),
            out: Output::default(),
        };
        let versions: Versions =
            rows.versions.into_iter().map(|dag| ((dag.graph.dag_id.clone(), dag.version.clone()), dag)).collect();
        for row in rows.pools {
            core.pools.entry(row.name).or_default().slots = Some(row.slots);
        }
        for row in rows.dags {
            let dag = version(&versions, &row.dag_id, &row.version)?;
            let entry = DagEntry { row, dag, queued: BTreeSet::new(), running: BTreeSet::new() };
            core.dags.insert(entry.row.dag_id.clone(), entry);
        }
        for row in rows.runs {
            let dag = version(&versions, &row.dag_id, &row.version)?;
            core.restore_run(row, dag)?;
        }
        for row in rows.tasks {
            core.restore_task(row, now)?;
        }
        for run in core.runs.keys().copied().collect::<Vec<_>>() {
            core.balance(run);
        }
        for (id, worker) in &core.workers {
            core.timers.insert((worker.deadline, Timer::Worker(id.clone())));
        }
        for dag_id in core.dags.keys().cloned().collect::<Vec<_>>() {
            core.arm(&dag_id);
        }
        Ok(core)
    }

    fn restore_run(&mut self, row: RunRow, dag: Arc<Dag>) -> Result<(), RestoreError> {
        let entry = self.dags.get_mut(&row.dag_id).ok_or_else(|| RestoreError(format!("{} is missing", row.dag_id)))?;
        match row.state {
            RunState::Queued => entry.queued.insert(row.id),
            RunState::Running => entry.running.insert(row.id),
            RunState::Success | RunState::Failed => return Err(RestoreError(format!("run {} is over", row.id))),
        };
        self.runs.insert(row.id, Run::new(row, dag));
        Ok(())
    }

    fn restore_task(&mut self, row: TaskRow, now: Ms) -> Result<(), RestoreError> {
        let run = self.runs.get(&row.key.run).ok_or_else(|| RestoreError(format!("{:?} has no run", row.key)))?;
        if usize::from(row.key.task) >= run.dag.graph.tasks.len() {
            return Err(RestoreError(format!("{:?} is not in its graph", row.key)));
        }
        let timed = match row.state {
            TaskState::Ready => row.ready_at.is_some(),
            TaskState::Sleeping => row.wake_at.is_some(),
            _ => true,
        };
        if !timed {
            return Err(RestoreError(format!("{:?} is {:?} without its time", row.key, row.state)));
        }
        if row.state == TaskState::Running {
            let (Some(worker), Some(_)) = (&row.worker, row.attempt) else {
                return Err(RestoreError(format!("{:?} runs nowhere", row.key)));
            };
            let group = run.dag.graph.worker_group.clone();
            // It may have been silent for a while, but only the old core knows: its lease starts over.
            self.workers.entry(worker.clone()).or_insert_with(|| Worker::silent(group, now + self.config.lease_ms));
        }
        self.enter(&row);
        if let Some(run) = self.runs.get_mut(&row.key.run) {
            run.tasks.insert((row.key.task, row.key.map), row);
        }
        Ok(())
    }
}

fn version(versions: &Versions, dag_id: &str, version: &str) -> Result<Arc<Dag>, RestoreError> {
    let found = versions.get(&(dag_id.to_owned(), version.to_owned())).cloned();
    found.ok_or_else(|| RestoreError(format!("version {version} of {dag_id} is missing")))
}
