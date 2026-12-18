//! The journal as the store keeps it: rows, a fenced commit, a unique run key. Checks every committed batch.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use ostro_core::graph::Dag;
use ostro_core::model::{AttemptId, Change, DagRow, Ms, PoolRow, RunId, RunRow, RunState, TaskKey, TaskRow, TaskState};
use ostro_core::{Config, Core, Rows};

#[derive(Default)]
pub struct Db {
    pub epoch: i64,
    pub lease_until: Ms,
    versions: BTreeMap<(String, String), Arc<Dag>>,
    dags: BTreeMap<String, DagRow>,
    pools: BTreeMap<String, PoolRow>,
    pub runs: BTreeMap<RunId, RunRow>,
    pub tasks: BTreeMap<TaskKey, TaskRow>,
    unfinished: BTreeSet<RunId>,
    run_keys: BTreeSet<(String, String)>,
    pub accepted: BTreeSet<AttemptId>,
    /// Every attempt that a committed batch put into Running, even if a later change in the batch replaced it.
    pub dispatched: BTreeSet<(TaskKey, AttemptId)>,
}

impl Db {
    /// Invariant 3: a batch from an old epoch changes nothing.
    pub fn commit(&mut self, epoch: i64, changes: &[Change]) -> bool {
        if epoch != self.epoch {
            return false;
        }
        let mut tasks = BTreeMap::new();
        for change in changes {
            match change {
                Change::Version(dag) => {
                    self.versions.insert((dag.graph.dag_id.clone(), dag.version.clone()), dag.clone());
                }
                Change::Dag(row) => {
                    self.dags.insert(row.dag_id.clone(), row.clone());
                }
                Change::Pool(row) => {
                    self.pools.insert(row.name.clone(), row.clone());
                }
                Change::Run(row) => {
                    if !self.runs.contains_key(&row.id) {
                        let key = (row.dag_id.clone(), row.run_key.clone());
                        assert!(self.run_keys.insert(key), "invariant 5: run {} was created twice", row.run_key);
                    }
                    if row.state.is_final() {
                        self.unfinished.remove(&row.id);
                    } else {
                        self.unfinished.insert(row.id);
                    }
                    self.runs.insert(row.id, row.clone());
                }
                Change::Task(row) => {
                    if let (TaskState::Running, Some(attempt)) = (row.state, row.attempt) {
                        self.dispatched.insert((row.key, attempt));
                    }
                    tasks.insert(row.key, row);
                }
            }
        }
        for change in changes {
            let Change::Run(row) = change else { continue };
            let active = |id: &&RunId| self.runs[id].dag_id == row.dag_id && self.runs[id].state == RunState::Running;
            let limit = self.dag(row.id).graph.max_active_runs as usize;
            assert!(self.unfinished.iter().filter(active).count() <= limit, "max_active_runs: {row:?}");
        }
        for (key, row) in tasks {
            let old = self.tasks.get(&key);
            if let Some(old) = old {
                assert!(!old.state.is_final() || old == row, "invariant 4: finished task changed: {old:?} -> {row:?}");
            }
            if let Some(attempt) = row.accepted.filter(|_| old.and_then(|old| old.accepted) != row.accepted) {
                let was_running =
                    old.is_some_and(|old| old.state == TaskState::Running && old.attempt == Some(attempt));
                assert!(was_running, "invariant 4: accepted a result of an attempt that was not running: {row:?}");
                assert!(self.accepted.insert(attempt), "invariant 4: accepted attempt {attempt} twice");
            }
            self.tasks.insert(key, row.clone());
        }
        true
    }

    /// Equal for two runs of the same seed.
    pub fn fingerprint(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        format!("{:?}{:?}{:?}{:?}", self.dags, self.runs, self.tasks, self.dispatched).hash(&mut hasher);
        hasher.finish()
    }

    /// Every DAG is on this version and expects no further scheduled run.
    pub fn all_ended(&self, version: &str) -> bool {
        let ended = |dag: &DagRow| dag.version == version && dag.next_run_at.is_none();
        !self.dags.is_empty() && self.dags.values().all(ended)
    }

    pub fn idle(&self) -> bool {
        self.unfinished.is_empty()
    }

    pub fn dag(&self, run: RunId) -> &Arc<Dag> {
        let run = &self.runs[&run];
        &self.versions[&(run.dag_id.clone(), run.version.clone())]
    }

    pub fn pools(&self) -> impl Iterator<Item = &PoolRow> {
        self.pools.values()
    }

    pub fn load(&self, now: Ms) -> Core {
        let tasks = self.unfinished.iter().flat_map(|&run| {
            let (from, to) = (TaskKey { run, task: 0, map: -1 }, TaskKey { run, task: u16::MAX, map: i32::MAX });
            self.tasks.range(from..=to).map(|(_, row)| row.clone())
        });
        let rows = Rows {
            versions: self.versions.values().cloned().collect(),
            dags: self.dags.values().cloned().collect(),
            pools: self.pools.values().cloned().collect(),
            runs: self.unfinished.iter().map(|id| self.runs[id].clone()).collect(),
            tasks: tasks.collect(),
        };
        Core::restore(self.epoch, Config::default(), rows, now).expect("the journal can be restored")
    }
}
