//! Drives a core and keeps the rows it writes, like the store does.
#![allow(dead_code, clippy::unwrap_used, clippy::panic)]

use std::collections::BTreeMap;
use std::sync::Arc;

use ostro_core::graph::{Dag, Graph};
use ostro_core::model::*;
use ostro_core::{Config, Core, Rows};
use serde_json::{Value, json};

pub const SECOND: Ms = 1000;
pub const MINUTE: Ms = 60 * SECOND;
pub const HOUR: Ms = 60 * MINUTE;
/// 2026-01-01T00:00:00Z
pub const T0: Ms = 1_767_225_600_000;

pub struct Rig {
    pub core: Core,
    pub now: Ms,
    pub epoch: i64,
    pub started: Vec<Start>,
    pub output: Output,
    versions: BTreeMap<String, Arc<Dag>>,
    dags: BTreeMap<String, DagRow>,
    pub pools: BTreeMap<String, PoolRow>,
    pub runs: BTreeMap<RunId, RunRow>,
    pub tasks: BTreeMap<TaskKey, TaskRow>,
}

/// A graph with these tasks. `extra` overrides fields of the graph.
pub fn dag(tasks: Value, extra: Value) -> Arc<Dag> {
    let tasks = tasks.as_array().unwrap().iter().map(|task| {
        let base = json!({"pool": "p", "pool_slots": 1, "priority": 1, "retries": 0, "retry_delay_ms": 0,
                          "retry_backoff": 1.0, "max_retry_delay_ms": null});
        merge(base, task)
    });
    let base = json!({"format": 1, "dag_id": "d", "file": "d.py", "worker_group": "default", "schedule": null,
                      "catchup": false, "start_ms": T0, "end_ms": null, "max_active_runs": 16, "max_active_tasks": 16,
                      "tasks": tasks.collect::<Vec<Value>>()});
    let graph: Graph = serde_json::from_value(merge(base, &extra)).unwrap();
    let version = serde_json::to_string(&graph).unwrap();
    Arc::new(Dag::new(graph, version).unwrap())
}

fn merge(mut base: Value, over: &Value) -> Value {
    base.as_object_mut().unwrap().extend(over.as_object().unwrap().clone());
    base
}

impl Rig {
    pub fn new() -> Self {
        let core = Core::restore(1, Config::default(), Rows::default(), T0).unwrap();
        Self {
            core,
            now: T0,
            epoch: 1,
            started: Vec::new(),
            output: Output::default(),
            versions: BTreeMap::new(),
            dags: BTreeMap::new(),
            pools: BTreeMap::new(),
            runs: BTreeMap::new(),
            tasks: BTreeMap::new(),
        }
    }

    /// One DAG, a pool `p`, a worker `w` with plenty of room, and one run.
    pub fn with(dag: Arc<Dag>, slots: u32) -> Self {
        let mut rig = Self::new();
        rig.send(Event::PutPool(PoolRow { name: "p".into(), slots }));
        rig.worker("w", 100);
        rig.send(Event::PutDag(dag));
        rig.trigger("one");
        rig
    }

    pub fn send(&mut self, event: Event) {
        let output = self.core.handle(event, self.now);
        for change in &output.changes {
            match change.clone() {
                Change::Version(dag) => drop(self.versions.insert(dag.version.clone(), dag)),
                Change::Dag(row) => drop(self.dags.insert(row.dag_id.clone(), row)),
                Change::Pool(row) => drop(self.pools.insert(row.name.clone(), row)),
                Change::Run(row) => drop(self.runs.insert(row.id, row)),
                Change::Task(row) => drop(self.tasks.insert(row.key, row)),
            }
        }
        for effect in &output.effects {
            if let Effect::Start { start, .. } = effect {
                self.started.push((**start).clone());
            }
        }
        self.output = output;
    }

    /// What a new core reads from the journal.
    pub fn rows(&self) -> Rows {
        let open = |run: &RunId| !self.runs[run].state.is_final();
        Rows {
            versions: self.versions.values().cloned().collect(),
            dags: self.dags.values().cloned().collect(),
            pools: self.pools.values().cloned().collect(),
            runs: self.runs.values().filter(|run| open(&run.id)).cloned().collect(),
            tasks: self.tasks.values().filter(|task| open(&task.key.run)).cloned().collect(),
        }
    }

    pub fn rebuild(&self, epoch: i64) -> Core {
        Core::restore(epoch, Config::default(), self.rows(), self.now).unwrap()
    }

    pub fn fail_over(&mut self) {
        self.epoch += 1;
        self.core = self.rebuild(self.epoch);
    }

    /// Moves the clock to `at`, waking the core whenever it asked for it.
    pub fn wait_until(&mut self, at: Ms) {
        while let Some(wakeup) = self.core.next_wakeup().filter(|&wakeup| wakeup <= at) {
            self.now = self.now.max(wakeup);
            self.send(Event::Tick);
        }
        self.now = at;
    }

    pub fn worker(&mut self, id: &str, capacity: u32) {
        self.send(Event::WorkerUp { worker: id.into(), group: "default".into(), capacity, seq: 1, known: vec![] });
    }

    pub fn trigger(&mut self, run_key: &str) {
        let (dag_id, run_key) = ("d".into(), run_key.into());
        self.send(Event::Trigger { dag_id, run_key, logical_at: None, conf: json!({}) });
    }

    /// The running attempt of a task in the latest run that has it.
    pub fn attempt(&self, task: &str, map: i32) -> (TaskKey, AttemptId, WorkerId) {
        let start = self.started.iter().rev().find(|s| s.task_id == task && s.key.map == map);
        let start = start.unwrap_or_else(|| panic!("{task}[{map}] was never started"));
        let row = &self.tasks[&start.key];
        (start.key, start.attempt, row.worker.clone().unwrap_or_default())
    }

    pub fn finish(&mut self, task: &str, outcome: Outcome) {
        self.finish_mapped(task, -1, outcome);
    }

    pub fn finish_mapped(&mut self, task: &str, map: i32, outcome: Outcome) {
        let (key, attempt, worker) = self.attempt(task, map);
        self.send(Event::Finished { worker, key, attempt, outcome });
    }

    pub fn states(&self) -> Vec<(u16, i32, TaskState)> {
        self.tasks.values().map(|row| (row.key.task, row.key.map, row.state)).collect()
    }

    pub fn started_tasks(&self) -> Vec<&str> {
        self.started.iter().map(|start| start.task_id.as_str()).collect()
    }

    pub fn dag_row(&self, dag_id: &str) -> &DagRow {
        &self.dags[dag_id]
    }

    pub fn run_state(&self) -> RunState {
        self.runs.values().last().unwrap().state
    }
}

pub fn ok() -> Outcome {
    Outcome::Success { length: None, skip: vec![] }
}

pub fn failed() -> Outcome {
    Outcome::Failed { retry: true, delay_ms: None }
}
