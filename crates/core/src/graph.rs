//! An immutable DAG version, as published by the compiler.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path};

use serde::{Deserialize, Serialize};

use crate::schedule::{Schedule, TIMES};
use crate::trigger::TriggerRule;

pub const FORMAT: u32 = 1;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Graph {
    pub format: u32,
    pub dag_id: String,
    /// Path of the DAG file inside its bundle. Only workers open it.
    pub file: String,
    /// Workers that carry this DAG's image and dependencies.
    pub worker_group: String,
    pub schedule: Option<Schedule>,
    pub catchup: bool,
    pub start_ms: Option<i64>,
    pub end_ms: Option<i64>,
    pub max_active_runs: u32,
    pub max_active_tasks: u32,
    pub tasks: Vec<Task>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub id: String,
    #[serde(default)]
    pub after: Vec<String>,
    #[serde(default)]
    pub trigger_rule: TriggerRule,
    pub pool: String,
    pub pool_slots: u32,
    pub priority: i64,
    pub retries: u32,
    pub retry_delay_ms: i64,
    /// Each retry waits this many times longer than the one before. 1 keeps the delay constant.
    pub retry_backoff: f64,
    pub max_retry_delay_ms: Option<i64>,
    #[serde(default)]
    pub mode: Mode,
    /// Present on mapped tasks: the instance count is the product of these lengths.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expand: Option<Vec<Length>>,
    #[serde(default)]
    pub setup: bool,
    #[serde(default)]
    pub teardown: bool,
    /// A teardown's failure fails the run only when the author asked for it.
    #[serde(default)]
    pub fail_run: bool,
    /// Setup tasks further upstream that must succeed first.
    #[serde(default)]
    pub setups: Vec<String>,
    /// For a teardown: tasks between its setups and itself, which must all be done first.
    #[serde(default)]
    pub scope: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// Forked from a preloaded parent process.
    #[default]
    Warm,
    /// A fresh interpreter, for libraries that are not safe to fork.
    Process,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Length {
    Literal(u32),
    /// Length of the value that this task returned.
    Task(String),
}

/// A [`Length`] resolved to a position in `graph.tasks`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LengthSource {
    Literal(u32),
    /// The task at this position returned the list.
    Task(u16),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum GraphError {
    #[error("graph format {0} is not supported")]
    Format(u32),
    #[error("task id `{0}` appears twice")]
    Duplicate(String),
    #[error("task `{task}` refers to unknown task `{other}`")]
    Unknown { task: String, other: String },
    #[error("tasks depend on each other in a cycle through `{0}`")]
    Cycle(String),
    #[error("`{0}` must be positive")]
    NotPositive(&'static str),
    #[error("`{0}` is not a path inside the bundle")]
    File(String),
    #[error("too many tasks")]
    TooLarge,
    #[error("task `{0}` is mapped over a task it does not wait for")]
    ExpandOrder(String),
    #[error("{0}")]
    Schedule(String),
    /// As in Airflow, which refuses the DAG file.
    #[error("task `{0}` is mapped over a task's result, which trigger rule `always` does not allow")]
    Always(String),
}

/// A validated graph with dependencies resolved to positions in `graph.tasks`.
#[derive(Debug, PartialEq)]
pub struct Dag {
    pub graph: Graph,
    pub version: String,
    pub(crate) after: Vec<Vec<u16>>,
    pub(crate) setups: Vec<Vec<u16>>,
    pub(crate) scope: Vec<Vec<u16>>,
    pub(crate) lengths: Vec<Option<Vec<LengthSource>>>,
    /// Tasks to look at again when this one finishes.
    pub(crate) next: Vec<Vec<u16>>,
    /// Whether the task decides the state of the run.
    pub(crate) leaf: Vec<bool>,
    index: BTreeMap<String, u16>,
}

impl Dag {
    pub fn new(graph: Graph, version: String) -> Result<Self, GraphError> {
        if graph.format != FORMAT {
            return Err(GraphError::Format(graph.format));
        }
        // Workers open this below the directory of their DAGs.
        let normal = |part| matches!(part, Component::Normal(_));
        if graph.file.is_empty() || !Path::new(&graph.file).components().all(normal) {
            return Err(GraphError::File(graph.file));
        }
        if graph.start_ms.iter().chain(&graph.end_ms).any(|at| !TIMES.contains(at)) {
            return Err(GraphError::Schedule("start or end is out of range".into()));
        }
        if graph.max_active_runs == 0 {
            return Err(GraphError::NotPositive("max_active_runs"));
        }
        if graph.max_active_tasks == 0 {
            return Err(GraphError::NotPositive("max_active_tasks"));
        }
        if let Some(schedule) = &graph.schedule {
            schedule.validate().map_err(GraphError::Schedule)?;
        }
        // Positions are u16, and runs count their tasks in one as well.
        u16::try_from(graph.tasks.len()).map_err(|_| GraphError::TooLarge)?;
        let mut index = BTreeMap::new();
        for (position, task) in graph.tasks.iter().enumerate() {
            let position = u16::try_from(position).map_err(|_| GraphError::TooLarge)?;
            if index.insert(task.id.clone(), position).is_some() {
                return Err(GraphError::Duplicate(task.id.clone()));
            }
            if task.pool_slots == 0 {
                return Err(GraphError::NotPositive("pool_slots"));
            }
        }
        let find = |task: &Task, other: &String| {
            index.get(other).copied().ok_or_else(|| GraphError::Unknown { task: task.id.clone(), other: other.clone() })
        };
        let resolve = |pick: fn(&Task) -> &Vec<String>| -> Result<Vec<Vec<u16>>, GraphError> {
            let unique = |t: &Task| {
                let found: Result<BTreeSet<u16>, _> = pick(t).iter().map(|o| find(t, o)).collect();
                Ok(found?.into_iter().collect())
            };
            graph.tasks.iter().map(unique).collect()
        };
        let after = resolve(|t| &t.after)?;
        let setups = resolve(|t| &t.setups)?;
        let scope = resolve(|t| &t.scope)?;
        let mut lengths = Vec::new();
        for (position, task) in graph.tasks.iter().enumerate() {
            let Some(expand) = &task.expand else {
                lengths.push(None);
                continue;
            };
            let mut resolved = Vec::new();
            for length in expand {
                resolved.push(match length {
                    Length::Literal(n) => LengthSource::Literal(*n),
                    Length::Task(other) => {
                        let source = find(task, other)?;
                        if !after[position].contains(&source) {
                            return Err(GraphError::ExpandOrder(task.id.clone()));
                        }
                        if task.trigger_rule == TriggerRule::Always {
                            return Err(GraphError::Always(task.id.clone()));
                        }
                        LengthSource::Task(source)
                    }
                });
            }
            lengths.push(Some(resolved));
        }
        let mut next = vec![BTreeSet::new(); graph.tasks.len()];
        for position in 0..graph.tasks.len() {
            for &up in after[position].iter().chain(&setups[position]).chain(&scope[position]) {
                next[usize::from(up)].insert(position as u16);
            }
        }
        let next: Vec<Vec<u16>> = next.into_iter().map(|set| set.into_iter().collect()).collect();
        let mut leaf: Vec<bool> = (0..graph.tasks.len()).map(|p| is_leaf(&graph, &after, p)).collect();
        if !leaf.contains(&true) {
            leaf = next.iter().map(Vec::is_empty).collect(); // a DAG of teardowns only
        }
        let dag = Self { graph, version, after, setups, scope, lengths, next, leaf, index };
        dag.check_cycles()?;
        Ok(dag)
    }

    pub fn task(&self, position: u16) -> &Task {
        &self.graph.tasks[usize::from(position)]
    }

    pub fn position(&self, task_id: &str) -> Option<u16> {
        self.index.get(task_id).copied()
    }

    fn check_cycles(&self) -> Result<(), GraphError> {
        let mut waiting = vec![0usize; self.next.len()];
        for &to in self.next.iter().flatten() {
            waiting[usize::from(to)] += 1;
        }
        let mut free: Vec<usize> = (0..waiting.len()).filter(|&p| waiting[p] == 0).collect();
        while let Some(position) = free.pop() {
            for &to in &self.next[position] {
                waiting[usize::from(to)] -= 1;
                if waiting[usize::from(to)] == 0 {
                    free.push(usize::from(to));
                }
            }
        }
        match waiting.iter().position(|&left| left > 0) {
            Some(position) => Err(GraphError::Cycle(self.graph.tasks[position].id.clone())),
            None => Ok(()),
        }
    }
}

/// Teardowns do not count towards the state of the run unless `fail_run` is set.
fn is_leaf(graph: &Graph, after: &[Vec<u16>], position: usize) -> bool {
    let counts = |p: usize| !graph.tasks[p].teardown || graph.tasks[p].fail_run;
    let has_next = (0..after.len()).any(|p| counts(p) && after[p].contains(&(position as u16)));
    counts(position) && !has_next
}
