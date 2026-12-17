//! Rows of the journal, incoming events and outgoing effects.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::graph::{Dag, Mode};

/// Milliseconds since the Unix epoch. Always passed in, never read from a clock.
pub type Ms = i64;
pub type RunId = i64;
/// Doubles as the attempt token: unique for all time, because its upper half is the lease epoch.
pub type AttemptId = i64;
pub type WorkerId = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TaskKey {
    pub run: RunId,
    /// Position in the graph the run is pinned to.
    pub task: u16,
    /// -1 for a task that is not mapped, or is not expanded yet.
    pub map: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    /// Dependencies are not met yet.
    Waiting,
    /// Dependencies are met; waiting for a slot or a worker.
    Ready,
    /// Assigned to a worker and holding its pool slots.
    Running,
    /// Waiting for a retry or the next sensor poke.
    Sleeping,
    Success,
    Failed,
    Skipped,
    UpstreamFailed,
    /// A mapped task that was replaced by its instances.
    Expanded,
}

impl TaskState {
    pub fn is_final(self) -> bool {
        !matches!(self, Self::Waiting | Self::Ready | Self::Running | Self::Sleeping)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRow {
    #[serde(flatten)]
    pub key: TaskKey,
    pub state: TaskState,
    /// Attempts the author pays for, starting at 1.
    pub try_number: u32,
    /// Attempts lost together with their worker. They have their own limit.
    pub losses: u32,
    pub attempt: Option<AttemptId>,
    pub worker: Option<WorkerId>,
    /// The last attempt whose result was accepted.
    pub accepted: Option<AttemptId>,
    pub ready_at: Option<Ms>,
    pub started_at: Option<Ms>,
    /// First start of the current try: sensors measure their timeout from here.
    pub try_started_at: Option<Ms>,
    pub reschedules: u32,
    pub wake_at: Option<Ms>,
    pub finished_at: Option<Ms>,
    /// Length of the returned list, for tasks that others are mapped over.
    pub length: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Queued,
    Running,
    Success,
    Failed,
}

impl RunState {
    pub fn is_final(self) -> bool {
        matches!(self, Self::Success | Self::Failed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunKind {
    Scheduled,
    Manual,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunRow {
    pub id: RunId,
    pub dag_id: String,
    pub version: String,
    /// Unique per DAG: the same scheduled run cannot exist twice.
    pub run_key: String,
    pub kind: RunKind,
    pub state: RunState,
    pub logical_at: Option<Ms>,
    pub interval_start: Option<Ms>,
    pub interval_end: Option<Ms>,
    pub run_after: Ms,
    pub created_at: Ms,
    pub started_at: Option<Ms>,
    pub finished_at: Option<Ms>,
    pub conf: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagRow {
    pub dag_id: String,
    /// The version new runs use.
    pub version: String,
    pub paused: bool,
    /// The next scheduled run that has not been created yet.
    pub next_run_at: Option<Ms>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolRow {
    pub name: String,
    pub slots: u32,
}

/// A row to upsert. A batch may hold several versions of a row; the last one wins.
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    /// Insert only: versions are immutable.
    Version(Arc<Dag>),
    Dag(DagRow),
    Pool(PoolRow),
    Run(RunRow),
    Task(TaskRow),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Success {
        length: Option<u32>,
        /// Downstream tasks a branch decided against.
        skip: Vec<(String, i32)>,
    },
    Skipped,
    /// `retry` is false when the task asked to fail without further attempts.
    Failed {
        retry: bool,
        delay_ms: Option<i64>,
    },
    Reschedule {
        at: Ms,
    },
    /// The agent stopped the task itself or could not run it. The process is confirmed gone.
    Lost,
}

#[derive(Debug, Clone)]
pub enum Event {
    PutDag(Arc<Dag>),
    PauseDag {
        dag_id: String,
        paused: bool,
    },
    PutPool(PoolRow),
    Trigger {
        dag_id: String,
        run_key: String,
        logical_at: Option<Ms>,
        conf: serde_json::Value,
    },
    /// Timers may be due. Harmless when none is.
    Tick,
    /// A worker (re)connected. `known` lists attempts it runs or whose result it still holds.
    WorkerUp {
        worker: WorkerId,
        group: String,
        capacity: u32,
        seq: u64,
        known: Vec<AttemptId>,
    },
    Heartbeat {
        worker: WorkerId,
        seq: u64,
    },
    /// The connection broke. The worker may still be running tasks.
    WorkerCut {
        worker: WorkerId,
    },
    /// The worker and everything on it is confirmed dead.
    WorkerGone {
        worker: WorkerId,
    },
    Started {
        key: TaskKey,
        attempt: AttemptId,
    },
    Finished {
        worker: WorkerId,
        key: TaskKey,
        attempt: AttemptId,
        outcome: Outcome,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Start {
    pub key: TaskKey,
    pub attempt: AttemptId,
    /// The last heartbeat the core had seen when it made this decision. The agent counts its stop deadline
    /// from the moment it sent that heartbeat, so a start that was delayed on the way cannot outlive the lease.
    pub heard: u64,
    pub task_id: String,
    pub file: String,
    pub mode: Mode,
    pub try_number: u32,
    pub max_tries: u32,
    pub reschedules: u32,
    pub try_started_at: Option<Ms>,
    pub run: RunRow,
}

/// To be carried out only after the changes returned with it are committed.
#[derive(Debug, Clone, PartialEq)]
pub enum Effect {
    Start {
        worker: WorkerId,
        start: Box<Start>,
    },
    Stop {
        worker: WorkerId,
        attempt: AttemptId,
    },
    /// The result is stored, now or earlier: the agent may forget it.
    Accepted {
        worker: WorkerId,
        attempt: AttemptId,
    },
    /// The result was ignored, because it came too late or its run is over: the agent may forget it.
    Rejected {
        worker: WorkerId,
        attempt: AttemptId,
    },
    /// The core has seen this heartbeat and counts the worker's lease from it. Only a core that still holds the
    /// lease may say so: otherwise a stalled old core would keep tasks alive that its successor has given up on.
    Heard {
        worker: WorkerId,
        seq: u64,
    },
    /// The core does not know this worker: it must introduce itself again.
    Reconnect {
        worker: WorkerId,
    },
}

#[derive(Debug, Default, PartialEq)]
pub struct Output {
    pub changes: Vec<Change>,
    pub effects: Vec<Effect>,
    /// Set when this event was a result that has just been accepted for the first time.
    pub accepted: Option<TaskKey>,
    /// Set when this event created a run.
    pub created: Option<RunId>,
}
