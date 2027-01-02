//! What the journal determines, and `fold`, the only way it changes. A replica, a recovering leader and the
//! leader itself all apply the same facts with the same function, so they cannot disagree.
//!
//! Besides the journaled values, `State` keeps indexes derived from them (ready queues, slots held, open tasks).
//! They change only together with the task they belong to, in [`State::set_task`], and are part of the snapshot.

mod fold;
mod wait;

pub use wait::{Block, Room};

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::fact::{Data, Feature, Token, Trigger};
use crate::ir::Flow;
use crate::model::{Ms, RunId};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    #[default]
    Pending,
    Ready,
    Assigned,
    Running,
    RetryWait,
    Succeeded,
    Failed,
    NotTaken,
    UpstreamFailed,
    Cancelling,
    Cancelled,
}

impl TaskState {
    pub fn is_final(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::NotTaken | Self::UpstreamFailed | Self::Cancelled)
    }

    /// The attempt may be alive on a worker, so the task keeps its limit slots and its place on the agent.
    pub fn holds(self) -> bool {
        matches!(self, Self::Assigned | Self::Running | Self::Cancelling)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Queued,
    Running,
    Cancelling,
}

/// The default is a task as a run starts with it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub state: TaskState,
    /// Assignments so far, abandoned ones included: the attempt number of the latest token.
    pub attempts: u32,
    pub user_failures: u32,
    pub infra_failures: u32,
    /// The latest attempt's token, kept after it ends: it answers repeated and late results.
    pub token: Option<Token>,
    /// The agent of the latest attempt while it holds its slots, and while it is suspected.
    pub agent: Option<String>,
    /// The latest attempt's lease ran out. Its success is still taken until a new attempt is assigned.
    pub suspected: bool,
    pub ready_at: Option<Ms>,
    pub retry_at: Option<Ms>,
    pub outputs: Vec<Data>,
    /// Why the latest failure that gave a reason failed. Text for people: nothing in the core reads it. Left out of a
    /// snapshot while there is none, which is always so before [`Feature::FailureCause`] is enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// When the latest attempt was assigned, started and ended. Kept only from [`Feature::AttemptTimes`] on, and left
    /// out of a snapshot while there is none, so that a binary without the feature reads it until then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_at: Option<Ms>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Ms>,
    /// Also when a task that never had an attempt was skipped or cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<Ms>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    pub flow: String,
    pub version: String,
    pub key: String,
    pub partition: Option<String>,
    pub generation: u32,
    pub params: Json,
    pub trigger: Trigger,
    pub state: RunState,
    pub created_at: Ms,
    pub started_at: Option<Ms>,
    /// By position in the pinned version. Empty until the run starts.
    pub tasks: Vec<Task>,
    /// Tasks not in a final state.
    pub open: u32,
    /// Tasks holding slots: limited by `max_active_tasks`.
    pub active: u32,
    /// When its cancellation began. Kept, and left out of a snapshot, as a task's times are.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_at: Option<Ms>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowEntry {
    /// Every registered version: unfinished runs stay pinned to theirs.
    // ponytail: versions are never dropped; drop those that are not current and have no runs if memory grows.
    pub versions: BTreeMap<String, Flow>,
    /// The version new runs use.
    pub current: Option<String>,
    pub active: bool,
    /// An operator paused the schedule. Publishing, activating and deactivating the flow leave it as it is. Left out
    /// of a snapshot while false, so that one from before [`Feature::SchedulePause`] is enabled has no name that a
    /// binary without the feature refuses.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    /// Every due time of the schedule up to here has been handled. Starts at registration.
    pub cursor: Ms,
    /// Keys of unfinished runs, and of runs that finished at most [`RECENT_KEYS_MS`] before the latest finish.
    /// Older ones live only in the store.
    pub keys: BTreeMap<String, RunId>,
    pub queued: BTreeSet<RunId>,
    /// Running or cancelling: they count towards `max_active_runs`.
    pub running: BTreeSet<RunId>,
}

impl FlowEntry {
    pub fn current(&self) -> Option<&Flow> {
        self.versions.get(self.current.as_ref()?)
    }

    /// Whether the flow's schedule, if it has one, creates runs now.
    pub fn schedule_runs(&self) -> bool {
        self.active && !self.paused
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limit {
    pub capacity: u32,
    /// May exceed `capacity` after it was lowered: nothing is preempted.
    pub held: u32,
}

/// How long a finished run's key is still known to the core. The store keeps keys for good; this covers the time
/// until the facts that finished a run are committed and the store can answer for it.
pub const RECENT_KEYS_MS: Ms = 3_600_000;

/// A ready task's place in its pool's queue: the longest waiting first.
pub type Place = (Ms, RunId, u16);

/// A snapshot is this, serialized. Every part of it refuses a field it does not know: a node that loaded a snapshot
/// of a newer binary would drop what it does not understand and fold on from a state the journal never had.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    time: Ms,
    limits: BTreeMap<String, Limit>,
    flows: BTreeMap<String, FlowEntry>,
    runs: BTreeMap<RunId, Run>,
    ready: BTreeMap<String, BTreeSet<Place>>,
    /// Tasks holding slots, by the agent they are assigned to.
    held_by: BTreeMap<String, BTreeSet<(RunId, u16)>>,
    /// `(finished at, flow, key)` of finished runs whose key is still in their flow's `keys`.
    finished: BTreeSet<(Ms, String, String)>,
    /// Left out of a snapshot while empty, so that a binary that knows no features reads it until one is enabled,
    /// and refuses it after.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    features: BTreeSet<Feature>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("fact `{kind}` at {at} cannot be applied: {reason}")]
pub struct FoldError {
    pub kind: &'static str,
    pub at: Ms,
    pub reason: String,
}

impl State {
    /// The time of the latest fact. Journaled time never goes back.
    pub fn time(&self) -> Ms {
        self.time
    }

    pub fn limits(&self) -> &BTreeMap<String, Limit> {
        &self.limits
    }

    pub fn flows(&self) -> &BTreeMap<String, FlowEntry> {
        &self.flows
    }

    /// Unfinished runs.
    pub fn runs(&self) -> &BTreeMap<RunId, Run> {
        &self.runs
    }

    pub fn run(&self, run: RunId) -> Option<&Run> {
        self.runs.get(&run)
    }

    pub fn task(&self, run: RunId, task: u16) -> Option<&Task> {
        self.runs.get(&run)?.tasks.get(usize::from(task))
    }

    /// The version a run is pinned to.
    pub fn flow_of(&self, run: RunId) -> Option<&Flow> {
        let run = self.runs.get(&run)?;
        self.flows.get(&run.flow)?.versions.get(&run.version)
    }

    /// `(finished at, flow, key)` of the finished runs whose keys are still known.
    pub fn finished_keys(&self) -> &BTreeSet<(Ms, String, String)> {
        &self.finished
    }

    pub fn enabled(&self, feature: Feature) -> bool {
        self.features.contains(&feature)
    }

    /// Ready tasks by pool.
    pub fn ready(&self) -> &BTreeMap<String, BTreeSet<Place>> {
        &self.ready
    }

    /// Tasks holding slots, by the agent they are assigned to.
    pub fn held_by(&self) -> &BTreeMap<String, BTreeSet<(RunId, u16)>> {
        &self.held_by
    }

    /// The only way a task changes: the indexes leave the old state and enter the new one.
    fn set_task(&mut self, run_id: RunId, position: u16, change: impl FnOnce(&mut Task)) {
        let Some(flow) = self.flow_of(run_id).cloned() else { return };
        let Some(task) = self.task(run_id, position).cloned() else { return };
        self.index(run_id, position, &flow, &task, false);
        let mut task = task;
        change(&mut task);
        self.index(run_id, position, &flow, &task, true);
        if let Some(slot) = self.runs.get_mut(&run_id).and_then(|run| run.tasks.get_mut(usize::from(position))) {
            *slot = task;
        }
    }

    fn index(&mut self, run_id: RunId, position: u16, flow: &Flow, task: &Task, add: bool) {
        let step =
            |count: &mut u32, by: u32| *count = if add { count.saturating_add(by) } else { count.saturating_sub(by) };
        let Some(run) = self.runs.get_mut(&run_id) else { return };
        if !task.state.is_final() {
            step(&mut run.open, 1);
        }
        if task.state == TaskState::Ready {
            let place = (task.ready_at.unwrap_or_default(), run_id, position);
            let queue = self.ready.entry(flow.ir().pool.clone()).or_default();
            if add {
                queue.insert(place);
            } else {
                queue.remove(&place);
                if queue.is_empty() {
                    self.ready.remove(&flow.ir().pool);
                }
            }
        }
        if !task.state.holds() {
            return;
        }
        step(&mut run.active, 1);
        for limit in flow.task(position).map_or(&[][..], |task| &task.limits) {
            if let Some(held) = self.limits.get_mut(&limit.name) {
                step(&mut held.held, limit.weight);
            }
        }
        if let Some(agent) = &task.agent {
            let tasks = self.held_by.entry(agent.clone()).or_default();
            if add {
                tasks.insert((run_id, position));
            } else {
                tasks.remove(&(run_id, position));
                if tasks.is_empty() {
                    self.held_by.remove(agent);
                }
            }
        }
    }
}
