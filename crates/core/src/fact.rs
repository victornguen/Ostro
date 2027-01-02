//! The journal's facts: what the leader decided, in the form every replica folds.

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::ir::Flow;
use crate::model::{Ms, RunId};

/// Fences every message about one attempt. The nonce makes a token unique even if journal writes were lost and
/// an attempt number is issued twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Token {
    pub run: RunId,
    pub task: u16,
    pub attempt: u32,
    pub nonce: u64,
}

/// A named value: a task's input or output.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Data {
    pub name: String,
    pub value: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Value {
    Inline(Json),
    Ref(Ref),
}

/// An object in storage, pinned to the version that the attempt wrote.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ref {
    pub uri: String,
    pub version_id: String,
    pub checksum: String,
    pub size: u64,
    pub schema: Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    /// The task's code failed: counts against the author's retries.
    User,
    /// The worker was lost: counts against the platform's own budget.
    Infra,
}

/// New journal content waits for its feature: a binary writes it only once a committed `FeatureEnabled` says that
/// every node can read it. A name this binary does not know is refused where it is read, from a fact or a snapshot,
/// as an unknown kind is: the node stops instead of folding past it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Feature {
    /// A failure reported by an agent says whose it is and why: an infrastructure failure spends the platform's
    /// budget, and `TaskFailed` carries the reason.
    FailureCause,
    /// The state keeps when each task's latest attempt was assigned, started and ended, and when its run's
    /// cancellation began. The facts already carry these times; only snapshots change.
    AttemptTimes,
    /// A flow's schedule can be paused and resumed: the fact `SchedulePaused`, and the flag in the state.
    SchedulePause,
    /// A task of a flow may name the secrets it is given: the field `secrets` of a registered flow's task.
    Secrets,
}

/// Every feature this binary knows.
pub const FEATURES: [Feature; 4] =
    [Feature::FailureCause, Feature::AttemptTimes, Feature::SchedulePause, Feature::Secrets];

impl Feature {
    pub fn name(self) -> &'static str {
        match self {
            Self::FailureCause => "failure-cause",
            Self::AttemptTimes => "attempt-times",
            Self::SchedulePause => "schedule-pause",
            Self::Secrets => "secrets",
        }
    }

    pub fn named(name: &str) -> Option<Self> {
        FEATURES.into_iter().find(|feature| feature.name() == name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkipReason {
    UpstreamFailed,
    NotTaken,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunEnd {
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Trigger {
    Schedule,
    Manual,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Fact {
    LimitSet {
        at: Ms,
        name: String,
        capacity: u32,
    },
    FlowRegistered {
        at: Ms,
        flow: Flow,
    },
    FlowActivated {
        at: Ms,
        flow: String,
        version: String,
    },
    FlowDeactivated {
        at: Ms,
        flow: String,
    },
    /// Every due time of the flow's schedule up to `due` has been handled.
    Fired {
        at: Ms,
        flow: String,
        due: Ms,
    },
    RunCreated {
        at: Ms,
        run: RunId,
        flow: String,
        version: String,
        key: String,
        partition: Option<String>,
        generation: u32,
        params: Json,
        trigger: Trigger,
    },
    RunStarted {
        at: Ms,
        run: RunId,
    },
    TaskReady {
        at: Ms,
        run: RunId,
        task: u16,
    },
    TaskAssigned {
        at: Ms,
        token: Token,
        agent: String,
    },
    AssignmentAbandoned {
        at: Ms,
        run: RunId,
        task: u16,
    },
    TaskRunning {
        at: Ms,
        run: RunId,
        task: u16,
    },
    /// The attempt whose result was accepted: a late success may come from a suspected attempt, which stays current
    /// until another is assigned.
    TaskSucceeded {
        at: Ms,
        token: Token,
        outputs: Vec<Data>,
    },
    /// `retry_at` is None when no attempts are left. `reason` is text for people, written only once
    /// [`Feature::FailureCause`] is enabled: left out, the fact has the bytes it had before that feature.
    TaskFailed {
        at: Ms,
        run: RunId,
        task: u16,
        cause: Cause,
        retry_at: Option<Ms>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// The lease and its margin ran out. The attempt may still deliver a success until a new one is assigned.
    AttemptSuspected {
        at: Ms,
        run: RunId,
        task: u16,
        retry_at: Option<Ms>,
    },
    TaskSkipped {
        at: Ms,
        run: RunId,
        task: u16,
        reason: SkipReason,
    },
    TaskCancelling {
        at: Ms,
        run: RunId,
        task: u16,
    },
    TaskCancelled {
        at: Ms,
        run: RunId,
        task: u16,
    },
    RunCancelling {
        at: Ms,
        run: RunId,
    },
    RunFinished {
        at: Ms,
        run: RunId,
        end: RunEnd,
    },
    FeatureEnabled {
        at: Ms,
        feature: Feature,
    },
    /// While `paused`, the flow's schedule creates no runs; nothing else about the flow changes. Written only once
    /// [`Feature::SchedulePause`] is enabled.
    SchedulePaused {
        at: Ms,
        flow: String,
        paused: bool,
    },
}

/// Every kind this binary understands.
pub const KINDS: [&str; 21] = [
    "limit_set",
    "flow_registered",
    "flow_activated",
    "flow_deactivated",
    "fired",
    "run_created",
    "run_started",
    "task_ready",
    "task_assigned",
    "assignment_abandoned",
    "task_running",
    "task_succeeded",
    "task_failed",
    "attempt_suspected",
    "task_skipped",
    "task_cancelling",
    "task_cancelled",
    "run_cancelling",
    "run_finished",
    "feature_enabled",
    "schedule_paused",
];

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// Written by a newer binary: the replica must stop rather than fold past it.
    #[error("unknown fact kind `{0}`")]
    UnknownKind(String),
    #[error("fact of kind `{kind}` is stored as `{stored}`")]
    KindMismatch { kind: &'static str, stored: String },
    #[error("fact cannot be encoded or decoded: {0}")]
    Json(#[from] serde_json::Error),
}

impl Fact {
    pub fn kind(&self) -> &'static str {
        let index = match self {
            Self::LimitSet { .. } => 0,
            Self::FlowRegistered { .. } => 1,
            Self::FlowActivated { .. } => 2,
            Self::FlowDeactivated { .. } => 3,
            Self::Fired { .. } => 4,
            Self::RunCreated { .. } => 5,
            Self::RunStarted { .. } => 6,
            Self::TaskReady { .. } => 7,
            Self::TaskAssigned { .. } => 8,
            Self::AssignmentAbandoned { .. } => 9,
            Self::TaskRunning { .. } => 10,
            Self::TaskSucceeded { .. } => 11,
            Self::TaskFailed { .. } => 12,
            Self::AttemptSuspected { .. } => 13,
            Self::TaskSkipped { .. } => 14,
            Self::TaskCancelling { .. } => 15,
            Self::TaskCancelled { .. } => 16,
            Self::RunCancelling { .. } => 17,
            Self::RunFinished { .. } => 18,
            Self::FeatureEnabled { .. } => 19,
            Self::SchedulePaused { .. } => 20,
        };
        KINDS[index]
    }

    pub fn at(&self) -> Ms {
        match self {
            Self::LimitSet { at, .. }
            | Self::FlowRegistered { at, .. }
            | Self::FlowActivated { at, .. }
            | Self::FlowDeactivated { at, .. }
            | Self::Fired { at, .. }
            | Self::RunCreated { at, .. }
            | Self::RunStarted { at, .. }
            | Self::TaskReady { at, .. }
            | Self::TaskAssigned { at, .. }
            | Self::AssignmentAbandoned { at, .. }
            | Self::TaskRunning { at, .. }
            | Self::TaskSucceeded { at, .. }
            | Self::TaskFailed { at, .. }
            | Self::AttemptSuspected { at, .. }
            | Self::TaskSkipped { at, .. }
            | Self::TaskCancelling { at, .. }
            | Self::TaskCancelled { at, .. }
            | Self::RunCancelling { at, .. }
            | Self::RunFinished { at, .. }
            | Self::FeatureEnabled { at, .. }
            | Self::SchedulePaused { at, .. } => *at,
        }
    }
}

/// The kind, stored next to the payload so a reader can refuse a kind before parsing it, and the payload.
pub fn encode(fact: &Fact) -> Result<(&'static str, Vec<u8>), CodecError> {
    Ok((fact.kind(), serde_json::to_vec(fact)?))
}

pub fn decode(kind: &str, bytes: &[u8]) -> Result<Fact, CodecError> {
    if !KINDS.contains(&kind) {
        return Err(CodecError::UnknownKind(kind.to_owned()));
    }
    let fact: Fact = serde_json::from_slice(bytes)?;
    if fact.kind() != kind {
        return Err(CodecError::KindMismatch { kind: fact.kind(), stored: kind.to_owned() });
    }
    Ok(fact)
}
