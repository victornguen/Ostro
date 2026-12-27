//! Applying one fact. Every check comes before the first change, so a fact that cannot apply changes nothing.
//! Fold decides nothing: which task becomes ready, skipped or cancelled is always a fact of its own.

use super::{FlowEntry, FoldError, Limit, RECENT_KEYS_MS, Run, RunState, State, Task, TaskState};
use crate::fact::{Cause, Fact, Feature, SkipReason};
use crate::model::{Ms, RunId};

use TaskState::*;

impl State {
    pub fn fold(&mut self, fact: &Fact) -> Result<(), FoldError> {
        let fail = |reason: String| FoldError { kind: fact.kind(), at: fact.at(), reason };
        if fact.at() < self.time {
            return Err(fail(format!("it is older than the state's time {}", self.time)));
        }
        self.apply(fact).map_err(fail)?;
        self.time = fact.at();
        Ok(())
    }

    fn apply(&mut self, fact: &Fact) -> Result<(), String> {
        // What the times of attempts and cancellations are set to. Before their feature it is `None`, and writing it
        // changes nothing: every such field is `None` until then. A feature is never disabled.
        let time = self.enabled(Feature::AttemptTimes).then_some(fact.at());
        match fact {
            Fact::LimitSet { name, capacity, .. } => {
                self.limits.entry(name.clone()).or_insert(Limit { capacity: 0, held: 0 }).capacity = *capacity;
            }
            Fact::FlowRegistered { at, flow } => {
                let entry = self.flows.entry(flow.id().to_owned()).or_insert_with(|| FlowEntry {
                    versions: Default::default(),
                    current: None,
                    active: false,
                    paused: false,
                    cursor: *at,
                    keys: Default::default(),
                    queued: Default::default(),
                    running: Default::default(),
                });
                if entry.versions.contains_key(flow.version()) {
                    return Err(format!("version {} is already registered", flow.version()));
                }
                entry.versions.insert(flow.version().to_owned(), flow.clone());
            }
            Fact::FlowActivated { at, flow, version } => {
                let entry = self.flow_mut(flow)?;
                let next = entry.versions.get(version).ok_or_else(|| format!("version {version} is not registered"))?;
                // A schedule only covers time in which it was active: no runs for the time before.
                let previous = entry.current().filter(|_| entry.active).map(|current| &current.ir().schedule);
                if previous != Some(&next.ir().schedule) {
                    entry.cursor = *at;
                }
                entry.current = Some(version.clone());
                entry.active = true;
            }
            Fact::FlowDeactivated { flow, .. } => self.flow_mut(flow)?.active = false,
            Fact::SchedulePaused { at, flow, paused } => {
                let entry = self.flow_mut(flow)?;
                if entry.paused == *paused {
                    return Err(format!("the schedule of flow {flow} has paused = {paused} already"));
                }
                entry.paused = *paused;
                // As on activation: a schedule only covers time in which it ran, so nothing is made up for the pause.
                if !paused {
                    entry.cursor = *at;
                }
            }
            Fact::Fired { flow, due, .. } => {
                let entry = self.flow_mut(flow)?;
                if *due <= entry.cursor {
                    return Err(format!("the cursor is already at {}", entry.cursor));
                }
                entry.cursor = *due;
            }
            Fact::RunCreated { at, run, flow, version, key, partition, generation, params, trigger } => {
                if self.runs.contains_key(run) {
                    return Err(format!("run {run} exists"));
                }
                let entry = self.flow_mut(flow)?;
                if !entry.versions.contains_key(version) {
                    return Err(format!("version {version} is not registered"));
                }
                if let Some(other) = entry.keys.get(key) {
                    return Err(format!("key {key} belongs to run {other}"));
                }
                entry.keys.insert(key.clone(), *run);
                entry.queued.insert(*run);
                let row = Run {
                    flow: flow.clone(),
                    version: version.clone(),
                    key: key.clone(),
                    partition: partition.clone(),
                    generation: *generation,
                    params: params.clone(),
                    trigger: *trigger,
                    state: RunState::Queued,
                    created_at: *at,
                    started_at: None,
                    tasks: Vec::new(),
                    open: 0,
                    active: 0,
                    cancel_at: None,
                };
                self.runs.insert(*run, row);
            }
            Fact::RunStarted { at, run } => {
                let count = self.flow_of(*run).map(|flow| flow.tasks().len()).ok_or("its run or version is unknown")?;
                let open = u32::try_from(count).map_err(|_| "too many tasks")?;
                let flow = self.run_in(*run, &[RunState::Queued])?.flow.clone();
                if let Some(row) = self.runs.get_mut(run) {
                    row.state = RunState::Running;
                    row.started_at = Some(*at);
                    row.tasks = vec![Task::new(); count];
                    row.open = open;
                }
                if let Some(entry) = self.flows.get_mut(&flow) {
                    entry.queued.remove(run);
                    entry.running.insert(*run);
                }
            }
            Fact::TaskReady { at, run, task } => {
                self.run_in(*run, &[RunState::Running])?;
                self.task_in(*run, *task, &[Pending, RetryWait])?;
                self.set_task(*run, *task, |t| {
                    t.state = Ready;
                    t.ready_at = Some(*at);
                    t.retry_at = None;
                });
            }
            Fact::TaskAssigned { token, agent, .. } => {
                let current = self.task_in(token.run, token.task, &[Ready])?;
                if token.attempt != current.attempts.saturating_add(1) {
                    return Err(format!("attempt {} follows attempt {}", token.attempt, current.attempts));
                }
                self.set_task(token.run, token.task, |t| {
                    t.state = Assigned;
                    t.attempts = token.attempt;
                    t.token = Some(*token);
                    t.agent = Some(agent.clone());
                    t.suspected = false;
                    t.ready_at = None;
                    (t.assigned_at, t.started_at, t.ended_at) = (time, None, None);
                });
            }
            Fact::AssignmentAbandoned { at, run, task } => {
                self.task_in(*run, *task, &[Assigned])?;
                self.set_task(*run, *task, |t| {
                    t.state = Ready;
                    t.agent = None;
                    t.ready_at = Some(*at);
                    t.assigned_at = None;
                });
            }
            Fact::TaskRunning { run, task, .. } => {
                self.task_in(*run, *task, &[Assigned])?;
                self.set_task(*run, *task, |t| {
                    t.state = Running;
                    t.started_at = time;
                });
            }
            Fact::TaskSucceeded { token, outputs, .. } => {
                let (run, task) = (&token.run, &token.task);
                let current = self.task_in(*run, *task, &[Running, RetryWait, Ready])?;
                if current.state != Running && !current.suspected {
                    return Err("only a running or a suspected attempt can succeed".into());
                }
                if current.token != Some(*token) {
                    return Err(format!("{token:?} is not the latest attempt"));
                }
                self.set_task(*run, *task, |t| {
                    t.state = Succeeded;
                    t.agent = None;
                    t.ready_at = None;
                    t.retry_at = None;
                    t.outputs = outputs.clone();
                    t.ended_at = time;
                });
            }
            Fact::TaskFailed { run, task, cause, retry_at, reason, .. } => {
                self.task_in(*run, *task, &[Running])?;
                self.set_task(*run, *task, |t| {
                    match cause {
                        Cause::User => t.user_failures = t.user_failures.saturating_add(1),
                        Cause::Infra => t.infra_failures = t.infra_failures.saturating_add(1),
                    }
                    t.agent = None;
                    t.ended_at = time;
                    if reason.is_some() {
                        t.reason = reason.clone();
                    }
                    t.retry(*retry_at);
                });
            }
            Fact::AttemptSuspected { run, task, retry_at, .. } => {
                self.task_in(*run, *task, &[Running])?;
                self.set_task(*run, *task, |t| {
                    t.infra_failures = t.infra_failures.saturating_add(1);
                    t.suspected = true;
                    // Kept: only this agent may still deliver the suspected attempt's success.
                    t.retry(*retry_at);
                    t.ended_at = time;
                });
            }
            Fact::TaskSkipped { run, task, reason, .. } => {
                self.task_in(*run, *task, &[Pending])?;
                self.set_task(*run, *task, |t| {
                    t.state = match reason {
                        SkipReason::UpstreamFailed => UpstreamFailed,
                        SkipReason::NotTaken => NotTaken,
                    };
                    t.ended_at = time;
                });
            }
            Fact::TaskCancelling { run, task, .. } => {
                self.run_in(*run, &[RunState::Cancelling])?;
                self.task_in(*run, *task, &[Assigned, Running])?;
                self.set_task(*run, *task, |t| t.state = Cancelling);
            }
            Fact::TaskCancelled { run, task, .. } => {
                self.task_in(*run, *task, &[Pending, Ready, RetryWait, Cancelling])?;
                self.set_task(*run, *task, |t| {
                    t.state = Cancelled;
                    t.ended_at = time;
                    t.agent = None;
                    t.ready_at = None;
                    t.retry_at = None;
                });
            }
            Fact::RunCancelling { run, .. } => {
                let flow = self.run_in(*run, &[RunState::Queued, RunState::Running])?.flow.clone();
                if let Some(row) = self.runs.get_mut(run) {
                    row.state = RunState::Cancelling;
                    row.cancel_at = time;
                }
                // A queued run that is cancelled never starts.
                if let Some(entry) = self.flows.get_mut(&flow) {
                    entry.queued.remove(run);
                }
            }
            Fact::RunFinished { at, run, .. } => {
                let row = self.run_in(*run, &[RunState::Running, RunState::Cancelling])?;
                if row.open > 0 {
                    return Err(format!("{} of its tasks are not finished", row.open));
                }
                let (flow, key) = (row.flow.clone(), row.key.clone());
                self.runs.remove(run);
                if let Some(entry) = self.flows.get_mut(&flow) {
                    entry.queued.remove(run);
                    entry.running.remove(run);
                }
                // The key stays: the run may end before the store knows it, and a repeated trigger must find it.
                self.finished.insert((*at, flow, key));
                self.forget_keys(at.saturating_sub(RECENT_KEYS_MS));
            }
            Fact::FeatureEnabled { feature, .. } => {
                if !self.features.insert(*feature) {
                    return Err(format!("{} is enabled already", feature.name()));
                }
            }
        }
        Ok(())
    }

    fn flow_mut(&mut self, flow: &str) -> Result<&mut FlowEntry, String> {
        self.flows.get_mut(flow).ok_or_else(|| format!("flow {flow} is unknown"))
    }

    /// The run, in one of these states, of a flow that exists.
    fn run_in(&self, run: RunId, states: &[RunState]) -> Result<&Run, String> {
        let row = self.runs.get(&run).ok_or_else(|| format!("run {run} is unknown"))?;
        if !states.contains(&row.state) {
            return Err(format!("run {run} is {:?}", row.state));
        }
        if !self.flows.contains_key(&row.flow) {
            return Err(format!("flow {} is unknown", row.flow));
        }
        Ok(row)
    }

    /// Keys of runs that finished before `before`. Only finished runs' keys are here, so no active key goes.
    fn forget_keys(&mut self, before: Ms) {
        while let Some((at, flow, key)) = self.finished.first().cloned() {
            if at >= before {
                return;
            }
            self.finished.pop_first();
            if let Some(entry) = self.flows.get_mut(&flow)
                && entry.keys.get(&key).is_some_and(|run| !self.runs.contains_key(run))
            {
                entry.keys.remove(&key);
            }
        }
    }

    fn task_in(&self, run: RunId, task: u16, states: &[TaskState]) -> Result<&Task, String> {
        let current = self.task(run, task).ok_or_else(|| format!("task {task} of run {run} is unknown"))?;
        if !states.contains(&current.state) {
            return Err(format!("task {task} of run {run} is {:?}", current.state));
        }
        Ok(current)
    }
}

impl Task {
    fn new() -> Self {
        Self {
            state: Pending,
            attempts: 0,
            user_failures: 0,
            infra_failures: 0,
            token: None,
            agent: None,
            suspected: false,
            ready_at: None,
            retry_at: None,
            outputs: Vec::new(),
            reason: None,
            assigned_at: None,
            started_at: None,
            ended_at: None,
        }
    }

    /// The attempt is over without success: wait for the next one, or fail when none is left.
    fn retry(&mut self, retry_at: Option<Ms>) {
        self.retry_at = retry_at;
        self.state = if retry_at.is_some() { RetryWait } else { Failed };
    }
}
