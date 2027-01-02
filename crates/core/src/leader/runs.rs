//! Flows and runs: registering flows, creating runs by trigger or schedule, starting them within
//! `max_active_runs`, moving tasks on when their upstreams end, finishing and cancelling runs.

use jiff::Timestamp;
use serde_json::Value as Json;

use super::{Carry, Effect, Leader, Refusal, Reply, Timer};
use crate::fact::{Fact, Feature, RunEnd, SkipReason, Trigger};
use crate::ir::{CatchUp, Flow, Ir, Rule};
use crate::model::{Ms, RunId};
use crate::state::{RunState, TaskState};

/// `params` with the default of every declared parameter it does not name. A default may be null, and so may a
/// given value, which is kept.
fn with_defaults(ir: &Ir, mut params: Json) -> Json {
    if let Some(given) = params.as_object_mut() {
        for (name, default) in ir.declared() {
            if let Some(default) = default
                && !given.contains_key(name)
            {
                given.insert(name.clone(), default.clone());
            }
        }
    }
    params
}

/// The declared parameters without a default that `params` does not name. Null is a value: a parameter may take it.
fn missing(ir: &Ir, params: &Json) -> Vec<String> {
    let absent = |name: &String| params.get(name.as_str()).is_none();
    ir.declared().filter(|(name, default)| default.is_none() && absent(name)).map(|(name, _)| name.clone()).collect()
}

enum Verdict {
    Wait,
    Ready,
    Skip(SkipReason),
}

impl Leader {
    pub(super) fn put_flow(&mut self, flow: Flow) {
        let (id, version) = (flow.id().to_owned(), flow.version().to_owned());
        let entry = self.state.flows().get(&id);
        let known = entry.is_some_and(|entry| entry.versions.contains_key(&version));
        let current = entry.is_some_and(|entry| entry.active && entry.current.as_ref() == Some(&version));
        let secret = flow.tasks().iter().any(|task| !task.secrets.is_empty());
        if secret && !self.state.enabled(Feature::Secrets) {
            self.out.reply = Reply::Refused(Refusal::FeatureOff(Feature::Secrets));
            return;
        }
        if !known {
            self.emit(Fact::FlowRegistered { at: self.now, flow });
        }
        if !current {
            self.emit(Fact::FlowActivated { at: self.now, flow: id.clone(), version });
            self.start_queued(&id);
        }
    }

    pub(super) fn deactivate(&mut self, flow: String) {
        match self.state.flows().get(&flow) {
            None => self.out.reply = Reply::Refused(Refusal::Flow),
            Some(entry) if entry.active => self.emit(Fact::FlowDeactivated { at: self.now, flow }),
            Some(_) => {}
        }
    }

    pub(super) fn set_paused(&mut self, flow: String, paused: bool) {
        let feature = Feature::SchedulePause;
        match self.state.flows().get(&flow) {
            None => self.out.reply = Reply::Refused(Refusal::UnknownFlow),
            Some(_) if !self.state.enabled(feature) => self.out.reply = Reply::Refused(Refusal::FeatureOff(feature)),
            Some(entry) if entry.paused != paused => {
                self.emit(Fact::SchedulePaused { at: self.now, flow, paused });
            }
            Some(_) => {}
        }
    }

    pub(super) fn trigger(
        &mut self,
        flow: String,
        key: String,
        params: Json,
        existing: Option<RunId>,
        partition: Option<String>,
    ) {
        let Some(entry) = self.state.flows().get(&flow).filter(|entry| entry.active) else {
            self.out.reply = Reply::Refused(Refusal::Flow);
            return;
        };
        if is_scheduled_key(&key) {
            self.out.reply = Reply::Refused(Refusal::ReservedKey);
            return;
        }
        // A repeated trigger finds its run whatever it carries: only a run that would be created is checked.
        if let Some(run) = entry.keys.get(&key).copied().or(existing) {
            self.out.reply = Reply::Run(run);
            return;
        }
        let missing = entry.current().map(|current| missing(current.ir(), &params)).unwrap_or_default();
        self.out.reply = if !missing.is_empty() {
            Reply::Refused(Refusal::MissingParams(missing))
        } else if let Some(run) = self.create_run(&flow, key, partition, params, Trigger::Manual) {
            Reply::Run(run)
        } else {
            Reply::Refused(Refusal::IdsExhausted)
        };
    }

    fn create_run(
        &mut self,
        flow: &str,
        key: String,
        partition: Option<String>,
        params: Json,
        trigger: Trigger,
    ) -> Option<RunId> {
        let current = self.state.flows().get(flow)?.current()?;
        let version = current.version().to_owned();
        // Recorded with the run, so that what a task gets does not depend on who reads the flow later.
        let params = with_defaults(current.ir(), params);
        let run = self.issue()?;
        // As JSON text, which is what the fact holds.
        self.params_bytes += params.to_string().len();
        let flow = flow.to_owned();
        let at = self.now;
        self.emit(Fact::RunCreated {
            at,
            run,
            flow: flow.clone(),
            version,
            key,
            partition,
            generation: 1,
            params,
            trigger,
        });
        self.start_queued(&flow);
        Some(run)
    }

    pub(super) fn arm_schedule(&mut self, flow: &str) {
        let Some(entry) = self.state.flows().get(flow).filter(|entry| entry.schedule_runs()) else { return };
        let schedule = entry.current().and_then(|current| current.ir().schedule.as_ref());
        if let Some(due) = schedule.and_then(|schedule| schedule.after(entry.cursor)) {
            self.timers.insert((due, Timer::Flow(flow.to_owned())));
        }
    }

    /// Creates what the catch-up policy asks for, one run per call: a flow that is far behind catches up over
    /// several timers.
    pub(super) fn schedule_due(&mut self, flow: &str) {
        let Some(entry) = self.state.flows().get(flow).filter(|entry| entry.schedule_runs()) else { return };
        let Some(current) = entry.current().cloned() else { return };
        let Some(schedule) = &current.ir().schedule else { return };
        let Some(due) = schedule.after(entry.cursor) else { return };
        if due > self.now {
            self.timers.insert((due, Timer::Flow(flow.to_owned())));
            return;
        }
        let latest = schedule.at_or_before(self.now).map_or(due, |latest| latest.max(due));
        let (create, fired) = match current.ir().catch_up {
            // Due times before the window are skipped in one step; the timer then comes back for the rest.
            CatchUp::All { window_ms } => {
                match schedule.at_or_before(self.now.saturating_sub(window_ms).saturating_sub(1)) {
                    Some(skipped) if skipped >= due => (None, skipped),
                    _ => (Some(due), due),
                }
            }
            CatchUp::Latest => (Some(latest), latest),
            // On time is the only due time not yet handled; anything older was missed and is dropped.
            CatchUp::None => ((latest == due).then_some(due), latest),
        };
        if let Some(at) = create {
            let key = scheduled_key(at);
            if !entry.keys.contains_key(&key) {
                let params = Json::Object(Default::default());
                // Without an id the cursor stays: the due time is handled by the next leader.
                if self.create_run(flow, key.clone(), Some(key), params, Trigger::Schedule).is_none() {
                    return;
                }
            }
        }
        self.emit(Fact::Fired { at: self.now, flow: flow.to_owned(), due: fired });
    }

    /// Starts queued runs, oldest first, while the flow is below `max_active_runs`.
    pub(super) fn start_queued(&mut self, flow: &str) {
        while self.out.fault.is_none() {
            let Some(entry) = self.state.flows().get(flow) else { return };
            let Some(max) = entry.current().map(|current| current.ir().max_active_runs) else { return };
            if entry.running.len() >= max as usize {
                return;
            }
            let Some(&run) = entry.queued.first() else { return };
            if !self.room() {
                return self.carry.push_back(Carry::Start(flow.to_owned()));
            }
            self.emit(Fact::RunStarted { at: self.now, run });
            let roots = self.state.flow_of(run).map(|flow| flow.roots().to_vec()).unwrap_or_default();
            for task in roots {
                self.emit(Fact::TaskReady { at: self.now, run, task });
            }
            self.finish_if_done(run);
        }
    }

    /// Call after a task's state changed: if it ended, its direct successors are looked at, and the run may end.
    pub(super) fn settled(&mut self, run: RunId, task: u16) {
        let Some(flow) = self.state.flow_of(run).cloned() else { return };
        let running = self.state.run(run).is_some_and(|row| row.state == RunState::Running);
        if !running || !self.state.task(run, task).is_some_and(|entry| entry.state.is_final()) {
            return self.finish_if_done(run);
        }
        let mut look = flow.downstream(task).to_vec();
        while let Some(next) = look.pop() {
            if !self.state.task(run, next).is_some_and(|entry| entry.state == TaskState::Pending) {
                continue;
            }
            match self.verdict(&flow, run, next) {
                Verdict::Wait => {}
                Verdict::Ready => self.emit(Fact::TaskReady { at: self.now, run, task: next }),
                Verdict::Skip(reason) => {
                    self.emit(Fact::TaskSkipped { at: self.now, run, task: next, reason });
                    look.extend_from_slice(flow.downstream(next));
                }
            }
        }
        self.finish_if_done(run);
    }

    fn verdict(&self, flow: &Flow, run: RunId, task: u16) -> Verdict {
        use TaskState::*;
        let states: Vec<TaskState> =
            flow.upstream(task).iter().filter_map(|&up| self.state.task(run, up)).map(|entry| entry.state).collect();
        let all_final = states.iter().all(|state| state.is_final());
        let any = |wanted: &[TaskState]| states.iter().any(|state| wanted.contains(state));
        match flow.task(task).map(|t| t.rule).unwrap_or_default() {
            // A failure decides at once; not-taken only once every upstream has ended, so the order in which
            // upstreams end cannot change the outcome.
            Rule::AllSuccess if any(&[Failed, UpstreamFailed, Cancelled]) => Verdict::Skip(SkipReason::UpstreamFailed),
            Rule::AllSuccess if states.iter().all(|&state| state == Succeeded) => Verdict::Ready,
            Rule::AllSuccess if all_final => Verdict::Skip(SkipReason::NotTaken),
            Rule::AllDone if all_final => Verdict::Ready,
            Rule::AnyFailed if all_final && any(&[Failed, UpstreamFailed]) => Verdict::Ready,
            Rule::AnyFailed if all_final => Verdict::Skip(SkipReason::NotTaken),
            _ => Verdict::Wait,
        }
    }

    fn finish_if_done(&mut self, run: RunId) {
        let Some(row) = self.state.run(run) else { return };
        if row.open > 0 || row.state == RunState::Queued {
            return;
        }
        let failed = row.tasks.iter().any(|t| matches!(t.state, TaskState::Failed | TaskState::UpstreamFailed));
        let end = match row.state {
            RunState::Cancelling => RunEnd::Cancelled,
            _ if failed => RunEnd::Failed,
            _ => RunEnd::Succeeded,
        };
        let (flow, row) = (row.flow.clone(), row.clone());
        self.emit(Fact::RunFinished { at: self.now, run, end });
        self.out.ended.push((run, row));
        self.start_queued(&flow);
    }

    pub(super) fn cancel(&mut self, run: RunId) {
        let Some(row) = self.state.run(run) else {
            self.out.reply = Reply::Refused(Refusal::UnknownRun);
            return;
        };
        if row.state == RunState::Cancelling {
            return;
        }
        let tasks: Vec<_> = row.tasks.iter().map(|t| (t.state, t.token, t.agent.clone())).collect();
        self.emit(Fact::RunCancelling { at: self.now, run });
        for ((state, token, agent), task) in tasks.into_iter().zip(0u16..) {
            match state {
                TaskState::Pending | TaskState::Ready | TaskState::RetryWait => {
                    self.emit(Fact::TaskCancelled { at: self.now, run, task });
                }
                TaskState::Assigned | TaskState::Running => {
                    self.emit(Fact::TaskCancelling { at: self.now, run, task });
                    if let (Some(agent), Some(token)) = (agent, token) {
                        self.effect(Effect::Kill { agent, token });
                    }
                }
                _ => {}
            }
        }
        self.finish_if_done(run);
    }
}

/// The key and partition of a scheduled run: its due time in RFC 3339, UTC.
pub fn scheduled_key(at: Ms) -> String {
    Timestamp::from_millisecond(at).map_or_else(|_| at.to_string(), |at| at.to_string())
}

/// Whether `key` is text that [`scheduled_key`] makes. The schedule looks for its key only among the keys in memory, and
/// a run's key leaves memory after the run ends, so a client's run with such a key would make the schedule create a
/// second run with it, which the journal refuses for good. Such keys are the schedule's.
pub fn is_scheduled_key(key: &str) -> bool {
    key.parse::<Timestamp>().is_ok_and(|at| scheduled_key(at.as_millisecond()) == key)
}
