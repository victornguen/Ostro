//! Attempts: handing ready tasks to agents, the three-step start, leases, results, and what happens when an
//! attempt's deadline passes.

use std::collections::BTreeSet;
use std::ops::Bound;

use serde_json::Value as Json;

use super::{Effect, INFRA_ATTEMPTS, INLINE_MAX, Leader, MAX_FACTS, Outcome, SCHEMA_MAX, Work};
use crate::fact::{Cause, Data, Fact, Feature, Ref, Token, Value};
use crate::ir::{Flow, LONGEST_MS, OutputIr, Retry, Source, TaskIr};
use crate::model::{Ms, RunId};
use crate::state::{Place, Task, TaskState};

/// What a task is given for one of its inputs.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Given<'a> {
    Inline(&'a Json),
    Ref(&'a Ref),
}

/// A task's inputs by name, in the order it declares them. `returned` tells what the task at a position returned. An
/// agent is sent exactly this, with null for `None`: the run has no such parameter, or the other task did not return.
pub fn inputs<'a>(
    flow: &'a Flow,
    spec: &'a TaskIr,
    params: &'a Json,
    returned: impl Fn(u16) -> Option<&'a [Data]>,
) -> impl Iterator<Item = (&'a str, Option<Given<'a>>)> {
    spec.inputs.iter().map(move |input| {
        let given = match &input.from {
            Source::Param(name) => params.get(name).map(Given::Inline),
            Source::Constant(value) => Some(Given::Inline(value)),
            // Under `all_done` or `any_failed` an upstream may have ended without its output.
            Source::Output { task, name } => flow
                .position(task)
                .and_then(&returned)
                .and_then(|outputs| outputs.iter().find(|output| &output.name == name))
                .map(|output| Given::of(&output.value)),
        };
        (input.name.as_str(), given)
    })
}

impl<'a> Given<'a> {
    pub fn of(value: &'a Value) -> Self {
        match value {
            Value::Inline(json) => Self::Inline(json),
            Value::Ref(stored) => Self::Ref(stored),
        }
    }
}

impl Leader {
    /// Per pool, the longest waiting task first, to the least loaded connected agent with room that has the features
    /// the task needs, if it needs any. A task that no such agent can take is passed over before anything is looked at
    /// or reserved for it: what it waits for is an agent, and the tasks behind it may not need that.
    ///
    /// [`crate::state::State::block`] says which tasks do not fit, and reserves limits for them in this pass. Other
    /// tasks may pass them.
    // ponytail: walks every ready task of a pool while agents have room, and every agent of the pool per
    // assignment. Index blocked tasks by limit and agents by pool if queues or pools grow large. A pass that hands out
    // nothing, over 10,000 waiting tasks with 100 agents that have room, took a median of 0.53 ms where all wait for a
    // feature and 8.3 ms where all wait for a full limit (Apple M4 Pro, release build,
    // `a_pass_over_10000_waiting_tasks_is_quick` in `tests/features.rs`).
    pub(super) fn dispatch(&mut self) {
        let pools: Vec<String> = self.state.ready().keys().cloned().collect();
        let mut reserved = BTreeSet::new();
        for pool in pools {
            let mut from: Option<Place> = None;
            // Needs that no agent with room meets. A pass only fills agents, so none gets room for them later in it.
            let mut lacking = BTreeSet::new();
            while let Some(place) = self.next_ready(&pool, from) {
                from = Some(place);
                let (_, run, task) = place;
                let needs = self.needs(run, task);
                if lacking.contains(needs) {
                    continue;
                }
                let Some(agent) = self.pick_agent(&pool, needs) else {
                    if needs.is_empty() || self.pick_agent(&pool, &[]).is_none() {
                        break;
                    }
                    lacking.insert(needs);
                    continue;
                };
                if self.state.block(run, task, &mut reserved).is_none() {
                    if self.out.facts.len() >= MAX_FACTS {
                        self.more_to_assign = true;
                        return;
                    }
                    self.assign(run, task, agent);
                }
            }
        }
    }

    /// The first ready task of the pool after `from`.
    fn next_ready(&self, pool: &str, from: Option<Place>) -> Option<Place> {
        let queue = self.state.ready().get(pool)?;
        let after = from.map_or(Bound::Unbounded, Bound::Excluded);
        queue.range((after, Bound::Unbounded)).next().copied()
    }

    fn pick_agent(&self, pool: &str, needs: &[&str]) -> Option<String> {
        let load = |agent: &str| self.state.held_by().get(agent).map_or(0, BTreeSet::len);
        let open = self.agents.iter().filter(|(_, entry)| entry.connected && entry.pool == pool && entry.can(needs));
        let with_room = open
            .map(|(name, entry)| (load(name), name, entry.capacity))
            .filter(|(load, _, capacity)| u32::try_from(*load).is_ok_and(|load| load < *capacity));
        with_room.min().map(|(_, name, _)| name.clone())
    }

    fn assign(&mut self, run: RunId, task: u16, agent: String) {
        let Some(entry) = self.state.task(run, task) else { return };
        let token = Token { run, task, attempt: entry.attempts.saturating_add(1), nonce: self.nonce() };
        self.emit(Fact::TaskAssigned { at: self.now, token, agent: agent.clone() });
        self.send_assign(agent, token);
    }

    fn needs(&self, run: RunId, task: u16) -> &'static [&'static str] {
        self.state.flow_of(run).map_or(&[], |flow| flow.needs(task))
    }

    /// Whether the agent, by its latest `Up`, has what this task needs.
    fn can_run(&self, agent: &str, token: Token) -> bool {
        let needs = self.needs(token.run, token.task);
        needs.is_empty() || self.agents.get(agent).is_some_and(|entry| entry.can(needs))
    }

    /// Not to an agent that came back without the feature that the work needs: the assignment ends at its deadline.
    pub(super) fn send_assign(&mut self, agent: String, token: Token) {
        if !self.can_run(&agent, token) {
            return;
        }
        if let Some(work) = self.work(token) {
            self.effect(Effect::Assign { agent, token, work: Box::new(work) });
        }
    }

    fn work(&self, token: Token) -> Option<Work> {
        let run = self.state.run(token.run)?;
        let flow = self.state.flow_of(token.run)?;
        let spec = flow.task(token.task)?;
        let returned = |up: u16| self.state.task(token.run, up).map(|up| up.outputs.as_slice());
        let inputs = inputs(flow, spec, &run.params, returned).map(|(name, given)| {
            let value = given.map_or(Value::Inline(Json::Null), |given| match given {
                Given::Inline(json) => Value::Inline(json.clone()),
                Given::Ref(stored) => Value::Ref(stored.clone()),
            });
            Data { name: name.to_owned(), value }
        });
        Some(Work {
            namespace: flow.ir().namespace.clone(),
            flow: run.flow.clone(),
            version: run.version.clone(),
            image: flow.ir().image.clone(),
            task: spec.id.clone(),
            kind: spec.kind,
            entrypoint: spec.entrypoint.clone(),
            inputs: inputs.collect(),
            params: run.params.clone(),
            partition: run.partition.clone(),
            attempt: token.attempt,
            idempotency_key: format!("{}/{}/{}/{}", run.flow, run.key, run.generation, spec.id),
            lease_ms: spec.lease_ms,
            timeout_ms: spec.timeout_ms,
            outputs: spec.outputs.clone(),
            secrets: spec.secrets.clone(),
        })
    }

    /// The task's latest attempt is this one, it holds its slots, and on this agent.
    fn holds(&self, agent: &str, token: Token, states: &[TaskState]) -> bool {
        self.state.task(token.run, token.task).is_some_and(|entry| {
            entry.token == Some(token) && entry.agent.as_deref() == Some(agent) && states.contains(&entry.state)
        })
    }

    /// The feature is checked here again, against the agent's latest `Up`: the one that accepts may not be the one that
    /// was picked. That an effect does not go to a later stream of the agent is for the server to see to, and this does
    /// not rely on it.
    pub(super) fn accepted(&mut self, agent: String, token: Token) {
        if self.holds(&agent, token, &[TaskState::Assigned]) && self.can_run(&agent, token) {
            self.emit(Fact::TaskRunning { at: self.now, run: token.run, task: token.task });
            self.effect(Effect::Start { agent, token });
        } else {
            self.ask_start(agent, token);
        }
    }

    /// Start if running, abandon otherwise. An attempt recorded as running, say by a leader from before the features, is
    /// not started without the feature either; but it may run, so its slot is kept for its lease. An agent that runs it
    /// ignores the `Abandon`.
    pub(super) fn ask_start(&mut self, agent: String, token: Token) {
        if self.holds(&agent, token, &[TaskState::Running]) && self.can_run(&agent, token) {
            return self.effect(Effect::Start { agent, token });
        }
        // Its acceptance was lost, or it may not run this. The agent discards the attempt on `Abandon`, so the slot is
        // free at once.
        if self.holds(&agent, token, &[TaskState::Assigned]) {
            self.deadlines.remove(&(token.run, token.task));
            self.emit(Fact::AssignmentAbandoned { at: self.now, run: token.run, task: token.task });
        }
        self.effect(Effect::Abandon { agent, token });
    }

    pub(super) fn renew(&mut self, agent: String, token: Token, seq: u64) {
        if self.holds(&agent, token, &[TaskState::Running]) {
            self.set_lease(token.run, token.task, self.now);
            let lease_ms = self.lease_ms(token.run, token.task);
            self.effect(Effect::Renewed { agent, token, lease_ms, seq });
        } else {
            self.effect(Effect::Kill { agent, token });
        }
    }

    pub(super) fn result(&mut self, agent: String, token: Token, outcome: Outcome) {
        let (run, task) = (token.run, token.task);
        self.effect(Effect::Settled { agent: agent.clone(), token });
        let from_holder = |entry: &&Task| entry.token == Some(token) && entry.agent.as_deref() == Some(agent.as_str());
        let Some(entry) = self.state.task(run, task).filter(from_holder) else { return };
        let suspected = entry.suspected && matches!(entry.state, TaskState::RetryWait | TaskState::Ready);
        match (entry.state, outcome) {
            (TaskState::Cancelling, _) => self.emit(Fact::TaskCancelled { at: self.now, run, task }),
            (TaskState::Running, Outcome::Success { outputs }) => match self.unfit(run, task, &outputs) {
                Some((retry, reason)) => self.user_failure(run, task, retry, reason),
                None => self.emit(Fact::TaskSucceeded { at: self.now, token, outputs }),
            },
            // Before the feature, every failure is the task's own, recorded as the binaries before it record it.
            (TaskState::Running, Outcome::Failure { infra: true, reason, .. })
                if self.state.enabled(Feature::FailureCause) =>
            {
                self.infra_failure(run, task, reason);
            }
            (TaskState::Running, Outcome::Failure { retry, reason, .. }) => self.user_failure(run, task, retry, reason),
            // The retry is already scheduled, so a late failure changes nothing.
            (_, Outcome::Success { outputs }) if suspected && self.unfit(run, task, &outputs).is_none() => {
                self.emit(Fact::TaskSucceeded { at: self.now, token, outputs });
            }
            _ => return,
        }
        self.settled(run, task);
    }

    /// Why a success cannot be accepted, and whether the task may try again; `None` if it can. Its outputs must be
    /// exactly the declared ones, each of its declared kind: a task that answers otherwise would answer the same
    /// again. A value too large is refused as it was before outputs were checked, with a retry.
    fn unfit(&self, run: RunId, task: u16, outputs: &[Data]) -> Option<(bool, String)> {
        let declared = self.state.flow_of(run).and_then(|flow| flow.task(task)).map_or(&[][..], |spec| &spec.outputs);
        if let Some(reason) = undeclared(declared, outputs) {
            return Some((false, reason));
        }
        if too_large(outputs) {
            return Some((true, format!("an inline output is larger than {INLINE_MAX} bytes of JSON")));
        }
        outputs.iter().find_map(|output| match &output.value {
            Value::Ref(stored) if json_len(&stored.schema) > SCHEMA_MAX => Some((
                true,
                format!("the schema of output `{}` is larger than {SCHEMA_MAX} bytes of JSON", output.name),
            )),
            _ => None,
        })
    }

    fn user_failure(&mut self, run: RunId, task: u16, retry: bool, reason: String) {
        let Some(entry) = self.state.task(run, task) else { return };
        let Some(policy) = self.state.flow_of(run).and_then(|flow| flow.task(task)).map(|spec| &spec.retry) else {
            return;
        };
        let failures = entry.user_failures.saturating_add(1);
        let retry_at =
            (retry && failures < policy.max_attempts).then(|| self.now.saturating_add(delay(policy, failures)));
        let reason = self.reason(reason);
        self.emit(Fact::TaskFailed { at: self.now, run, task, cause: Cause::User, retry_at, reason });
    }

    /// The attempt's worker is gone, or its agent failed it for a reason that is not the task's: no code of it runs
    /// any more.
    pub(super) fn infra_failure(&mut self, run: RunId, task: u16, reason: String) {
        let retry_at = self.infra_retry(run, task);
        let reason = self.reason(reason);
        self.emit(Fact::TaskFailed { at: self.now, run, task, cause: Cause::Infra, retry_at, reason });
    }

    /// What a failure's fact may carry: nothing before the feature that lets every node read it.
    fn reason(&self, reason: String) -> Option<String> {
        Some(reason).filter(|reason| !reason.is_empty() && self.state.enabled(Feature::FailureCause))
    }

    fn infra_retry(&self, run: RunId, task: u16) -> Option<Ms> {
        let failures = self.state.task(run, task)?.infra_failures.saturating_add(1);
        (failures < INFRA_ATTEMPTS).then_some(self.now)
    }

    /// A timer of this task came due: a retry wait ended, or an attempt's deadline passed.
    pub(super) fn task_due(&mut self, run: RunId, task: u16) {
        let Some(entry) = self.state.task(run, task) else {
            self.deadlines.remove(&(run, task));
            return;
        };
        let (state, token, agent) = (entry.state, entry.token, entry.agent.clone());
        if state == TaskState::RetryWait {
            if entry.retry_at.is_some_and(|at| at <= self.now) {
                self.emit(Fact::TaskReady { at: self.now, run, task });
            }
            return;
        }
        if !state.holds() {
            self.deadlines.remove(&(run, task));
            return;
        }
        if self.deadlines.get(&(run, task)).is_none_or(|&at| at > self.now) {
            return;
        }
        self.deadlines.remove(&(run, task));
        match state {
            TaskState::Assigned => {
                self.emit(Fact::AssignmentAbandoned { at: self.now, run, task });
                if let (Some(agent), Some(token)) = (agent, token) {
                    self.effect(Effect::Abandon { agent, token });
                }
            }
            TaskState::Running => {
                let retry_at = self.infra_retry(run, task);
                self.emit(Fact::AttemptSuspected { at: self.now, run, task, retry_at });
            }
            // Killed and gone, or a cancelled assignment that was never started.
            _ => self.emit(Fact::TaskCancelled { at: self.now, run, task }),
        }
        self.settled(run, task);
    }
}

/// What makes the outputs other than the declared ones, if anything does.
fn undeclared(declared: &[OutputIr], outputs: &[Data]) -> Option<String> {
    let kind = |inline: bool| if inline { "inline" } else { "by reference" };
    let mut seen = BTreeSet::new();
    for output in outputs {
        let (name, inline) = (&output.name, matches!(output.value, Value::Inline(_)));
        match declared.iter().find(|declared| &declared.name == name) {
            None => return Some(format!("output `{name}` is not declared")),
            Some(declared) if declared.inline != inline => {
                return Some(format!(
                    "output `{name}` is declared {} but came {}",
                    kind(declared.inline),
                    kind(inline)
                ));
            }
            Some(_) if !seen.insert(name) => return Some(format!("output `{name}` came twice")),
            Some(_) => {}
        }
    }
    let missing = declared.iter().find(|declared| !seen.contains(&declared.name));
    missing.map(|missing| format!("declared output `{}` is missing", missing.name))
}

fn too_large(outputs: &[Data]) -> bool {
    outputs.iter().any(|output| match &output.value {
        Value::Inline(json) => json_len(json) > INLINE_MAX,
        Value::Ref(_) => false,
    })
}

/// Bytes of the value's JSON text; a value that cannot be written counts as too long.
fn json_len(json: &Json) -> usize {
    serde_json::to_vec(json).map_or(usize::MAX, |text| text.len())
}

/// Before the retry that follows `failures` failed attempts.
fn delay(policy: &Retry, failures: u32) -> Ms {
    let exponent = i32::try_from(failures.saturating_sub(1)).unwrap_or(i32::MAX);
    let delay = policy.delay_ms as f64 * policy.backoff.max(1.0).powi(exponent);
    (delay.min(policy.max_delay_ms as f64) as Ms).clamp(0, LONGEST_MS)
}
