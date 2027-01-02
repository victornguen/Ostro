//! The simulator's own account of the journal and of what really ran. It applies every committed fact by the
//! lifecycle rules of tasks, written here and not taken from the core, so a fold that is wrong in the leader and
//! the replicas alike still shows. The checks compare that account with the replicas' state and with what the
//! simulated processes really did.

use std::collections::{BTreeMap, BTreeSet};

use ostro_core::fact::{Cause, Data, Fact, Feature, SkipReason, Token, Trigger, Value};
use ostro_core::ir::{Flow, Source, TaskIr};
use ostro_core::leader::{AgentInfo, Leader, Outcome};
use ostro_core::state::{Place, State, TaskState};
use serde_json::Value as Json;

use super::{World, flows};
use crate::db::{Ms, RunId};

use TaskState::*;

/// Infra failures a task may have before it fails for good, by the design and not taken from the core.
const INFRA_BUDGET: u32 = 3;

#[derive(Default)]
pub struct Model {
    versions: BTreeMap<(String, String), Flow>,
    runs: BTreeMap<RunId, RunModel>,
    capacity: BTreeMap<String, u32>,
    assignments: BTreeMap<Token, Assignment>,
    time: Ms,
    /// What user code itself returned, by attempt: not there for an attempt that was killed or self-killed.
    pub own: BTreeMap<Token, Outcome>,
    /// What each agent reported for an attempt: its own outcome, or a failure after a kill.
    pub reported: BTreeMap<Token, Outcome>,
    /// Attempts an agent held when its machine was replaced: the core may fail them as lost with it.
    pub replaced: BTreeSet<Token>,
    /// The result the journal took for an attempt: true for a success, false for a failure in user code.
    journaled: BTreeMap<Token, bool>,
    /// Attempts that ran user code.
    pub started: BTreeSet<Token>,
    cancelled: BTreeSet<RunId>,
    /// Started attempts the journal gave up on as lost: an infra failure or a suspicion.
    given_up: BTreeSet<Token>,
    /// The plan's only fault is an outage running tasks survive, so any such loss breaks invariant 10 at once.
    pub survivable: bool,
    suspected_tokens: BTreeSet<Token>,
    accepted: BTreeSet<Token>,
    pub finished_runs: usize,
    /// Those of them whose flow has tasks.
    pub finished_with_tasks: usize,
    pub abandoned: usize,
    pub suspected: usize,
    pub late_accepted: usize,
    /// Attempts the journal gave up on as lost although they had run user code.
    pub lost: usize,
    /// The journal position of the fact that enabled recording a failure's cause and reason.
    pub enabled_at: Option<usize>,
    /// The state keeps the times of attempts from here on.
    pub timed: bool,
    /// Failures an agent reported as not the task's that the journal charged to the platform's budget.
    pub infra_reported: usize,
    /// Schedules can be paused from here on.
    pausable: bool,
    /// Flows whose schedule is paused, and when each flow's was last resumed.
    paused: BTreeSet<String>,
    resumed: BTreeMap<String, Ms>,
    pub pauses: usize,
    pub after_resume: usize,
}

struct RunModel {
    flow: String,
    version: String,
    params: Json,
    tasks: Vec<TaskModel>,
    cancel_at: Option<Ms>,
}

#[derive(Clone)]
struct TaskModel {
    state: TaskState,
    token: Option<Token>,
    suspected: bool,
    /// The outputs of its accepted success.
    outputs: Option<Vec<Data>>,
    /// Failures in user code and failures of the infrastructure so far.
    user: u32,
    infra: u32,
    times: Times,
}

/// When the latest attempt was assigned, started and ended, as far as the journal says since the times are kept.
#[derive(Clone, Copy, Default, PartialEq)]
struct Times {
    assigned: Option<Ms>,
    started: Option<Ms>,
    ended: Option<Ms>,
}

struct Assignment {
    /// The version its run is pinned to.
    flow: Flow,
    /// The journal position of `TaskAssigned`: a later assignment has a larger one.
    seq: usize,
    /// Per limit the task uses: its weight and the capacity in force when it was assigned.
    uses: Vec<(String, u32, u32)>,
    /// What the attempt must be given, from the journal's accepted outputs, the run's params and constants.
    inputs: Vec<Data>,
    running: bool,
}

/// The outputs are exactly the declared ones, each of its declared kind.
fn declared(task: &TaskIr, outputs: &[Data]) -> bool {
    let mut want: Vec<(&str, bool)> = task.outputs.iter().map(|output| (output.name.as_str(), output.inline)).collect();
    let mut got: Vec<(&str, bool)> =
        outputs.iter().map(|output| (output.name.as_str(), matches!(output.value, Value::Inline(_)))).collect();
    want.sort_unstable();
    got.sort_unstable();
    want == got
}

/// Holds limit slots: the attempt may be alive on a worker.
fn holding(state: TaskState) -> bool {
    matches!(state, Assigned | Running | Cancelling)
}

fn final_state(state: TaskState) -> bool {
    matches!(state, Succeeded | Failed | NotTaken | UpstreamFailed | Cancelled)
}

impl Model {
    /// What an assigned attempt runs.
    pub fn spec(&self, token: Token) -> &TaskIr {
        let assignment =
            self.assignments.get(&token).expect("invariant 2: an agent has an assignment the journal lacks");
        assignment.flow.task(token.task).expect("a token names a task of its run")
    }

    /// `TaskRunning` of this attempt is in the journal.
    pub fn committed_running(&self, token: Token) -> bool {
        self.assignments.get(&token).is_some_and(|assignment| assignment.running)
    }

    /// The inputs an assignment must carry.
    pub fn inputs(&self, token: Token) -> &[Data] {
        self.assignments.get(&token).map_or(&[], |assignment| &assignment.inputs)
    }

    pub fn late_rejected(&self) -> usize {
        let succeeded = |token: &&Token| matches!(self.own.get(token), Some(Outcome::Success { .. }));
        let late = self.suspected_tokens.iter().filter(succeeded);
        late.filter(|token| !self.accepted.contains(token)).count()
    }

    /// Started attempts of runs never cancelled that the core gave up on as lost, even if their success came late,
    /// or whose own result the journal does not hold: killed by the core or by their agent. `running` are those whose
    /// code still runs.
    pub fn cut_short(&self, running: &BTreeSet<Token>) -> Vec<Token> {
        let started = self.started.iter().filter(|token| !self.cancelled.contains(&token.run));
        let ended = |token: &Token| !running.contains(token);
        let unfinished = |token: &Token| !self.own.contains_key(token) || !self.journaled.contains_key(token);
        let cut = |token: &&Token| self.given_up.contains(token) || (ended(token) && unfinished(token));
        started.filter(cut).copied().collect()
    }

    /// Unfinished runs and their tasks' states, for a failure message.
    pub fn unfinished(&self) -> Vec<String> {
        let runs = self.runs.iter().take(3);
        runs.map(|(id, run)| format!("{id}: {:?}", run.tasks.iter().map(|t| t.state).collect::<Vec<_>>())).collect()
    }

    pub fn apply(&mut self, seq: usize, fact: &Fact) {
        assert!(
            fact.at() >= self.time,
            "invariant 11: {} at {} follows a fact at {}",
            fact.kind(),
            fact.at(),
            self.time
        );
        self.time = fact.at();
        match fact {
            Fact::LimitSet { name, capacity, .. } => drop(self.capacity.insert(name.clone(), *capacity)),
            Fact::FlowRegistered { flow, .. } => {
                let key = (flow.id().to_owned(), flow.version().to_owned());
                assert!(self.versions.insert(key, flow.clone()).is_none(), "invariant 4: a version came twice");
            }
            Fact::FlowActivated { .. } | Fact::FlowDeactivated { .. } => {}
            Fact::Fired { flow, due, .. } => self.check_schedule(flow, *due),
            Fact::SchedulePaused { flow, paused, .. } => {
                assert!(self.pausable, "a schedule was paused or resumed before its feature");
                assert!(
                    self.versions.keys().any(|(known, _)| known == flow),
                    "invariant 4: an unknown flow was paused"
                );
                let changed = if *paused { self.paused.insert(flow.clone()) } else { self.paused.remove(flow) };
                assert!(changed, "invariant 4: flow {flow} had paused = {paused} already");
                if *paused {
                    self.pauses += 1;
                } else {
                    self.resumed.insert(flow.clone(), self.time);
                }
            }
            Fact::RunCreated { run, flow, version, params, key, trigger, .. } => {
                if *trigger == Trigger::Schedule {
                    let due = key.parse::<jiff::Timestamp>().expect("a scheduled run's key is its due time");
                    self.check_schedule(flow, due.as_millisecond());
                    self.after_resume += usize::from(self.resumed.contains_key(flow));
                }
                let pinned = self.versions.get(&(flow.clone(), version.clone())).expect("invariant 4: unknown version");
                for (name, default) in pinned.ir().declared() {
                    assert!(default.is_none() || params.get(name).is_some(), "run {run} lacks the default of {name}");
                }
                let row = RunModel {
                    flow: flow.clone(),
                    version: version.clone(),
                    params: params.clone(),
                    tasks: Vec::new(),
                    cancel_at: None,
                };
                assert!(self.runs.insert(*run, row).is_none(), "invariant 4: run {run} was created twice");
            }
            Fact::RunStarted { run, .. } => {
                let row = self.runs.get_mut(run).expect("invariant 4: an unknown run started");
                let count = self.versions[&(row.flow.clone(), row.version.clone())].tasks().len();
                let fresh = TaskModel {
                    state: Pending,
                    token: None,
                    suspected: false,
                    outputs: None,
                    user: 0,
                    infra: 0,
                    times: Times::default(),
                };
                row.tasks = vec![fresh; count];
            }
            Fact::TaskReady { run, task, .. } => self.step(fact, *run, *task, &[Pending, RetryWait], Ready),
            Fact::TaskAssigned { token, .. } => {
                self.step(fact, token.run, token.task, &[Ready], Assigned);
                let uses = self.room(*token);
                let run = &self.runs[&token.run];
                let flow = self.versions[&(run.flow.clone(), run.version.clone())].clone();
                let inputs = self.expected_inputs(token.run, &flow, token.task);
                self.assignments.insert(*token, Assignment { flow, seq, uses, inputs, running: false });
                let entry = self.task_mut(token.run, token.task);
                entry.token = Some(*token);
                entry.suspected = false;
            }
            Fact::AssignmentAbandoned { run, task, .. } => {
                self.step(fact, *run, *task, &[Assigned], Ready);
                self.abandoned += 1;
            }
            Fact::TaskRunning { run, task, .. } => {
                self.step(fact, *run, *task, &[Assigned], Running);
                let token = self.task_mut(*run, *task).token.expect("an assigned task has a token");
                self.assignments.get_mut(&token).expect("assigned").running = true;
            }
            Fact::TaskSucceeded { token, outputs, .. } => {
                let (run, task, token) = (&token.run, &token.task, *token);
                let entry = self.task_mut(*run, *task).clone();
                let late = entry.suspected && matches!(entry.state, Ready | RetryWait);
                assert!(entry.state == Running || late, "invariant 7: a task in {:?} succeeded", entry.state);
                assert!(entry.token == Some(token), "invariant 7: {token:?} succeeded, not the latest attempt");
                let own = match self.own.get(&token) {
                    Some(Outcome::Success { outputs }) => Some(outputs),
                    _ => None,
                };
                assert!(own == Some(outputs), "invariant 7: success of {token:?} is not what it produced");
                assert!(
                    declared(self.spec(token), outputs),
                    "a success of {token:?} with other outputs than declared was accepted"
                );
                self.enter(*run, *task, Succeeded);
                let entry = self.task_mut(*run, *task);
                entry.outputs = Some(outputs.clone());
                self.accepted.insert(token);
                self.journaled.insert(token, true);
                self.late_accepted += usize::from(late);
            }
            Fact::TaskFailed { run, task, cause, retry_at, reason, .. } => {
                let token = self.task_mut(*run, *task).token.expect("a running task has a token");
                self.check_cause(token, *cause, reason.as_deref());
                self.step(fact, *run, *task, &[Running], if retry_at.is_some() { RetryWait } else { Failed });
                let max_attempts = self.spec(token).retry.max_attempts;
                let reported = self.reported.get(&token).cloned();
                let fits =
                    matches!(&reported, Some(Outcome::Success { outputs }) if declared(self.spec(token), outputs));
                let entry = self.task_mut(*run, *task);
                let retry = match cause {
                    Cause::User => {
                        entry.user += 1;
                        // A success fails in user code when its outputs are not the declared ones, which a retry would
                        // answer alike, or when they are too large, which may be retried.
                        let asked = match reported {
                            Some(Outcome::Failure { retry, .. }) => retry,
                            Some(Outcome::Success { .. }) => fits,
                            None => panic!("invariant 7: {token:?} failed in user code without reporting a result"),
                        };
                        asked && entry.user < max_attempts
                    }
                    Cause::Infra => {
                        entry.infra += 1;
                        entry.infra < INFRA_BUDGET
                    }
                };
                let (user, infra) = (entry.user, entry.infra);
                assert_eq!(
                    retry_at.is_some(),
                    retry,
                    "invariant 4: {cause:?} failure of {token:?} after {user} user and {infra} infra failures, {max_attempts} attempts allowed"
                );
                if *cause == Cause::User {
                    self.journaled.insert(token, false);
                }
                if *cause == Cause::Infra && self.started.contains(&token) {
                    self.give_up(token);
                }
            }
            Fact::AttemptSuspected { run, task, retry_at, .. } => {
                self.step(fact, *run, *task, &[Running], if retry_at.is_some() { RetryWait } else { Failed });
                let entry = self.task_mut(*run, *task);
                entry.suspected = true;
                entry.infra += 1;
                let infra = entry.infra;
                let token = entry.token.expect("a running task has a token");
                assert_eq!(
                    retry_at.is_some(),
                    infra < INFRA_BUDGET,
                    "invariant 4: suspicion of {token:?} after {infra} infra failures"
                );
                self.suspected_tokens.insert(token);
                self.suspected += 1;
                if self.started.contains(&token) {
                    self.give_up(token);
                }
            }
            Fact::TaskSkipped { run, task, reason, .. } => {
                let to = match reason {
                    SkipReason::UpstreamFailed => UpstreamFailed,
                    SkipReason::NotTaken => NotTaken,
                };
                self.step(fact, *run, *task, &[Pending], to);
            }
            Fact::TaskCancelling { run, task, .. } => self.step(fact, *run, *task, &[Assigned, Running], Cancelling),
            Fact::TaskCancelled { run, task, .. } => {
                self.step(fact, *run, *task, &[Pending, Ready, RetryWait, Cancelling], Cancelled);
            }
            Fact::RunCancelling { run, .. } => {
                let row = self.runs.get_mut(run).expect("invariant 4: unknown run");
                row.cancel_at = self.timed.then_some(self.time);
                self.cancelled.insert(*run);
            }
            Fact::RunFinished { run, .. } => {
                let row = self.runs.remove(run).expect("invariant 4: an unknown run finished");
                assert!(row.tasks.iter().all(|t| final_state(t.state)), "invariant 4: run {run} finished too early");
                self.finished_runs += 1;
                self.finished_with_tasks += usize::from(!row.tasks.is_empty());
            }
            Fact::FeatureEnabled { feature: Feature::AttemptTimes, .. } => {
                assert!(!self.timed, "invariant 4: a feature was enabled twice");
                self.timed = true;
            }
            Fact::FeatureEnabled { feature: Feature::SchedulePause, .. } => {
                assert!(!self.pausable, "invariant 4: a feature was enabled twice");
                self.pausable = true;
            }
            Fact::FeatureEnabled { feature: Feature::FailureCause, .. } => {
                assert!(self.enabled_at.is_none(), "invariant 4: a feature was enabled twice");
                self.enabled_at = Some(seq);
            }
            Fact::FeatureEnabled { feature: Feature::Secrets, .. } => unreachable!("no flow here declares secrets"),
        }
    }

    /// The schedule may handle this due time: the flow is not paused, and the time is not one that a pause covered.
    fn check_schedule(&self, flow: &str, due: Ms) {
        assert!(!self.paused.contains(flow), "a schedule went on while it was paused: flow {flow}, due {due}");
        let resumed = self.resumed.get(flow).copied().unwrap_or(Ms::MIN);
        assert!(due > resumed, "a schedule made up for its pause: flow {flow}, due {due}, resumed {resumed}");
    }

    /// Before the feature that records it is enabled, a failure is written as binaries without it write it, with
    /// no reason and, when its agent reported it, as the task's own, so that those binaries can follow the journal.
    /// After, an agent's word on whose failure it is decides the budget, and its reason is kept as it was sent. A
    /// failure its agent did not report (lost with the agent, or a success too large to keep) has the core's own cause.
    fn check_cause(&mut self, token: Token, cause: Cause, reason: Option<&str>) {
        if self.enabled_at.is_none() {
            assert!(reason.is_none(), "invariant 4: {token:?} failed with a reason before its feature");
            let reported = matches!(self.reported.get(&token), Some(Outcome::Failure { .. }));
            if reported && !self.replaced.contains(&token) {
                assert!(
                    cause == Cause::User,
                    "invariant 4: {token:?} failed for its agent before its feature, not as before"
                );
            }
            return;
        }
        let Some(Outcome::Failure { infra, reason: said, .. }) = self.reported.get(&token) else { return };
        let said = Some(said.as_str()).filter(|said| !said.is_empty());
        if *infra {
            assert!(cause == Cause::Infra, "invariant 4: {token:?} failed for its agent, and its task paid for it");
        }
        // Lost with its agent before the report arrived: no reason.
        if cause == Cause::User || reason.is_some() {
            assert_eq!(reason, said, "invariant 4: the reason of {token:?} is not what its agent sent");
        }
        // Made from the agent's report: its budget is the one the agent named.
        if reason.is_some() {
            assert_eq!(cause == Cause::Infra, *infra, "invariant 4: the cause of {token:?} is not what its agent said");
            self.infra_reported += usize::from(*infra);
        }
    }

    /// What the core must hand an attempt, by the flow's inputs: an upstream output only once the journal accepted
    /// it, as null otherwise.
    fn expected_inputs(&self, run: RunId, flow: &Flow, task: u16) -> Vec<Data> {
        let row = &self.runs[&run];
        let spec = flow.task(task).expect("invariant 4: a task outside its version was assigned");
        let value = |from: &Source| match from {
            Source::Param(name) => Value::Inline(row.params.get(name).cloned().unwrap_or(Json::Null)),
            Source::Constant(value) => Value::Inline(value.clone()),
            Source::Output { task, name } => flow
                .position(task)
                .and_then(|up| row.tasks.get(usize::from(up)))
                .and_then(|up| up.outputs.as_ref())
                .and_then(|outputs| outputs.iter().find(|output| &output.name == name))
                .map_or(Value::Inline(Json::Null), |output| output.value.clone()),
        };
        spec.inputs.iter().map(|input| Data { name: input.name.clone(), value: value(&input.from) }).collect()
    }

    fn give_up(&mut self, token: Token) {
        assert!(!self.survivable, "invariant 10: {token:?} ran and was given up as lost in a survivable outage");
        self.lost += 1;
        self.given_up.insert(token);
    }

    fn task_mut(&mut self, run: RunId, task: u16) -> &mut TaskModel {
        let row = self.runs.get_mut(&run).expect("invariant 4: a fact names an unknown run");
        row.tasks.get_mut(usize::from(task)).expect("invariant 4: a fact names an unknown task")
    }

    fn step(&mut self, fact: &Fact, run: RunId, task: u16, from: &[TaskState], to: TaskState) {
        let entry = self.task_mut(run, task);
        assert!(
            from.contains(&entry.state),
            "invariant 4: {} for task {task} of run {run} in {:?}",
            fact.kind(),
            entry.state
        );
        self.enter(run, task, to);
    }

    /// Moves a task to a state. While times are kept, the move itself says which one it sets: an attempt ends when its
    /// task gets a final state or waits for a retry, and a task that is only being killed has not ended.
    fn enter(&mut self, run: RunId, task: u16, to: TaskState) {
        let (timed, now) = (self.timed, Some(self.time));
        let entry = self.task_mut(run, task);
        let from = std::mem::replace(&mut entry.state, to);
        if !timed {
            return;
        }
        match to {
            Assigned => entry.times = Times { assigned: now, ..Times::default() },
            Ready if from == Assigned => entry.times.assigned = None,
            Running => entry.times.started = now,
            _ if to == RetryWait || final_state(to) => entry.times.ended = now,
            _ => {}
        }
    }

    /// The journal's own view of invariant 9: when a task is assigned, every limit it uses has room for it,
    /// counting each task that holds its slots by the lifecycle above.
    fn room(&self, token: Token) -> Vec<(String, u32, u32)> {
        let run = &self.runs[&token.run];
        let flow = &self.versions[&(run.flow.clone(), run.version.clone())];
        let spec = flow.task(token.task).expect("invariant 4: a task outside its version was assigned");
        let mut uses = Vec::new();
        for limit in &spec.limits {
            let capacity = *self.capacity.get(&limit.name).expect("invariant 9: a task was assigned an unknown limit");
            let mut held = 0;
            for (&id, run) in &self.runs {
                let flow = &self.versions[&(run.flow.clone(), run.version.clone())];
                for (position, entry) in (0u16..).zip(&run.tasks) {
                    if holding(entry.state) && (id, position) != (token.run, token.task) {
                        let used = flow.task(position).into_iter().flat_map(|t| &t.limits);
                        held += used.filter(|other| other.name == limit.name).map(|other| other.weight).sum::<u32>();
                    }
                }
            }
            assert!(
                held + limit.weight <= capacity,
                "invariant 9: {} holds {held} of {capacity}, {token:?} needs {}",
                limit.name,
                limit.weight
            );
            uses.push((limit.name.clone(), limit.weight, capacity));
        }
        uses
    }

    /// The replicas' state agrees with this account on every unfinished run, on the state and times of each task, and
    /// on which flows are paused.
    pub fn compare(&self, state: &State) {
        let paused = state.flows().iter().filter(|(_, entry)| entry.paused).map(|(flow, _)| flow);
        assert!(paused.eq(&self.paused), "invariant 4: other flows are paused in the state than in the journal");
        let live: Vec<RunId> = state.runs().keys().copied().collect();
        let mine: Vec<RunId> = self.runs.keys().copied().collect();
        assert_eq!(live, mine, "invariant 4: the folded state has other runs than the journal");
        for (id, run) in state.runs() {
            let theirs = run.tasks.iter().map(|task| (task.state, task.token));
            let ours = self.runs[id].tasks.iter().map(|task| (task.state, task.token));
            assert!(theirs.eq(ours), "invariant 4: run {id} folded differs from the journal");
            let theirs = run.tasks.iter().map(|task| Times {
                assigned: task.assigned_at,
                started: task.started_at,
                ended: task.ended_at,
            });
            let ours = self.runs[id].tasks.iter().map(|task| task.times);
            assert!(theirs.eq(ours), "invariant 4: the times of run {id}'s tasks differ from the journal");
            assert_eq!(run.cancel_at, self.runs[id].cancel_at, "invariant 4: run {id} was cancelled at another time");
        }
    }
}

/// After every decision the leader asks to be woken no later than the next time a schedule that runs is due: nobody
/// else would notice a schedule that was never armed.
pub(super) fn check_schedules(leader: &Leader) {
    for (flow, entry) in leader.state().flows().iter().filter(|(_, entry)| entry.active && !entry.paused) {
        let schedule = entry.current().and_then(|current| current.ir().schedule.as_ref());
        if let Some(due) = schedule.and_then(|schedule| schedule.after(entry.cursor)) {
            let wakeup = leader.next_wakeup();
            assert!(
                wakeup.is_some_and(|at| at <= due),
                "nothing wakes the leader for a schedule: flow {flow}, due {due}, wakeup {wakeup:?}"
            );
        }
    }
}

/// A limit as a task names it: its name, the task's weight, and the slots held and the capacity if the limit exists.
type Used<'a> = (&'a str, u32, Option<(u32, u32)>);

/// After a decision of a leader with nothing left to do at once: every task its dispatch pass left ready waits for a
/// reason, and none that it handed out had one. `before` is what was ready before the decision, `facts` are the
/// decision's, and `clock` is what the leader decided by.
///
/// By the design, a pass goes over the pools by name and over each pool's tasks, the longest waiting first, and leaves a
/// pool once no connected agent of it has room. A task it comes to waits while its run is at `max_active_tasks`, while a
/// limit it names does not exist, while one has too little free, or while a task ahead keeps one. A task keeps the
/// limits it lacks room in, if it waits for nothing but limits that exist, except one it could never fit. What the pass
/// hands out takes its room at once. So the pass is replayed here, from the counts at its beginning, and each task is
/// judged by the counts of the moment the pass came to it. For a task of packed code only the agents that said they run
/// it count: with none of them it waits, and keeps nothing.
///
/// The counts and the queues are the core's own indexes, read from its state: this judges the pass, not them. An index
/// that is wrong misleads both. What really runs and holds is judged from the journal and from the agents' processes.
///
/// Not judged: a decision that left work for the next one, whose pass was cut short or did not run. The pass that ends
/// that work is judged. Nor is the choice among a pool's agents, as long as it is one of them, connected, with room and
/// able to run the task.
///
/// Returns how many tasks of packed code wait only for such an agent, while others of their pool have room.
pub(super) fn check_waiting(
    leader: &Leader,
    before: &BTreeMap<String, BTreeSet<Place>>,
    facts: &[Fact],
    clock: Ms,
) -> usize {
    let state = leader.state();
    // Journaled time never goes back, so a leader whose clock is behind it decides at the journal's time.
    if leader.next_wakeup().is_some_and(|at| at <= clock.max(state.time())) {
        return 0;
    }
    let ir = |run: RunId| state.flow_of(run).expect("invariant 4: a task of an unknown run is ready").ir();
    let uses = |run: RunId, task: u16| &ir(run).tasks[usize::from(task)].limits;
    // Dispatch comes last in a decision, so without what it assigned the state is the one its pass began with.
    let mut active: BTreeMap<RunId, u32> = state.runs().iter().map(|(&id, run)| (id, run.active)).collect();
    let mut held: BTreeMap<&str, u32> =
        state.limits().iter().map(|(name, limit)| (name.as_str(), limit.held)).collect();
    let mut load: BTreeMap<&str, usize> =
        state.held_by().iter().map(|(agent, tasks)| (agent.as_str(), tasks.len())).collect();
    let mut queues = state.ready().clone();
    let mut since: BTreeMap<(RunId, u16), Ms> =
        before.values().flatten().map(|&(at, run, task)| ((run, task), at)).collect();
    let mut assigned = BTreeMap::new();
    for fact in facts {
        match fact {
            Fact::TaskReady { at, run, task } | Fact::AssignmentAbandoned { at, run, task } => {
                since.insert((*run, *task), *at);
            }
            Fact::TaskAssigned { token: Token { run, task, .. }, agent, .. } => {
                *active.get_mut(run).expect("invariant 4: a task of an unknown run was assigned") -= 1;
                for used in uses(*run, *task) {
                    *held.get_mut(used.name.as_str()).expect("invariant 9: a task was assigned an unknown limit") -=
                        used.weight;
                }
                *load.get_mut(agent.as_str()).expect("an agent holds what it is assigned") -= 1;
                let at = *since.get(&(*run, *task)).expect("invariant 4: a task that was not ready was assigned");
                queues.entry(ir(*run).pool.clone()).or_default().insert((at, *run, *task));
                assigned.insert((*run, *task), agent.as_str());
            }
            _ => {}
        }
    }
    let mut kept = BTreeSet::new();
    let mut passed_over = 0;
    for (pool, queue) in &queues {
        for &(_, run, task) in queue {
            let has_room = |agent: &AgentInfo<'_>| load.get(agent.name).copied().unwrap_or(0) < agent.capacity as usize;
            let packed = flows::is_packed(&ir(run).image);
            let can = |agent: &AgentInfo<'_>| !packed || agent.build.features.contains("code");
            let may_take = |agent: &AgentInfo<'_>| agent.connected && agent.pool == pool && has_room(agent);
            let open = leader.agents().any(|agent| may_take(&agent) && can(&agent));
            passed_over += usize::from(!open && leader.agents().any(|agent| may_take(&agent)));
            let (now, most) = (active[&run], ir(run).max_active_tasks);
            let limits = uses(run, task).iter().map(|used| {
                let name = used.name.as_str();
                (name, used.weight, state.limits().get(name).map(|limit| (held[name], limit.capacity)))
            });
            let limits: Vec<Used<'_>> = limits.collect();
            let looked_at = open && now < most && limits.iter().all(|(.., limit)| limit.is_some());
            let lacks = |&(_, weight, limit): &Used<'_>| limit.is_some_and(|(held, capacity)| held + weight > capacity);
            let fits = looked_at && !limits.iter().any(|limit| lacks(limit) || kept.contains(limit.0));
            let agent = assigned.get(&(run, task));
            let found = match agent {
                Some(_) => "a task was handed out that had to wait",
                None => "a ready task waits for no reason",
            };
            assert!(
                fits == agent.is_some(),
                "{found}: task {task} of run {run}; when the pass came to it, pool {pool} had an agent with room that \
                 can run it (packed code: {packed}): {open}; its run had {now} of {most} tasks active; its limits \
                 were (name, weight, held and capacity) {limits:?}; tasks ahead kept {kept:?}"
            );
            if let Some(agent) = agent {
                let chosen = leader.agents().find(|chosen| chosen.name == *agent);
                assert!(
                    chosen.as_ref().is_some_and(|agent| may_take(agent) && can(agent)),
                    "a task was handed to an agent that may not take it: task {task} of run {run}, of pool {pool}, went \
                     to {agent}, {chosen:?}"
                );
                *active.entry(run).or_default() += 1;
                limits.iter().for_each(|limit| *held.entry(limit.0).or_default() += limit.1);
                *load.entry(agent).or_default() += 1;
            } else if looked_at {
                let ever_fits = |&(_, weight, limit): &Used<'_>| limit.is_some_and(|(_, capacity)| weight <= capacity);
                kept.extend(limits.iter().filter(|limit| lacks(limit) && ever_fits(limit)).map(|limit| limit.0));
            }
        }
    }
    passed_over
}

impl World {
    /// Before user code of `token` starts or goes on: invariants 6 and 9, from the processes really running.
    pub(super) fn check_running(&self, token: Token) {
        let running: Vec<Token> = self.running().collect();
        let twins = running.iter().filter(|other| (other.run, other.task) == (token.run, token.task)).count();
        assert_eq!(twins, 1, "invariant 6: {twins} attempts of task {} of run {} run at once", token.task, token.run);
        let assignment = |token: &Token| self.model.assignments.get(token).expect("invariant 5: it was never assigned");
        for (limit, ..) in &assignment(&token).uses {
            let mut weight = 0;
            // The latest of these assignments saw every other as a holder, so its capacity bounds them all.
            let mut latest = None;
            for other in &running {
                if let Some(&(_, used, capacity)) = assignment(other).uses.iter().find(|(name, ..)| name == limit) {
                    weight += used;
                    latest = latest.max(Some((assignment(other).seq, capacity)));
                }
            }
            let capacity = latest.map_or(0, |(_, capacity)| capacity);
            assert!(weight <= capacity, "invariant 9: {weight} of {limit} really in use, capacity {capacity}");
        }
    }
}
