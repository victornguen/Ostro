//! The simulator's own account of the journal and of what really ran. It applies every committed fact by the
//! lifecycle rules of tasks, written here and not taken from the core, so a fold that is wrong in the leader and
//! the replicas alike still shows. The checks compare that account with the replicas' state and with what the
//! simulated processes really did.

use std::collections::{BTreeMap, BTreeSet};

use ostro_core::fact::{Cause, Data, Fact, SkipReason, Token};
use ostro_core::ir::{Flow, TaskIr};
use ostro_core::state::{State, TaskState};

use super::World;
use crate::db::{Ms, RunId};

use TaskState::*;

#[derive(Default)]
pub struct Model {
    versions: BTreeMap<(String, String), Flow>,
    runs: BTreeMap<RunId, RunModel>,
    capacity: BTreeMap<String, u32>,
    assignments: BTreeMap<Token, Assignment>,
    time: Ms,
    /// What user code really returned, by attempt.
    pub produced: BTreeMap<Token, Vec<Data>>,
    /// Attempts that ran user code.
    pub started: BTreeSet<Token>,
    suspected_tokens: BTreeSet<Token>,
    accepted: BTreeSet<Token>,
    pub finished_runs: usize,
    pub abandoned: usize,
    pub suspected: usize,
    pub late_accepted: usize,
    /// Attempts the journal gave up on as lost although they had run user code.
    pub lost: usize,
}

struct RunModel {
    flow: String,
    version: String,
    tasks: Vec<TaskModel>,
}

#[derive(Clone)]
struct TaskModel {
    state: TaskState,
    token: Option<Token>,
    suspected: bool,
}

struct Assignment {
    /// The version its run is pinned to.
    flow: Flow,
    /// The journal position of `TaskAssigned`: a later assignment has a larger one.
    seq: usize,
    /// Per limit the task uses: its weight and the capacity in force when it was assigned.
    uses: Vec<(String, u32, u32)>,
    running: bool,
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

    pub fn late_rejected(&self) -> usize {
        let late = self.suspected_tokens.iter().filter(|token| self.produced.contains_key(token));
        late.filter(|token| !self.accepted.contains(token)).count()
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
            Fact::FlowActivated { .. } | Fact::FlowDeactivated { .. } | Fact::Fired { .. } => {}
            Fact::RunCreated { run, flow, version, .. } => {
                assert!(self.versions.contains_key(&(flow.clone(), version.clone())), "invariant 4: unknown version");
                let row = RunModel { flow: flow.clone(), version: version.clone(), tasks: Vec::new() };
                assert!(self.runs.insert(*run, row).is_none(), "invariant 4: run {run} was created twice");
            }
            Fact::RunStarted { run, .. } => {
                let row = self.runs.get_mut(run).expect("invariant 4: an unknown run started");
                let count = self.versions[&(row.flow.clone(), row.version.clone())].tasks().len();
                row.tasks = vec![TaskModel { state: Pending, token: None, suspected: false }; count];
            }
            Fact::TaskReady { run, task, .. } => self.step(fact, *run, *task, &[Pending, RetryWait], Ready),
            Fact::TaskAssigned { token, .. } => {
                self.step(fact, token.run, token.task, &[Ready], Assigned);
                let uses = self.room(*token);
                let run = &self.runs[&token.run];
                let flow = self.versions[&(run.flow.clone(), run.version.clone())].clone();
                self.assignments.insert(*token, Assignment { flow, seq, uses, running: false });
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
            Fact::TaskSucceeded { run, task, outputs, .. } => {
                let entry = self.task_mut(*run, *task).clone();
                let late = entry.suspected && matches!(entry.state, Ready | RetryWait);
                assert!(entry.state == Running || late, "invariant 7: a task in {:?} succeeded", entry.state);
                let token = entry.token.expect("a task that ran has a token");
                let produced = self.produced.get(&token);
                assert!(produced == Some(outputs), "invariant 7: success of {token:?} is not what it produced");
                self.task_mut(*run, *task).state = Succeeded;
                self.accepted.insert(token);
                self.late_accepted += usize::from(late);
            }
            Fact::TaskFailed { run, task, cause, retry_at, .. } => {
                let token = self.task_mut(*run, *task).token;
                self.step(fact, *run, *task, &[Running], if retry_at.is_some() { RetryWait } else { Failed });
                let ran = token.is_some_and(|token| self.started.contains(&token));
                self.lost += usize::from(*cause == Cause::Infra && ran);
            }
            Fact::AttemptSuspected { run, task, retry_at, .. } => {
                self.step(fact, *run, *task, &[Running], if retry_at.is_some() { RetryWait } else { Failed });
                let entry = self.task_mut(*run, *task);
                entry.suspected = true;
                let token = entry.token.expect("a running task has a token");
                self.suspected_tokens.insert(token);
                self.suspected += 1;
                self.lost += usize::from(self.started.contains(&token));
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
            Fact::RunCancelling { run, .. } => assert!(self.runs.contains_key(run), "invariant 4: unknown run"),
            Fact::RunFinished { run, .. } => {
                let row = self.runs.remove(run).expect("invariant 4: an unknown run finished");
                assert!(row.tasks.iter().all(|t| final_state(t.state)), "invariant 4: run {run} finished too early");
                self.finished_runs += 1;
            }
        }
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
        entry.state = to;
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

    /// The replicas' state agrees with this account on every unfinished run and the state of each task.
    pub fn compare(&self, state: &State) {
        let live: Vec<RunId> = state.runs().keys().copied().collect();
        let mine: Vec<RunId> = self.runs.keys().copied().collect();
        assert_eq!(live, mine, "invariant 4: the folded state has other runs than the journal");
        for (id, run) in state.runs() {
            let theirs = run.tasks.iter().map(|task| (task.state, task.token));
            let ours = self.runs[id].tasks.iter().map(|task| (task.state, task.token));
            assert!(theirs.eq(ours), "invariant 4: run {id} folded differs from the journal");
        }
    }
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
