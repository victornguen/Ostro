//! Drives a leader like the server does: commits its facts to a journal, folds them into a replica, and checks
//! after every decision what must always hold.
#![allow(dead_code, clippy::unwrap_used, clippy::panic)]

pub mod ops;
pub mod recount;

use std::collections::{BTreeMap, BTreeSet};

use ostro_core::fact::{Cause, Data, Fact, Feature, SkipReason, Token, Value, decode, encode};
use ostro_core::ir::{Flow, Ir};
use ostro_core::leader::{Build, Effect, Input, LEASE_MARGIN_MS, Leader, MAX_FACTS, Outcome, Output, Phase};
use ostro_core::model::{Ms, RunId};
use ostro_core::state::{State, TaskState};
use serde_json::{Value as Json, json};

pub const SECOND: Ms = 1000;
pub const MINUTE: Ms = 60 * SECOND;
pub const HOUR: Ms = 60 * MINUTE;
/// 2026-01-01T00:00:00Z
pub const T0: Ms = 1_767_225_600_000;

pub struct Bench {
    pub leader: Leader,
    pub now: Ms,
    pub epoch: i64,
    pub journal: Vec<Fact>,
    /// Folds only what was committed, decoded from its stored form.
    pub replica: State,
    /// The latest output.
    pub out: Output,
    /// Every assignment ever sent, in order.
    pub assigned: Vec<(String, Token)>,
    pub started: BTreeSet<Token>,
    /// Tokens an agent sent a result for.
    pub reported: BTreeSet<Token>,
    /// Tokens an agent reported failed for a reason that is not the task's.
    infra: BTreeSet<Token>,
    /// Tokens whose `TaskRunning` is committed.
    running: BTreeSet<Token>,
    /// Attempts held by an agent when it was confirmed gone: the only ones that may be lost without a deadline.
    gone: BTreeSet<Token>,
    latest: BTreeMap<(RunId, u16), Token>,
    /// When the current lease term of a running attempt began: its start, its latest renewal, or a takeover.
    terms: BTreeMap<(RunId, u16), Ms>,
    /// A serialized snapshot of the replica and the journal length it covers.
    snapshot: (String, usize),
    /// The replica's holders, counted afresh, while only assignments followed: counting for each of thousands of
    /// assignments in one output would take minutes.
    counted: Option<recount::Derived>,
}

/// A task with one inline output, no retries and a five-minute lease. `extra` overrides fields.
pub fn task(id: &str, extra: Json) -> Json {
    let base = json!({"id": id, "kind": "python", "entrypoint": format!("pkg.mod:{id}"), "code_hash": "h",
        "inputs": [], "after": [], "outputs": [{"name": "return", "type": {}, "inline": true}],
        "retry": {"max_attempts": 1, "delay_ms": 1000, "backoff": 2.0, "max_delay_ms": 600_000},
        "timeout_ms": null, "lease_ms": 5 * MINUTE, "limits": [], "resources": {}, "mode": "warm"});
    merge(base, &extra)
}

/// Flow `f` in pool `p` with these tasks. `extra` overrides fields.
pub fn flow(tasks: Vec<Json>, extra: Json) -> Flow {
    let base = json!({"format": 2, "id": "f", "namespace": "n", "version": "1", "image": "sha256:0", "pool": "p",
        "params": {}, "schedule": null, "catch_up": "none", "max_active_runs": 16, "max_active_tasks": 16,
        "tasks": tasks});
    let ir: Ir = serde_json::from_value(merge(base, &extra)).unwrap();
    Flow::new(ir).unwrap()
}

pub fn merge(mut base: Json, over: &Json) -> Json {
    base.as_object_mut().unwrap().extend(over.as_object().unwrap().clone());
    base
}

pub fn ok() -> Outcome {
    Outcome::Success { outputs: vec![Data { name: "return".into(), value: Value::Inline(json!(1)) }] }
}

pub fn failed() -> Outcome {
    fail(true, false, "")
}

pub fn fail(retry: bool, infra: bool, reason: &str) -> Outcome {
    Outcome::Failure { retry, infra, reason: reason.into() }
}

impl Bench {
    pub fn new() -> Self {
        let replica = State::default();
        let snapshot = (serde_json::to_string(&replica).unwrap(), 0);
        Self {
            leader: Leader::take_over(State::default(), 1, 1, T0),
            now: T0,
            epoch: 1,
            journal: Vec::new(),
            replica,
            out: Output::default(),
            assigned: Vec::new(),
            started: BTreeSet::new(),
            reported: BTreeSet::new(),
            infra: BTreeSet::new(),
            running: BTreeSet::new(),
            gone: BTreeSet::new(),
            latest: BTreeMap::new(),
            terms: BTreeMap::new(),
            snapshot,
            counted: None,
        }
    }

    /// Flow `flow`, limitless, one agent `w` in pool `p` with room for ten.
    pub fn with(flow: Flow) -> Self {
        let mut bench = Self::new();
        bench.send(Input::PutFlow(flow));
        bench.agent("w", 10);
        bench
    }

    pub fn send(&mut self, input: Input) -> &Output {
        if let Input::Result { token, outcome, .. } = &input {
            self.reported.insert(*token);
            if matches!(outcome, Outcome::Failure { infra: true, .. }) {
                self.infra.insert(*token);
            }
        }
        if let Input::AgentGone { agent } = &input {
            let held = self.leader.state().held_by().get(agent).cloned().unwrap_or_default();
            self.gone.extend(held.iter().map(|place| self.latest[place]));
        }
        let renewal = match &input {
            Input::Renew { seq, .. } => Some(*seq),
            _ => None,
        };
        let out = self.leader.decide(input, self.now);
        self.counted = None;
        assert_eq!(out.fault, None, "the leader made a fact it cannot fold");
        assert!(out.facts.len() <= MAX_FACTS, "{} facts do not fit one batch", out.facts.len());
        for fact in &out.facts {
            let (kind, bytes) = encode(fact).unwrap();
            let stored = decode(kind, &bytes).unwrap();
            assert_eq!(&stored, fact, "the fact changed in its stored form");
            self.check_room(&stored);
            self.check_suspicion(&stored);
            if let Fact::TaskFailed { run, task, cause: Cause::Infra, .. } = stored {
                let token = self.latest[&(run, task)];
                let reported = self.infra.contains(&token) && self.replica.enabled(Feature::FailureCause);
                assert!(
                    self.gone.contains(&token) || reported,
                    "{token:?} was lost, but its agent was not confirmed gone and did not report it so"
                );
            }
            self.replica.fold(&stored).unwrap_or_else(|error| panic!("the replica cannot fold: {error}"));
            match stored {
                Fact::TaskAssigned { token, .. } => drop(self.latest.insert((token.run, token.task), token)),
                Fact::TaskRunning { at, run, task } => {
                    self.running.insert(self.latest[&(run, task)]);
                    self.terms.insert((run, task), at);
                }
                _ => {}
            }
            self.journal.push(stored);
        }
        assert!(self.replica == *self.leader.state(), "the replica differs from the leader");
        recount::check(&self.replica);
        let assigned: BTreeSet<Token> = out.effects.iter().filter_map(assign_token).collect();
        for effect in &out.effects {
            match effect {
                Effect::Assign { agent, token, .. } => self.assigned.push((agent.clone(), *token)),
                Effect::Renewed { token, seq, .. } => {
                    assert_eq!(Some(*seq), renewal, "a renewal is answered with its own number");
                    self.terms.insert((token.run, token.task), self.now);
                }
                Effect::Start { token, .. } => {
                    assert!(self.running.contains(token), "start before running was recorded: {token:?}");
                    assert!(!assigned.contains(token), "assign and start in one output: {token:?}");
                    self.started.insert(*token);
                }
                _ => {}
            }
        }
        self.out = out;
        &self.out
    }

    /// Before an assignment is folded, every limit it names has room for it, and so does its run. Holders are
    /// counted from the tasks, not read from the counters dispatch uses.
    fn check_room(&mut self, fact: &Fact) {
        let Fact::TaskAssigned { token, .. } = fact else {
            self.counted = None;
            return;
        };
        let replica = &self.replica;
        let derived = self.counted.get_or_insert_with(|| recount::recount(replica));
        let flow = replica.flow_of(token.run).unwrap();
        let spec = flow.task(token.task).unwrap();
        for limit in &spec.limits {
            let (capacity, held) = (replica.limits()[&limit.name].capacity, derived.held[&limit.name]);
            assert!(capacity.saturating_sub(held) >= limit.weight, "{} is full: {held} of {capacity}", limit.name);
            *derived.held.get_mut(&limit.name).unwrap() += limit.weight;
        }
        let active = &mut derived.runs.get_mut(&token.run).unwrap().1;
        assert!(*active < flow.ir().max_active_tasks);
        *active += 1;
    }

    /// An attempt is suspected only after a full lease and the margin passed without a renewal.
    fn check_suspicion(&self, fact: &Fact) {
        let Fact::AttemptSuspected { at, run, task, .. } = *fact else { return };
        let lease = self.replica.flow_of(run).unwrap().task(task).unwrap().lease_ms;
        let begun = self.terms[&(run, task)];
        assert!(at >= begun + lease + LEASE_MARGIN_MS, "suspected at {at}, its term began at {begun}");
    }

    /// The journal so far is the snapshot's starting point for [`Bench::take_over_from_snapshot`].
    pub fn snapshot(&mut self) {
        self.snapshot = (serde_json::to_string(&self.replica).unwrap(), self.journal.len());
    }

    /// A new leader from every fact folded into an empty state.
    pub fn take_over_by_fold(&mut self) {
        let mut state = State::default();
        for fact in &self.journal {
            state.fold(fact).unwrap();
        }
        self.install(state);
    }

    /// A new leader from the latest snapshot, read back, and the facts after it.
    pub fn take_over_from_snapshot(&mut self) {
        let (text, len) = &self.snapshot;
        let mut state: State = serde_json::from_str(text).unwrap();
        for fact in &self.journal[*len..] {
            state.fold(fact).unwrap();
        }
        self.install(state);
    }

    fn install(&mut self, state: State) {
        assert!(state == self.replica, "a state rebuilt from the journal differs from the replica");
        self.epoch += 1;
        self.leader = Leader::take_over(state, self.epoch, self.epoch as u64, self.now);
        // The new leader grants every running attempt a full term.
        let now = self.now.max(self.replica.time());
        for term in self.terms.values_mut() {
            *term = (*term).max(now);
        }
        assert!(*self.leader.state() == self.replica);
    }

    /// Moves the clock to `at`, waking the leader whenever it asked for it. `out` holds all those outputs.
    pub fn wait_until(&mut self, at: Ms) {
        let mut all = Output::default();
        while let Some(wakeup) = self.leader.next_wakeup().filter(|&wakeup| wakeup <= at) {
            self.now = self.now.max(wakeup);
            let out = self.send(Input::Tick).clone();
            all.facts.extend(out.facts);
            all.effects.extend(out.effects);
        }
        self.now = self.now.max(at);
        self.out = all;
    }

    pub fn agent(&mut self, name: &str, capacity: u32) {
        self.agent_with(name, capacity, Build::default());
    }

    pub fn agent_with(&mut self, name: &str, capacity: u32, build: Build) {
        self.send(Input::AgentUp { agent: name.into(), pool: "p".into(), capacity, build, attempts: vec![] });
    }

    pub fn limit(&mut self, name: &str, capacity: u32) {
        self.send(Input::SetLimit { name: name.into(), capacity });
    }

    pub fn trigger(&mut self, key: &str) -> RunId {
        let input =
            Input::Trigger { flow: "f".into(), key: key.into(), params: json!({}), existing: None, partition: None };
        match self.send(input).reply {
            ostro_core::leader::Reply::Run(run) => run,
            ref other => panic!("no run: {other:?}"),
        }
    }

    /// The latest assignment of a task, by task id, in the latest run that has one.
    pub fn token(&self, task: &str) -> (String, Token) {
        let found = self.assigned.iter().rev().find(|(_, token)| self.task_id(*token) == task);
        found.cloned().unwrap_or_else(|| panic!("{task} was never assigned"))
    }

    fn task_id(&self, token: Token) -> String {
        let version = self.journal.iter().find_map(|fact| match fact {
            Fact::RunCreated { run, version, .. } if *run == token.run => Some(version.clone()),
            _ => None,
        });
        let flow = self.journal.iter().find_map(|fact| match fact {
            Fact::FlowRegistered { flow, .. } if Some(flow.version()) == version.as_deref() => Some(flow.clone()),
            _ => None,
        });
        flow.and_then(|flow| flow.task(token.task).map(|spec| spec.id.clone())).unwrap_or_default()
    }

    /// Accepts the latest assignment of the task, which starts it.
    pub fn start(&mut self, task: &str) -> (String, Token) {
        let (agent, token) = self.token(task);
        self.send(Input::Accepted { agent: agent.clone(), token });
        (agent, token)
    }

    /// Starts the task and finishes it.
    pub fn run(&mut self, task: &str, outcome: Outcome) {
        let (agent, token) = self.start(task);
        self.send(Input::Result { agent, token, outcome });
    }

    /// Also for a finished run, from the journal.
    pub fn state_of(&self, run: RunId, task: u16) -> TaskState {
        if let Some(entry) = self.leader.state().task(run, task) {
            return entry.state;
        }
        let ended = self.journal.iter().rev().find_map(|fact| match *fact {
            Fact::TaskSucceeded { token, .. } if (token.run, token.task) == (run, task) => Some(TaskState::Succeeded),
            Fact::TaskFailed { run: r, task: t, retry_at: None, .. }
            | Fact::AttemptSuspected { run: r, task: t, retry_at: None, .. }
                if (r, t) == (run, task) =>
            {
                Some(TaskState::Failed)
            }
            Fact::TaskSkipped { run: r, task: t, reason, .. } if (r, t) == (run, task) => Some(match reason {
                SkipReason::UpstreamFailed => TaskState::UpstreamFailed,
                SkipReason::NotTaken => TaskState::NotTaken,
            }),
            Fact::TaskCancelled { run: r, task: t, .. } if (r, t) == (run, task) => Some(TaskState::Cancelled),
            _ => None,
        });
        ended.unwrap_or_else(|| panic!("task {task} of run {run} never ended"))
    }

    pub fn facts(&self) -> Vec<&'static str> {
        self.out.facts.iter().map(Fact::kind).collect()
    }

    /// The run's end, once it finished.
    pub fn end(&self, run: RunId) -> Option<ostro_core::fact::RunEnd> {
        self.journal.iter().find_map(|fact| match fact {
            Fact::RunFinished { run: id, end, .. } if *id == run => Some(*end),
            _ => None,
        })
    }

    /// What an agent that has these attempts reports on reconnecting: finished once it sent a result.
    pub fn phases(&self, agent: &str) -> Vec<(Token, Phase)> {
        let mine = self.assigned.iter().filter(|(name, _)| name == agent);
        let phase = |token: &Token| match () {
            _ if self.reported.contains(token) => Phase::Finished,
            _ if self.started.contains(token) => Phase::Running,
            _ => Phase::Prepared,
        };
        mine.map(|(_, token)| (*token, phase(token))).collect()
    }
}

fn assign_token(effect: &Effect) -> Option<Token> {
    match effect {
        Effect::Assign { token, .. } => Some(*token),
        _ => None,
    }
}
