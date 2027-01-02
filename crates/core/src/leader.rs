//! The leader: `decide` turns an input into facts and the effects that follow from them.
//!
//! Journaled state changes only through `emit`, which folds each fact the moment it is made. So the leader's
//! state is the fold of its facts by construction, and a replica that folds the same facts has the same state.
//! What is not journaled (agents, accept deadlines, leases, timers) is rebuilt by [`Leader::take_over`].
//!
//! One `impl Leader` block per concern:
//! - `runs`: creating, starting, advancing, finishing and cancelling runs, and the schedule
//! - `attempts`: handing ready tasks to agents, and what agents say about an attempt
//! - `agents`: agents connecting, reconciling and going away

mod agents;
mod attempts;
mod runs;

pub use attempts::{Given, inputs};
pub use runs::{is_scheduled_key, scheduled_key};

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde_json::Value as Json;

use crate::fact::{Data, Fact, Feature, Token};
use crate::ir::{Flow, Kind, MAX_TASKS, OutputIr};
use crate::model::{Ms, RunId};
use crate::state::{FoldError, Run, State, TaskState};

/// An assigned attempt that is not accepted within this time is abandoned. It never ran.
pub const ACCEPT_MS: Ms = 10_000;
/// How long past its lease an attempt is suspected. Covers the agent killing its task at the end of the lease.
pub const LEASE_MARGIN_MS: Ms = 60_000;
/// Attempts a task may lose to lost workers before it fails. Separate from the author's retries.
pub const INFRA_ATTEMPTS: u32 = 3;
/// Bytes of JSON text an inline value may have. Anything larger goes to storage.
pub const INLINE_MAX: usize = 4096;
/// Bytes of JSON text the schema of a value in storage may have: the only text of a reference the task supplies.
pub const SCHEMA_MAX: usize = 16_384;
/// A schedule that catches up on years could otherwise create everything in one batch. The rest is due at once.
const MAX_TIMERS: usize = 1000;
/// The most facts one decision records: its output is committed as one journal batch, and the store takes 5,000
/// rows at most. Work past it waits for the next decision, which [`Leader::next_wakeup`] asks for at once.
///
/// Bytes: a decision records one large fact for its input: a flow's IR, a result's outputs or a run's params with
/// the flow's defaults, each bounded where it enters the server. The runs a schedule creates carry the defaults
/// too, and are bounded by [`PARAMS_ROOM`]. Every other fact holds names, numbers and tokens only, well under 1 KiB
/// each.
pub const MAX_FACTS: usize = 4_500;
/// Once the runs a decision created hold this many bytes of params, it creates no more by schedule: the timers stay
/// due, and the next decision, which [`Leader::next_wakeup`] asks for at once, goes on. A late schedule creates
/// hundreds of runs in one decision, each with a copy of the flow's defaults, and the output must fit one batch.
/// Checked before a run is created, so a decision passes it by one run's params at most.
pub const PARAMS_ROOM: usize = 1024 * 1024;
/// The most facts one step of work records: creating, starting or cancelling one run, or one task ending with
/// every task after it skipped and its run finished. A step starts only when this much room is left.
const STEP: usize = MAX_TASKS + 3;
const _: () = assert!(STEP <= MAX_FACTS, "a step must fit an empty batch");

#[derive(Debug, Clone, PartialEq)]
pub enum Input {
    SetLimit {
        name: String,
        capacity: u32,
    },
    /// Registers the version if it is new and makes it the one new runs use. Refused for a flow with secrets while
    /// [`Feature::Secrets`] is off.
    PutFlow(Flow),
    Deactivate {
        flow: String,
    },
    /// Pauses the flow's schedule or resumes it, whether the flow is active or not.
    SetPaused {
        flow: String,
        paused: bool,
    },
    /// `existing` is the run the store found for a key that [`Leader::knows_key`] did not know.
    ///
    /// `partition` is recorded and given to the tasks as it is, an empty text too: the core does not read it. The
    /// caller makes it with [`scheduled_key`] from a due time ([`crate::schedule::Schedule::due`]), which also keeps
    /// it short. The services of a cluster pass none.
    Trigger {
        flow: String,
        key: String,
        params: Json,
        existing: Option<RunId>,
        partition: Option<String>,
    },
    Cancel {
        run: RunId,
    },
    /// Records that every node can read what the feature writes. Once only; refused for a name this binary does
    /// not know.
    EnableFeature {
        name: String,
    },
    /// Timers may be due. Harmless when none is.
    Tick,
    /// An agent (re)connected and lists every attempt it has.
    AgentUp {
        agent: String,
        pool: String,
        capacity: u32,
        build: Build,
        attempts: Vec<(Token, Phase)>,
    },
    /// The connection broke. The agent may still be running tasks.
    AgentCut {
        agent: String,
    },
    /// The agent and everything on it is confirmed dead.
    AgentGone {
        agent: String,
    },
    /// The agent prepared the attempt and waits for `Start`.
    Accepted {
        agent: String,
        token: Token,
    },
    /// The agent accepted but heard no answer.
    AskStart {
        agent: String,
        token: Token,
    },
    /// `seq` is the agent's number for this renewal, given back in [`Effect::Renewed`].
    Renew {
        agent: String,
        token: Token,
        seq: u64,
    },
    Result {
        agent: String,
        token: Token,
        outcome: Outcome,
    },
}

/// What an agent says of its own build. The default is what one from before it said anything comes as.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Build {
    /// The number of the protocol it speaks. Shown to people; nothing is decided by it.
    pub protocol: u32,
    /// What it can do, by name. One that this leader does not know is kept and changes nothing.
    pub features: BTreeSet<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Prepared,
    Running,
    /// The agent holds a result that is not settled yet.
    Finished,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Success {
        outputs: Vec<Data>,
    },
    /// `retry` is false when the task asked to fail without further attempts. `infra`: the agent failed it for a
    /// reason that is not the task's; such a failure spends the platform's budget and ignores `retry`. `reason` is
    /// text for people, empty when there is none. Both count only once [`Feature::FailureCause`] is enabled.
    Failure {
        retry: bool,
        infra: bool,
        reason: String,
    },
}

/// Messages to agents. The caller releases them in order, and only after the facts of their output and of every
/// earlier output are committed: an output without facts may still answer from facts that are not durable yet,
/// such as a `Start` sent again before its `TaskRunning` is committed.
#[derive(Debug, Clone, PartialEq)]
pub enum Effect {
    Assign {
        agent: String,
        token: Token,
        work: Box<Work>,
    },
    Start {
        agent: String,
        token: Token,
    },
    /// Discard the prepared attempt: it must not start.
    Abandon {
        agent: String,
        token: Token,
    },
    /// The agent counts the lease from when it sent renewal `seq`.
    Renewed {
        agent: String,
        token: Token,
        lease_ms: Ms,
        seq: u64,
    },
    Kill {
        agent: String,
        token: Token,
    },
    /// The result is recorded or will never be: the agent may forget it.
    Settled {
        agent: String,
        token: Token,
    },
}

/// Everything an agent needs to prepare an attempt.
#[derive(Debug, Clone, PartialEq)]
pub struct Work {
    /// The flow's namespace: where its outputs go in storage.
    pub namespace: String,
    pub flow: String,
    pub version: String,
    /// The image of that version, whichever is active by now: what the attempt's code is.
    pub image: String,
    pub task: String,
    pub kind: Kind,
    pub entrypoint: String,
    pub inputs: Vec<Data>,
    pub params: Json,
    pub partition: Option<String>,
    pub attempt: u32,
    /// The same for every attempt of the task: what the task uses to deduplicate its side effects.
    pub idempotency_key: String,
    pub lease_ms: Ms,
    pub timeout_ms: Option<Ms>,
    /// What a success must answer: exactly these outputs, each inline or by reference as declared.
    pub outputs: Vec<OutputIr>,
    /// The names of the secrets the task declares, which the agent looks up in `namespace`. The core never has a value.
    pub secrets: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub enum Reply {
    #[default]
    Done,
    /// The run a trigger created, or the run that already had its key.
    Run(RunId),
    Refused(Refusal),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// Unknown, or not active.
    Flow,
    /// Never registered.
    UnknownFlow,
    UnknownRun,
    /// See [`Leader::ids_left`].
    IdsExhausted,
    /// A feature this binary does not know.
    Feature,
    /// What was asked needs this feature, which is not enabled.
    FeatureOff(Feature),
    /// A key in the form of the schedule's: see [`is_scheduled_key`].
    ReservedKey,
    /// The trigger gave no value for these parameters, which the flow declares without a default.
    MissingParams(Vec<String>),
}

/// The facts to commit, atomically and in order, and the effects to release after them (see [`Effect`]).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Output {
    pub facts: Vec<Fact>,
    pub effects: Vec<Effect>,
    pub reply: Reply,
    /// A fact this leader made could not be folded: a bug. It is left out of `facts`, and the caller must give up
    /// the lease without committing this output.
    pub fault: Option<FoldError>,
    /// The runs this decision finished, as they were when they finished: the state no longer has them. Not journaled.
    pub ended: Vec<(RunId, Run)>,
}

#[derive(Debug, thiserror::Error)]
#[error("this lease epoch has issued all its run ids")]
pub struct IdsExhausted;

#[derive(Debug, Clone)]
struct Agent {
    pool: String,
    capacity: u32,
    build: Build,
    connected: bool,
    since: Ms,
}

impl Agent {
    fn can(&self, needs: &[&str]) -> bool {
        needs.iter().all(|&feature| self.build.features.contains(feature))
    }
}

/// An agent as this leader knows it. Not journaled: a new leader knows an agent once it connects again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentInfo<'a> {
    pub name: &'a str,
    pub pool: &'a str,
    pub capacity: u32,
    pub build: &'a Build,
    pub connected: bool,
    /// When it last connected, or when its connection broke if it is not connected.
    pub since: Ms,
}

/// Work a decision left for the next because its batch was full. Not journaled: a new leader looks at every flow's
/// queued runs again, and leaves the attempts of an agent confirmed gone to their deadlines.
#[derive(Debug)]
enum Carry {
    /// An attempt of an agent confirmed gone.
    Lost(Token),
    /// Queued runs of the flow may start.
    Start(String),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Timer {
    /// A retry, an accept deadline or a lease of this task may be due.
    Task(RunId, u16),
    /// The flow's schedule may be due.
    Flow(String),
}

#[derive(Debug)]
pub struct Leader {
    state: State,
    epoch: i64,
    /// Run ids are `epoch << 32 | issued`: once this is spent, the next one would repeat an id of another epoch.
    issued: u32,
    /// Feeds the nonces of tokens.
    seed: u64,
    agents: BTreeMap<String, Agent>,
    /// When a holding attempt is presumed gone: accept deadline, or lease plus margin.
    deadlines: BTreeMap<(RunId, u16), Ms>,
    /// Entries may be stale: each is checked against the state when it comes due.
    timers: BTreeSet<(Ms, Timer)>,
    /// Done in order before any timer, as the decision that left it would have.
    carry: VecDeque<Carry>,
    /// Dispatch stopped at a full batch.
    more_to_assign: bool,
    /// Bytes of params in the runs this decision created: see [`PARAMS_ROOM`].
    params_bytes: usize,
    now: Ms,
    out: Output,
}

impl Leader {
    /// Starts leading from a state folded from the journal. `seed` feeds the nonces: the server passes OS
    /// randomness, the simulator its own. Every running attempt gets a full new lease from `now`, and every
    /// assigned one a new accept deadline, because the old leader's deadlines were not journaled.
    pub fn take_over(state: State, epoch: i64, seed: u64, now: Ms) -> Self {
        let now = now.max(state.time());
        let mut leader = Self {
            state,
            epoch,
            issued: 0,
            seed,
            agents: BTreeMap::new(),
            deadlines: BTreeMap::new(),
            timers: BTreeSet::new(),
            carry: VecDeque::new(),
            more_to_assign: false,
            params_bytes: 0,
            now,
            out: Output::default(),
        };
        let mut due = Vec::new();
        for (&run, row) in leader.state.runs() {
            for (task, entry) in (0u16..).zip(&row.tasks) {
                match entry.state {
                    TaskState::Assigned => due.push((run, task, now.saturating_add(ACCEPT_MS))),
                    TaskState::Running | TaskState::Cancelling => {
                        let lease =
                            leader.state.flow_of(run).and_then(|flow| flow.task(task)).map_or(0, |t| t.lease_ms);
                        due.push((run, task, now.saturating_add(lease).saturating_add(LEASE_MARGIN_MS)));
                    }
                    TaskState::RetryWait => {
                        let at = entry.retry_at.unwrap_or(now);
                        leader.timers.insert((at, Timer::Task(run, task)));
                    }
                    _ => {}
                }
            }
        }
        for (run, task, at) in due {
            leader.set_deadline(run, task, at);
        }
        let flows: Vec<String> = leader.state.flows().keys().cloned().collect();
        for flow in flows {
            leader.arm_schedule(&flow);
            // The old leader may have left queued runs that have room, for want of room in its batch.
            leader.carry.push_back(Carry::Start(flow));
        }
        leader
    }

    pub fn decide(&mut self, input: Input, now: Ms) -> Output {
        self.now = now.max(self.state.time());
        self.params_bytes = 0;
        match input {
            Input::SetLimit { name, capacity } => {
                if self.state.limits().get(&name).is_none_or(|limit| limit.capacity != capacity) {
                    self.emit(Fact::LimitSet { at: self.now, name, capacity });
                }
            }
            Input::PutFlow(flow) => self.put_flow(flow),
            Input::Deactivate { flow } => self.deactivate(flow),
            Input::SetPaused { flow, paused } => self.set_paused(flow, paused),
            Input::Trigger { flow, key, params, existing, partition } => {
                self.trigger(flow, key, params, existing, partition);
            }
            Input::Cancel { run } => self.cancel(run),
            Input::EnableFeature { name } => match Feature::named(&name) {
                None => self.out.reply = Reply::Refused(Refusal::Feature),
                Some(feature) if !self.state.enabled(feature) => {
                    self.emit(Fact::FeatureEnabled { at: self.now, feature });
                }
                Some(_) => {}
            },
            Input::Tick => {}
            Input::AgentUp { agent, pool, capacity, build, attempts } => {
                let up = Agent { pool, capacity, build, connected: true, since: self.now };
                self.agent_up(agent, up, &attempts);
            }
            Input::AgentCut { agent } => {
                if let Some(entry) = self.agents.get_mut(&agent).filter(|entry| entry.connected) {
                    entry.connected = false;
                    entry.since = self.now;
                }
            }
            Input::AgentGone { agent } => self.agent_gone(&agent),
            Input::Accepted { agent, token } => self.accepted(agent, token),
            Input::AskStart { agent, token } => self.ask_start(agent, token),
            Input::Renew { agent, token, seq } => self.renew(agent, token, seq),
            Input::Result { agent, token, outcome } => self.result(agent, token, outcome),
        }
        // Work an earlier decision left goes first, then timers, and dispatch only once nothing earlier is left:
        // a decision cut short at a full batch, and the ticks after it, end as one uncut decision would.
        self.resume();
        if self.carry.is_empty() {
            self.fire_timers();
        }
        self.more_to_assign = false;
        if self.carry.is_empty() && !self.timer_due() {
            self.dispatch();
        }
        std::mem::take(&mut self.out)
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    pub fn epoch(&self) -> i64 {
        self.epoch
    }

    /// Every agent that connected to this leader and is not confirmed gone, by name.
    pub fn agents(&self) -> impl Iterator<Item = AgentInfo<'_>> {
        self.agents.iter().map(|(name, agent)| AgentInfo {
            name,
            pool: &agent.pool,
            capacity: agent.capacity,
            build: &agent.build,
            connected: agent.connected,
            since: agent.since,
        })
    }

    /// When each holding attempt is presumed gone: its accept deadline, or its lease plus the margin. A task that
    /// holds nothing any more may still have an entry, which means nothing: it goes when it comes due.
    pub fn deadlines(&self) -> &BTreeMap<(RunId, u16), Ms> {
        &self.deadlines
    }

    /// When a [`Input::Tick`] has something to do next. May be early, never late. The caller takes a due wakeup
    /// before its next input: work that a full batch left then ends as one uncut decision would.
    pub fn next_wakeup(&self) -> Option<Ms> {
        if !self.carry.is_empty() || self.more_to_assign {
            return Some(self.now);
        }
        self.timers.first().map(|(at, _)| *at)
    }

    /// Whether a run of the flow that is unfinished or finished recently has this key. Older keys are only in the
    /// store.
    pub fn knows_key(&self, flow: &str, key: &str) -> bool {
        self.state.flows().get(flow).is_some_and(|entry| entry.keys.contains_key(key))
    }

    /// Fails once this epoch has issued all its run ids. The leader then creates no runs, and the caller has to
    /// give up the lease: the next epoch starts over.
    pub fn ids_left(&self) -> Result<(), IdsExhausted> {
        if self.issued == u32::MAX { Err(IdsExhausted) } else { Ok(()) }
    }

    fn emit(&mut self, fact: Fact) {
        if let Err(error) = self.state.fold(&fact) {
            self.out.fault.get_or_insert(error);
            return;
        }
        match &fact {
            Fact::TaskAssigned { at, token, .. } => {
                self.set_deadline(token.run, token.task, at.saturating_add(ACCEPT_MS));
            }
            Fact::TaskRunning { at, run, task } => self.set_lease(*run, *task, *at),
            Fact::TaskFailed { run, task, retry_at: Some(at), .. }
            | Fact::AttemptSuspected { run, task, retry_at: Some(at), .. } => {
                self.timers.insert((*at, Timer::Task(*run, *task)));
            }
            Fact::FlowActivated { flow, .. } | Fact::Fired { flow, .. } | Fact::SchedulePaused { flow, .. } => {
                self.arm_schedule(flow);
            }
            _ => {}
        }
        self.out.facts.push(fact);
    }

    fn effect(&mut self, effect: Effect) {
        self.out.effects.push(effect);
    }

    fn set_deadline(&mut self, run: RunId, task: u16, at: Ms) {
        self.deadlines.insert((run, task), at);
        self.timers.insert((at, Timer::Task(run, task)));
    }

    /// A full lease from `from`. The attempt is suspected only after the margin as well.
    fn set_lease(&mut self, run: RunId, task: u16, from: Ms) {
        let lease = self.lease_ms(run, task);
        self.set_deadline(run, task, from.saturating_add(lease).saturating_add(LEASE_MARGIN_MS));
    }

    fn lease_ms(&self, run: RunId, task: u16) -> Ms {
        self.state.flow_of(run).and_then(|flow| flow.task(task)).map_or(0, |t| t.lease_ms)
    }

    /// Whether the batch has room for one more step.
    fn room(&self) -> bool {
        self.out.facts.len() + STEP <= MAX_FACTS
    }

    fn resume(&mut self) {
        while self.room() {
            match self.carry.pop_front() {
                Some(Carry::Lost(token)) => self.lost(token),
                Some(Carry::Start(flow)) => self.start_queued(&flow),
                None => return,
            }
        }
    }

    fn timer_due(&self) -> bool {
        self.timers.first().is_some_and(|(at, _)| *at <= self.now)
    }

    fn fire_timers(&mut self) {
        for _ in 0..MAX_TIMERS {
            if !self.timer_due() || !self.room() || self.params_bytes > PARAMS_ROOM {
                return;
            }
            let Some((_, timer)) = self.timers.pop_first() else { return };
            match timer {
                Timer::Task(run, task) => self.task_due(run, task),
                Timer::Flow(flow) => self.schedule_due(&flow),
            }
        }
    }

    fn issue(&mut self) -> Option<RunId> {
        self.issued = self.issued.checked_add(1)?;
        Some((self.epoch << 32) | i64::from(self.issued))
    }

    /// splitmix64: well mixed, and the same seed gives the same tokens.
    fn nonce(&mut self) -> u64 {
        self.seed = self.seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_epoch_never_issues_an_id_of_the_next_one() {
        let mut leader = Leader::take_over(State::default(), 2, 0, 0);
        leader.issued = u32::MAX - 1;
        assert_eq!(leader.issue().map(|id| id >> 32), Some(2));
        assert!(leader.ids_left().is_err(), "the server must give up the lease");
        assert_eq!(leader.issue(), None);
    }
}
