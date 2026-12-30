//! Control-plane nodes and leadership. A leader decides and commits its facts in fenced batches every few
//! milliseconds, and releases a batch's effects only once that batch and every earlier one are confirmed. A
//! standby only folds the journal, and takes the lease over once it expires.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use ostro_core::fact::Fact;
use ostro_core::leader::{Build, Effect, Input, Leader};
use ostro_core::state::State;

use super::agents::Up;
use super::checks::{check_schedules, check_waiting};
use super::{Act, SECOND, World, flows};
use crate::db::{LEASE, Ms};

/// The leader commits what it decided this often.
const BATCH: Ms = 10;
/// A leader with nothing to commit commits an empty batch this often, to renew its lease.
const IDLE: Ms = SECOND;

pub(super) struct Node {
    up: bool,
    /// Changes when the node crashes, so its own loop of an earlier life stops.
    life: u64,
    /// Its clock runs this far ahead of the database's.
    skew: Ms,
    /// A standby folds the journal's tail this often.
    lag: Ms,
    pub frozen_until: Ms,
    role: Role,
    /// Requests and answers on its connection to the database keep their order.
    request_at: Ms,
    answer_at: Ms,
}

enum Role {
    Standby { state: State, applied: usize },
    Leader(Box<Lead>),
}

struct Lead {
    id: u64,
    leader: Leader,
    epoch: i64,
    /// The journal's length when it took over.
    base: usize,
    /// The journal's length once every batch it sent is in.
    sent: usize,
    facts: Vec<Fact>,
    effects: Vec<Out>,
    flushing: bool,
    /// Effects of the sent batches, in order, with when each batch was sent.
    in_flight: VecDeque<(Ms, Vec<Out>)>,
    /// The latest connection of each agent and whether it is still open. Older ones are closed.
    sessions: BTreeMap<String, (u64, bool)>,
    /// Agents whose latest connection said that they run packed code: this account, not the core's own.
    code: BTreeSet<String>,
    /// When it sent the last batch that was confirmed, by its own clock.
    renewed: Ms,
    last_sent: Ms,
    tick_at: Option<Ms>,
    handing_off: bool,
}

/// An effect and what must be in the journal before it may go out.
#[derive(Debug)]
pub(super) struct Out {
    epoch: i64,
    base: usize,
    /// The journal's length once the facts of its output and of all earlier ones are in.
    need: usize,
    /// The connection of its agent that it was decided for.
    session: u64,
    effect: Effect,
}

#[derive(Debug)]
pub(super) struct Batch {
    epoch: i64,
    prev: usize,
    facts: Vec<Fact>,
}

impl Node {
    pub fn new(skew: Ms, lag: Ms) -> Self {
        Self {
            up: true,
            life: 0,
            skew,
            lag,
            frozen_until: 0,
            role: Role::Standby { state: State::default(), applied: 0 },
            request_at: 0,
            answer_at: 0,
        }
    }

    pub fn leads(&self) -> bool {
        self.up && matches!(self.role, Role::Leader(_))
    }

    /// The id of the leadership it holds.
    pub fn lead(&self) -> Option<u64> {
        match &self.role {
            Role::Leader(lead) if self.up => Some(lead.id),
            _ => None,
        }
    }
}

impl World {
    fn clock(&self, node: usize) -> Ms {
        self.now + self.nodes[node].skew
    }

    fn lead_mut(&mut self, node: usize, id: u64) -> Option<&mut Lead> {
        let this = &mut self.nodes[node];
        match &mut this.role {
            Role::Leader(lead) if lead.id == id && this.up => Some(lead),
            _ => None,
        }
    }

    /// The node that holds the lease and leads, if it takes input now.
    pub(super) fn leader(&self) -> Option<usize> {
        let node = self.db.holder?;
        (self.nodes[node].leads() && self.nodes[node].frozen_until <= self.now).then_some(node)
    }

    /// Whom agents connect to: the lease holder, frozen or not.
    pub(super) fn current_lead(&self) -> Option<(usize, u64)> {
        let node = self.db.holder?;
        Some((node, self.nodes[node].lead()?))
    }

    pub(super) fn knows_key(&self, node: usize, flow: &str, key: &str) -> bool {
        matches!(&self.nodes[node].role, Role::Leader(lead) if lead.leader.knows_key(flow, key))
    }

    /// One input through `decide`: its facts join the current batch, its effects wait for that batch.
    pub(super) fn feed(&mut self, node: usize, input: Input) {
        let now = self.clock(node);
        if !self.nodes[node].up {
            return;
        }
        let Role::Leader(lead) = &mut self.nodes[node].role else { return };
        if lead.handing_off {
            return;
        }
        let ready = lead.leader.state().ready().clone();
        let out = lead.leader.decide(input, now);
        // The core's contract: give up the lease without committing this output.
        if out.fault.is_some() {
            self.stats.faults += 1;
            return self.step_down(node);
        }
        if lead.leader.ids_left().is_err() {
            return self.step_down(node);
        }
        self.stats.passed_over += check_waiting(&lead.leader, &ready, &out.facts, now);
        check_schedules(&lead.leader);
        lead.facts.extend(out.facts);
        let need = lead.sent + lead.facts.len();
        let (epoch, base) = (lead.epoch, lead.base);
        let mut downgraded = Vec::new();
        for effect in out.effects {
            if let Effect::Assign { agent, token, work } = &effect
                && flows::is_packed(&work.image)
            {
                assert!(
                    lead.code.contains(agent),
                    "packed code went to an agent that cannot run it: {token:?}, {agent}"
                );
                self.stats.packed += 1;
                if !self.calm && self.rng.chance(4) {
                    downgraded.push(Self::slot(agent));
                }
            }
            // For the connection the core knows, and none if that one is closed: the next one starts with a `Hello`.
            let known = lead.sessions.get(Self::addressee(&effect));
            if let Some(&(session, true)) = known {
                lead.effects.push(Out { epoch, base, need, session, effect });
            }
        }
        let arm = !lead.flushing && (!lead.facts.is_empty() || !lead.effects.is_empty());
        lead.flushing |= arm;
        let id = lead.id;
        if arm {
            self.after(BATCH, Act::Flush { node, lead: id });
        }
        for agent in downgraded {
            self.after(0, Act::Downgrade(agent));
        }
        self.arm_tick(node);
    }

    fn arm_tick(&mut self, node: usize) {
        let (now, skew) = (self.now, self.nodes[node].skew);
        let Role::Leader(lead) = &mut self.nodes[node].role else { return };
        let Some(at) = lead.leader.next_wakeup() else { return };
        let at = (at - skew).max(now);
        if lead.tick_at.is_some_and(|armed| armed <= at) {
            return;
        }
        lead.tick_at = Some(at);
        let id = lead.id;
        self.at(at, Act::Tick { node, lead: id });
    }

    pub(super) fn tick(&mut self, node: usize, id: u64) {
        let Some(lead) = self.lead_mut(node, id) else { return };
        lead.tick_at = None;
        self.feed(node, Input::Tick);
    }

    /// Sends the current batch, empty or not, in one fenced append.
    pub(super) fn flush(&mut self, node: usize, id: u64) {
        let (now, clock) = (self.now, self.clock(node));
        let slow = self.rng.chance(self.plan.slow_commits);
        let latency = if slow { self.rng.range(20, 3000) } else { self.rng.range(1, 15) };
        let arrival = (now + latency).max(self.nodes[node].request_at);
        self.nodes[node].request_at = arrival;
        let Some(lead) = self.lead_mut(node, id) else { return };
        lead.flushing = false;
        let batch = Batch { epoch: lead.epoch, prev: lead.sent, facts: std::mem::take(&mut lead.facts) };
        lead.sent += batch.facts.len();
        lead.last_sent = clock;
        let effects = std::mem::take(&mut lead.effects);
        lead.in_flight.push_back((clock, effects));
        self.at(arrival, Act::Arrive { node, lead: id, batch });
    }

    /// The database runs the batch, whatever became of its sender. A broken connection leaves the sender
    /// unsure whether it committed.
    pub(super) fn arrive(&mut self, node: usize, id: u64, batch: Batch) {
        let unknown = !self.calm && self.rng.range(0, 999) < self.plan.unknown_commits;
        let lands = !unknown || self.rng.chance(50);
        let ok = lands && self.append(&batch);
        self.stats.unknown_commits += usize::from(unknown);
        let at = (self.now + self.rng.range(1, 5)).max(self.nodes[node].answer_at);
        self.nodes[node].answer_at = at;
        self.at(at, Act::Answer { node, lead: id, ok: (!unknown).then_some(ok) });
    }

    /// Appends through the fence and checks what was written, independently of the fence.
    fn append(&mut self, batch: &Batch) -> bool {
        let (holder, length) = (self.db.epoch, self.db.len());
        if self.db.append(batch.epoch, batch.prev, &batch.facts, self.now).is_err() {
            return false;
        }
        assert_eq!(batch.epoch, holder, "invariant 3: epoch {} wrote while epoch {holder} held the lease", batch.epoch);
        assert_eq!(batch.prev, length, "invariant 3: a batch meant for position {} landed at {length}", batch.prev);
        for seq in length..self.db.len() {
            let fact = &self.db.facts()[seq];
            self.model.apply(seq, fact);
            if let Err(error) = self.mirror.fold(fact) {
                panic!("invariant 4: the journal cannot be folded: {error}");
            }
        }
        if length < self.db.len() {
            self.model.compare(&self.mirror);
        }
        true
    }

    pub(super) fn answer(&mut self, node: usize, id: u64, ok: Option<bool>) {
        let length = self.db.len();
        let this = &mut self.nodes[node];
        let Role::Leader(lead) = &mut this.role else { return };
        if lead.id != id || !this.up {
            return;
        }
        if ok != Some(true) {
            return self.step_down(node);
        }
        let Some((sent_at, effects)) = lead.in_flight.pop_front() else { return };
        lead.renewed = lead.renewed.max(sent_at);
        let idle = lead.in_flight.is_empty() && lead.facts.is_empty();
        // Unless a newer leader wrote meanwhile: this one then learns at its next commit that it is deposed.
        if idle && lead.sent == length {
            assert!(*lead.leader.state() == self.mirror, "invariant 4: the leader's state differs from the journal");
        }
        let handed = idle && lead.handing_off && lead.effects.is_empty();
        self.release(effects);
        if handed {
            self.hand_over(node);
        }
    }

    pub(super) fn release(&mut self, effects: Vec<Out>) {
        for Out { epoch, base, need, session, effect } in effects {
            let committed = need <= self.db.len() && (need == base || self.db.writer(need - 1) == epoch);
            assert!(committed, "invariant 2: {effect:?} of epoch {epoch} went out before its facts were committed");
            self.send_effect(epoch, session, effect);
        }
    }

    /// A deposed or doubtful leader forgets everything and starts over from the journal.
    fn step_down(&mut self, node: usize) {
        self.nodes[node].role = Role::Standby { state: State::default(), applied: 0 };
    }

    /// A planned hand-off: stop taking input, commit what is pending, then free the lease.
    pub(super) fn hand_off(&mut self, node: usize) {
        let Role::Leader(lead) = &mut self.nodes[node].role else { return };
        lead.handing_off = true;
        let id = lead.id;
        self.after(0, Act::Flush { node, lead: id });
    }

    /// The node whose clock is furthest behind takes over at once if it can: its clock may be behind the journal's
    /// last fact, the case invariant 11 is about.
    fn hand_over(&mut self, node: usize) {
        let Role::Leader(lead) = &self.nodes[node].role else { return };
        let (epoch, state, applied) = (lead.epoch, lead.leader.state().clone(), lead.sent);
        self.db.release(epoch, self.now);
        self.nodes[node].role = Role::Standby { state, applied };
        let next = (0..self.nodes.len()).filter(|&other| other != node).min_by_key(|&other| self.nodes[other].skew);
        if let Some(next) = next.filter(|&next| self.nodes[next].up && self.nodes[next].frozen_until <= self.now) {
            self.take_over(next);
        }
    }

    pub(super) fn crash_node(&mut self, node: usize, down: Ms) {
        let this = &mut self.nodes[node];
        if !this.up {
            return;
        }
        this.up = false;
        this.life += 1;
        this.frozen_until = 0;
        this.role = Role::Standby { state: State::default(), applied: 0 };
        self.after(down, Act::NodeUp(node));
    }

    pub(super) fn node_up(&mut self, node: usize) {
        let this = &mut self.nodes[node];
        this.up = true;
        this.life += 1;
        let life = this.life;
        self.after(0, Act::Poll { node, life });
    }

    pub(super) fn poll(&mut self, node: usize, life: u64) {
        let this = &self.nodes[node];
        if !this.up || this.life != life {
            return;
        }
        self.after(this.lag, Act::Poll { node, life });
        let clock = self.clock(node);
        match &mut self.nodes[node].role {
            Role::Leader(lead) => {
                // It has not renewed within a lease by its own clock: another node may lead by now.
                if clock - lead.renewed >= LEASE {
                    return self.step_down(node);
                }
                if clock - lead.last_sent >= IDLE && !lead.flushing {
                    lead.flushing = true;
                    let id = lead.id;
                    self.after(0, Act::Flush { node, lead: id });
                }
            }
            Role::Standby { state, applied } => {
                // It reads at most a page of the tail at a time, so it may lag behind.
                let page = self.rng.range(1, 200) as usize;
                let end = self.db.len().min(*applied + page);
                if catch_up(state, applied, &self.db.facts()[..end]) {
                    if end == self.db.len() {
                        assert!(*state == self.mirror, "invariant 4: a standby's fold differs from the reference fold");
                    } else if self.rng.chance(5) {
                        let mut reference = State::default();
                        let mut folded = 0;
                        catch_up(&mut reference, &mut folded, &self.db.facts()[..end]);
                        assert!(
                            *state == reference,
                            "invariant 4: a standby's fold of {end} facts differs from a fresh one"
                        );
                    }
                }
                if self.now > self.db.expires_at {
                    self.take_over(node);
                }
            }
        }
    }

    fn take_over(&mut self, node: usize) {
        let Some((epoch, length)) = self.db.take_over(node, self.now) else { return };
        let Role::Standby { state, applied } = &mut self.nodes[node].role else { return };
        catch_up(state, applied, &self.db.facts()[..length]);
        let state = std::mem::take(state);
        // The mirror has folded every fact from the first, in one pass.
        assert!(state == self.mirror, "invariant 4: a new leader's state differs from the full fold");
        let clock = self.clock(node);
        let leader = Leader::take_over(state, epoch, self.rng.next(), clock);
        self.leads += 1;
        self.stats.takeovers += 1;
        let lead = Lead {
            id: self.leads,
            leader,
            epoch,
            base: length,
            sent: length,
            facts: Vec::new(),
            effects: Vec::new(),
            flushing: false,
            in_flight: VecDeque::new(),
            sessions: BTreeMap::new(),
            code: BTreeSet::new(),
            renewed: clock,
            last_sent: clock,
            tick_at: None,
            handing_off: false,
        };
        self.nodes[node].role = Role::Leader(Box::new(lead));
        // Whatever came due while no one led is decided at once, by the new leader's clock.
        self.feed(node, Input::Tick);
    }

    /// What an agent says reaches the leadership it is connected to, through that connection only.
    pub(super) fn core_hears(&mut self, node: usize, id: u64, agent: String, session: u64, up: Up) {
        let Some(lead) = self.lead_mut(node, id) else { return };
        let (current, open) = lead.sessions.get(&agent).copied().unwrap_or((0, false));
        let input = match up {
            // A connection opens with this message, once: a copy or a late one opens nothing.
            Up::Hello { pool, capacity, code, attempts } if session > current => {
                lead.sessions.insert(agent.clone(), (session, true));
                // Without `code` it is an agent from before the features, which says nothing, or a newer one.
                let silent = !code && Self::slot(&agent) % 2 == 1;
                let build = Build { protocol: 2, features: ["unknown".to_owned()].into() };
                let mut build = if silent { Build::default() } else { build };
                if code {
                    build.features.insert("code".to_owned());
                    lead.code.insert(agent.clone());
                } else {
                    lead.code.remove(&agent);
                }
                Input::AgentUp { agent, pool, capacity, build, attempts }
            }
            _ if session != current || !open => return,
            Up::Hello { .. } => return,
            Up::Accepted(token) => Input::Accepted { agent, token },
            Up::AskStart(token) => Input::AskStart { agent, token },
            Up::Renew(token, seq) => Input::Renew { agent, token, seq },
            Up::Result(token, outcome) => Input::Result { agent, token, outcome },
        };
        self.feed(node, input);
    }

    /// Closes the connection, even one whose first message is still on its way: nothing of it arrives later.
    pub(super) fn connection_broke(&mut self, node: usize, id: u64, agent: String, session: u64) {
        let Some(lead) = self.lead_mut(node, id) else { return };
        if lead.sessions.get(&agent).is_none_or(|&(current, _)| session >= current) {
            lead.sessions.insert(agent.clone(), (session, false));
            self.feed(node, Input::AgentCut { agent });
        }
    }
}

/// Folds the facts after `applied`. True when there were any.
fn catch_up(state: &mut State, applied: &mut usize, facts: &[Fact]) -> bool {
    let tail = facts.get(*applied..).unwrap_or_default();
    for fact in tail {
        if let Err(error) = state.fold(fact) {
            panic!("invariant 4: a standby cannot fold the journal: {error}");
        }
    }
    *applied += tail.len();
    !tail.is_empty()
}
