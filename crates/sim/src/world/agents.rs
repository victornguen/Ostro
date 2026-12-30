//! Agents, written from the protocol and not from the core: prepare on an assignment and say so, run user code
//! only on `Start`, discard what is not started in time, renew, kill a task whose lease ran out, keep a result
//! until it is settled, and report every attempt on reconnecting. An agent drops messages of an epoch older than
//! the highest it has seen.

use std::collections::{BTreeMap, BTreeSet};

use ostro_core::fact::Token;
use ostro_core::leader::{Effect, Outcome, Phase};

use super::{Act, SECOND, World, flows};
use crate::db::Ms;

/// A prepared attempt that gets no `Start` this long after it was accepted is discarded.
const ACCEPT_DEADLINE: Ms = 10 * SECOND;
/// An agent that accepted and heard nothing asks again this often.
const ASK_AGAIN: Ms = 3 * SECOND;
/// A result is sent again this often until it is settled.
const RESEND: Ms = 5 * SECOND;
/// An agent checks its connection this often.
const CHECK: Ms = SECOND;
/// The stated assumption the core's safety rests on: a process an agent kills is gone within this long after the
/// kill. An agent kills when the lease ends, so the process is gone 30 s after the lease, and the core waits its
/// margin of 60 s past the lease before it starts another attempt, which leaves room for clock skew. After a freeze
/// the agent kills when its machine wakes, so the process is gone 30 s after the wake, which may be past the margin:
/// the overrun the design accepts. The world checks both. Plans draw kill times up to this and no longer.
pub(super) const KILL_WITHIN: Ms = 30 * SECOND;

/// What an agent says to the leadership it is connected to.
#[derive(Debug, Clone)]
pub(super) enum Up {
    Hello {
        pool: String,
        capacity: u32,
        /// Whether it has the feature that packed code needs.
        code: bool,
        attempts: Vec<(Token, Phase)>,
    },
    Accepted(Token),
    AskStart(Token),
    /// The number lets the agent tell which renewal an acknowledgement answers.
    Renew(Token, u64),
    Result(Token, Outcome),
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Timer {
    Prepared,
    AskStart,
    Discard,
    Ends,
    Renew,
    Deadline,
    Dead,
    Resend,
}

pub(super) struct Agent {
    slot: usize,
    /// A new machine in its place gets a new name.
    generation: u32,
    /// Changes on every crash, so the timers of an earlier life stop.
    life: u64,
    pool: String,
    capacity: u32,
    /// Its build runs packed code.
    code: bool,
    alive: bool,
    pub frozen_until: Ms,
    cut_until: Ms,
    /// Acknowledgements of renewals reach it this late until then.
    pub slow_acks_until: Ms,
    /// What it sends is lost until then.
    pub mute_until: Ms,
    conn: Option<(usize, u64)>,
    /// Never reused, so the leader can close older connections.
    session: u64,
    renewals: u64,
    /// Renewals sent and not acknowledged: the attempt and when it was sent.
    unanswered: BTreeMap<u64, (Token, Ms)>,
    // On disk: a crash keeps these unless the machine is replaced.
    max_epoch: i64,
    /// Every attempt it ever prepared: one is never prepared twice.
    seen: BTreeSet<Token>,
    attempts: BTreeMap<Token, Attempt>,
}

struct Attempt {
    lease: Ms,
    /// Only an agent of a build that runs packed code may start it.
    packed: bool,
    stage: Stage,
}

#[derive(Debug)]
enum Stage {
    Preparing,
    Prepared {
        accepted_at: Ms,
    },
    /// User code runs. The lease runs from `term`: when `Accepted` or the latest acknowledged renewal was sent.
    /// `asked` is when the latest renewal was sent.
    Running {
        term: Ms,
        asked: Ms,
    },
    /// Killed, but the process takes a while to stop. Its result is a failure when the core asked for the kill.
    /// `overrun` is when its machine woke up from a freeze after the lease had run out: the process went on until
    /// the agent could kill it.
    Dying {
        report: bool,
        overrun: Option<Ms>,
    },
    Finished(Outcome),
}

impl Agent {
    pub fn new(slot: usize, pool: &str, capacity: u32, code: bool) -> Self {
        Self {
            slot,
            generation: 0,
            life: 0,
            pool: pool.to_owned(),
            capacity,
            code,
            alive: false,
            frozen_until: 0,
            cut_until: 0,
            slow_acks_until: 0,
            mute_until: 0,
            conn: None,
            session: 0,
            renewals: 0,
            unanswered: BTreeMap::new(),
            max_epoch: 0,
            seen: BTreeSet::new(),
            attempts: BTreeMap::new(),
        }
    }

    fn name(&self) -> String {
        format!("a{}.{}", self.slot, self.generation)
    }

    /// Its user code runs now. With `overruns`, also the processes that outlived their lease in a freeze.
    fn runs(&self, now: Ms, overruns: bool) -> impl Iterator<Item = Token> + '_ {
        let awake = self.alive && self.frozen_until <= now;
        let running = self.attempts.iter().filter(move |(_, a)| match a.stage {
            Stage::Running { .. } | Stage::Dying { overrun: None, .. } => true,
            Stage::Dying { overrun: Some(_), .. } => overruns,
            _ => false,
        });
        running.filter(move |_| awake).map(|(token, _)| *token)
    }
}

impl World {
    /// Every attempt whose user code runs at this instant, but for the overruns after a freeze: the design accepts
    /// those as a known limit, bounded below.
    pub(super) fn running(&self) -> impl Iterator<Item = Token> + '_ {
        self.agents.iter().flat_map(|agent| agent.runs(self.now, false))
    }

    /// The agent that runs the most user code now, the first of them on a tie.
    pub(super) fn busiest_agent(&self) -> usize {
        let load = |agent: &usize| self.agents[*agent].runs(self.now, false).count();
        (0..self.agents.len()).rev().max_by_key(load).unwrap_or_default()
    }

    /// The overrun the checks of invariants 6 and 9 leave out is bounded: no process outlives its machine's wake
    /// by more than `KILL_WITHIN`, whatever its agent does.
    pub(super) fn check_overruns(&self) {
        for agent in self.agents.iter().filter(|agent| agent.alive) {
            for (token, attempt) in &agent.attempts {
                if let Stage::Dying { overrun: Some(woke), .. } = attempt.stage {
                    let lasted = self.now - woke;
                    assert!(lasted <= KILL_WITHIN, "invariant 6: {token:?} ran on {lasted} ms after its machine woke");
                }
            }
        }
    }

    /// Every attempt whose user code runs at this instant.
    pub(super) fn all_running(&self) -> impl Iterator<Item = Token> + '_ {
        self.agents.iter().flat_map(|agent| agent.runs(self.now, true))
    }

    fn agent_act(&mut self, agent: usize, delay: Ms, token: Token, timer: Timer) {
        let life = self.agents[agent].life;
        self.after(delay, Act::AgentTimer { agent, life, token, timer });
    }

    /// To the leadership it is connected to, if the connection is up.
    fn say(&mut self, agent: usize, up: Up) {
        let this = &self.agents[agent];
        let Some((node, lead)) = this.conn.filter(|_| this.cut_until.max(this.mute_until) <= self.now) else { return };
        let (name, session) = (this.name(), this.session);
        let [mut first, second] = self.copies();
        // Opening a connection is a handshake: the agent sees it fail and tries again, so it is not lost.
        if first.is_none() && matches!(up, Up::Hello { .. }) {
            first = Some(self.rng.range(1, 50));
        }
        if let Some(delay) = second {
            self.after(delay, Act::ToCore { node, lead, agent: name.clone(), session, up: up.clone() });
        }
        if let Some(delay) = first {
            self.after(delay, Act::ToCore { node, lead, agent: name, session, up });
        }
    }

    /// Simulated names are `a<slot>.<generation>`.
    pub(super) fn slot(name: &str) -> usize {
        let slot = name.get(1..).and_then(|rest| rest.split('.').next()).and_then(|slot| slot.parse().ok());
        slot.expect("simulated agent names start with their slot")
    }

    pub(super) fn addressee(effect: &Effect) -> &String {
        match effect {
            Effect::Assign { agent, .. }
            | Effect::Start { agent, .. }
            | Effect::Abandon { agent, .. }
            | Effect::Renewed { agent, .. }
            | Effect::Kill { agent, .. }
            | Effect::Settled { agent, .. } => agent,
        }
    }

    /// Sends an effect to the agent it names, on the connection it was decided for.
    pub(super) fn send_effect(&mut self, epoch: i64, session: u64, effect: Effect) {
        let name = Self::addressee(&effect).clone();
        let agent = Self::slot(&name);
        let [mut first, mut second] = self.copies();
        if matches!(effect, Effect::Renewed { .. }) && self.agents[agent].slow_acks_until > self.now {
            first = first.map(|_| self.rng.range(60, 120) * SECOND);
            second = second.map(|_| self.rng.range(60, 120) * SECOND);
        }
        if let Some(delay) = second {
            self.after(delay, Act::ToAgent { agent, name: name.clone(), session, epoch, effect: effect.clone() });
        }
        if let Some(delay) = first {
            self.after(delay, Act::ToAgent { agent, name, session, epoch, effect });
        }
    }

    pub(super) fn agent_hears(&mut self, agent: usize, name: &str, session: u64, epoch: i64, effect: Effect) {
        let this = &mut self.agents[agent];
        if !this.alive || this.name() != name || this.cut_until > self.now || epoch < this.max_epoch {
            return;
        }
        // It was for another connection, maybe of another build: nothing of that comes out of this one.
        if this.conn.is_none() || this.session != session {
            let packed = matches!(&effect, Effect::Assign { work, .. } if flows::is_packed(&work.image));
            self.stats.outlived += usize::from(packed && !this.code && this.conn.is_some());
            return;
        }
        this.max_epoch = epoch;
        match effect {
            Effect::Assign { token, work, .. } => {
                let expected = self.model.inputs(token);
                assert!(
                    work.inputs == expected,
                    "invariant 4: {token:?} was given other inputs than the journal holds"
                );
                if !this.seen.insert(token) {
                    // Its `Accepted` may have been lost.
                    if matches!(this.attempts.get(&token).map(|a| &a.stage), Some(Stage::Prepared { .. })) {
                        self.say(agent, Up::Accepted(token));
                    }
                    return;
                }
                let packed = flows::is_packed(&work.image);
                assert!(this.code || !packed, "packed code reached an agent that cannot run it: {token:?}");
                this.attempts.insert(token, Attempt { lease: work.lease_ms, packed, stage: Stage::Preparing });
                let prepare = self.rng.range(1, 500);
                self.agent_act(agent, prepare, token, Timer::Prepared);
            }
            Effect::Start { token, .. } => {
                let Some(&Stage::Prepared { accepted_at }) = this.attempts.get(&token).map(|a| &a.stage) else {
                    return;
                };
                // Too late: the core may have given up on it. A frozen agent finds this out only now.
                if self.now >= accepted_at + ACCEPT_DEADLINE {
                    this.attempts.remove(&token);
                } else {
                    self.start(agent, token, accepted_at);
                }
            }
            Effect::Abandon { token, .. } => {
                if matches!(
                    this.attempts.get(&token).map(|a| &a.stage),
                    Some(Stage::Preparing | Stage::Prepared { .. })
                ) {
                    this.attempts.remove(&token);
                }
            }
            Effect::Renewed { token, seq, .. } => {
                let Some((renewed, sent)) = this.unanswered.remove(&seq) else { return };
                if let Some(Attempt { stage: Stage::Running { term, .. }, .. }) = this.attempts.get_mut(&token)
                    && renewed == token
                {
                    *term = (*term).max(sent);
                }
            }
            Effect::Kill { token, .. } => match this.attempts.get(&token).map(|a| &a.stage) {
                Some(Stage::Preparing | Stage::Prepared { .. }) => self.finish(agent, token, failed()),
                Some(Stage::Running { .. }) => self.kill(agent, token, true),
                _ => {}
            },
            Effect::Settled { token, .. } => {
                if matches!(this.attempts.get(&token).map(|a| &a.stage), Some(Stage::Finished(_))) {
                    this.attempts.remove(&token);
                }
            }
        }
    }

    fn start(&mut self, agent: usize, token: Token, accepted_at: Ms) {
        assert!(self.model.committed_running(token), "invariant 5: {token:?} started before its start was committed");
        let code = self.agents[agent].code;
        let Some(attempt) = self.agents[agent].attempts.get_mut(&token) else { return };
        assert!(code || !attempt.packed, "packed code started on an agent that cannot run it: {token:?}");
        // The first term counts from `Accepted`: the core cannot have started it any earlier.
        attempt.stage = Stage::Running { term: accepted_at, asked: accepted_at };
        let lease = attempt.lease;
        self.model.started.insert(token);
        self.check_running(token);
        let lasts = if self.rng.chance(90) {
            self.rng.range(10, 5 * SECOND)
        } else {
            self.rng.range(10, self.plan.longest_task)
        };
        self.agent_act(agent, lasts, token, Timer::Ends);
        self.agent_act(agent, renew_check(lease), token, Timer::Renew);
        self.agent_act(agent, (accepted_at + lease - self.now).max(0), token, Timer::Deadline);
    }

    /// Stops the process. It takes a while to die.
    fn kill(&mut self, agent: usize, token: Token, report: bool) {
        let Some(attempt) = self.agents[agent].attempts.get_mut(&token) else { return };
        attempt.stage = Stage::Dying { report, overrun: None };
        let takes = self.rng.range(0, self.plan.longest_kill);
        self.agent_act(agent, takes, token, Timer::Dead);
    }

    fn finish(&mut self, agent: usize, token: Token, outcome: Outcome) {
        let Some(attempt) = self.agents[agent].attempts.get_mut(&token) else { return };
        attempt.stage = Stage::Finished(outcome.clone());
        self.model.reported.insert(token, outcome.clone());
        self.say(agent, Up::Result(token, outcome));
        self.agent_act(agent, RESEND, token, Timer::Resend);
    }

    pub(super) fn agent_timer(&mut self, agent: usize, life: u64, token: Token, timer: Timer) {
        let now = self.now;
        let this = &mut self.agents[agent];
        if !this.alive || this.life != life {
            return;
        }
        let Some(attempt) = this.attempts.get_mut(&token) else { return };
        match (timer, &attempt.stage) {
            (Timer::Prepared, Stage::Preparing) => {
                attempt.stage = Stage::Prepared { accepted_at: now };
                self.say(agent, Up::Accepted(token));
                self.agent_act(agent, ASK_AGAIN, token, Timer::AskStart);
                self.agent_act(agent, ACCEPT_DEADLINE, token, Timer::Discard);
            }
            (Timer::AskStart, Stage::Prepared { .. }) => {
                self.say(agent, Up::AskStart(token));
                self.agent_act(agent, ASK_AGAIN, token, Timer::AskStart);
            }
            (Timer::Discard, Stage::Prepared { accepted_at }) if now >= accepted_at + ACCEPT_DEADLINE => {
                this.attempts.remove(&token);
            }
            (Timer::Ends, Stage::Running { .. }) => {
                let outcome = flows::outcome(&mut self.rng, token, self.model.spec(token));
                self.model.own.insert(token, outcome.clone());
                self.finish(agent, token, outcome);
            }
            // Every quarter lease, and sooner while the latest renewal is unanswered.
            (Timer::Renew, &Stage::Running { term, asked }) => {
                let lease = attempt.lease;
                if now - asked >= lease / 4 || (term < asked && now - asked >= ASK_AGAIN) {
                    let up = self.renewal(agent, token);
                    self.say(agent, up);
                }
                self.agent_act(agent, renew_check(lease), token, Timer::Renew);
            }
            (Timer::Deadline, &Stage::Running { term, .. }) => {
                let end = term + attempt.lease;
                if now >= end {
                    self.stats.self_kills += 1;
                    self.kill(agent, token, false);
                } else {
                    self.agent_act(agent, end - now, token, Timer::Deadline);
                }
            }
            (Timer::Dead, &Stage::Dying { report, .. }) => self.dead(agent, token, report),
            (Timer::Resend, Stage::Finished(outcome)) => {
                let outcome = outcome.clone();
                self.say(agent, Up::Result(token, outcome));
                self.agent_act(agent, RESEND, token, Timer::Resend);
            }
            _ => {}
        }
    }

    fn dead(&mut self, agent: usize, token: Token, report: bool) {
        let this = &mut self.agents[agent];
        this.unanswered.retain(|_, (renewed, _)| *renewed != token);
        if report {
            self.finish(agent, token, failed());
        } else {
            this.attempts.remove(&token);
        }
    }

    /// Keeps the agent connected to whoever leads.
    pub(super) fn agent_tick(&mut self, agent: usize, life: u64) {
        let this = &self.agents[agent];
        if !this.alive || this.life != life {
            return;
        }
        let (cut, conn) = (this.cut_until.max(this.mute_until) > self.now, this.conn);
        self.after(CHECK, Act::AgentTick { agent, life });
        let target = self.current_lead();
        if cut || target.is_none() || conn == target {
            return;
        }
        let this = &mut self.agents[agent];
        this.conn = target;
        this.session += 1;
        let phase = |stage: &Stage| match stage {
            Stage::Preparing | Stage::Prepared { .. } => Phase::Prepared,
            Stage::Running { .. } | Stage::Dying { .. } => Phase::Running,
            Stage::Finished(_) => Phase::Finished,
        };
        let attempts = this.attempts.iter().map(|(token, a)| (*token, phase(&a.stage))).collect();
        let hello = Up::Hello { pool: this.pool.clone(), capacity: this.capacity, code: this.code, attempts };
        self.say(agent, hello);
        // Results go again, and leases are renewed at once: they may have run down while it had no leader.
        let (mut results, mut running) = (Vec::new(), Vec::new());
        for (token, attempt) in &self.agents[agent].attempts {
            match &attempt.stage {
                Stage::Finished(outcome) => results.push(Up::Result(*token, outcome.clone())),
                Stage::Running { .. } => running.push(*token),
                _ => {}
            }
        }
        for up in results {
            self.say(agent, up);
        }
        for token in running {
            let up = self.renewal(agent, token);
            self.say(agent, up);
        }
    }

    /// A renewal, remembered with when it was sent.
    fn renewal(&mut self, agent: usize, token: Token) -> Up {
        let this = &mut self.agents[agent];
        if let Some(Attempt { stage: Stage::Running { asked, .. }, .. }) = this.attempts.get_mut(&token) {
            *asked = self.now;
        }
        this.renewals += 1;
        this.unanswered.insert(this.renewals, (token, self.now));
        Up::Renew(token, this.renewals)
    }

    pub(super) fn agent_back(&mut self, agent: usize) {
        let this = &mut self.agents[agent];
        this.alive = true;
        let life = this.life;
        let finished: Vec<Token> =
            this.attempts.iter().filter(|(_, a)| matches!(a.stage, Stage::Finished(_))).map(|(t, _)| *t).collect();
        for token in finished {
            self.agent_act(agent, RESEND, token, Timer::Resend);
        }
        self.after(0, Act::AgentTick { agent, life });
    }

    /// Its processes die with it, and it comes back later.
    pub(super) fn crash_agent(&mut self, agent: usize) {
        if !self.agents[agent].alive {
            return;
        }
        let new_machine = self.rng.chance(50);
        self.stop_agent(agent, new_machine);
        let mut back = self.rng.range(1, 300) * SECOND;
        // It may come back with another build, under the same name or as a new machine, and half the time at once, as
        // where agents are replaced one by one: what the core sent to the build before is then still open.
        if self.plan.packed && agent >= self.plan.pools {
            self.agents[agent].code = self.rng.chance(50);
            if self.rng.chance(50) {
                back = self.rng.range(1, 5) * SECOND;
            }
        }
        self.after(back, Act::AgentBack(agent));
    }

    /// Just as it is assigned packed code, its place and name go to a build that does not run it. What waits for a
    /// commit or is on its way must not reach that one.
    pub(super) fn downgrade_agent(&mut self, agent: usize) {
        if !self.agents[agent].alive || agent < self.plan.pools {
            return;
        }
        self.stop_agent(agent, false);
        self.agents[agent].code = false;
        let back = self.rng.range(1, 30);
        self.after(back, Act::AgentBack(agent));
    }

    /// The disk survives, unless the machine is a new one.
    fn stop_agent(&mut self, agent: usize, new_machine: bool) {
        let this = &mut self.agents[agent];
        let (name, conn, session) = (this.name(), this.conn, this.session);
        this.alive = false;
        this.life += 1;
        this.conn = None;
        this.frozen_until = 0;
        this.unanswered.clear();
        if new_machine {
            this.generation += 1;
            self.model.replaced.extend(this.attempts.keys().copied());
            this.attempts.clear();
            this.seen.clear();
            this.max_epoch = 0;
            // Only the cluster watcher can say for sure that it is gone, and it does not always.
            if self.rng.chance(70) {
                let noticed = self.rng.range(1, 300) * SECOND;
                self.after(noticed, Act::Gone(name.clone()));
            }
        } else {
            // Its records survive on disk: an attempt that was running is reported failed once it is back, and not
            // as the task's doing.
            for (token, attempt) in &mut self.agents[agent].attempts {
                if matches!(attempt.stage, Stage::Running { .. } | Stage::Dying { .. }) {
                    attempt.stage = Stage::Finished(restarted());
                    self.model.reported.insert(*token, restarted());
                }
            }
            self.agents[agent].attempts.retain(|_, a| matches!(a.stage, Stage::Finished(_)));
        }
        self.broke(name, conn, session);
    }

    /// The whole machine stops, its processes too, and later goes on where it was.
    pub(super) fn freeze_agent(&mut self, agent: usize, lasts: Ms) {
        let this = &mut self.agents[agent];
        if !this.alive || this.frozen_until > self.now {
            return;
        }
        this.frozen_until = self.now + lasts;
        // A process that overran its lease is paused too: the freeze does not count towards its overrun.
        for attempt in this.attempts.values_mut() {
            if let Stage::Dying { overrun: Some(woke), .. } = &mut attempt.stage {
                *woke += lasts;
            }
        }
        let life = this.life;
        self.after(lasts, Act::AgentWakes { agent, life });
    }

    /// The agent and its processes wake together, so what outlived its lease runs on until the agent kills it: the
    /// overrun the design accepts after a freeze. A process killed before the freeze is gone by now.
    pub(super) fn agent_wakes(&mut self, agent: usize, life: u64) {
        let now = self.now;
        let this = &mut self.agents[agent];
        if !this.alive || this.life != life {
            return;
        }
        let mut dead = Vec::new();
        let mut expired = Vec::new();
        let mut going_on = Vec::new();
        for (token, attempt) in &this.attempts {
            match attempt.stage {
                Stage::Running { term, .. } if now >= term + attempt.lease => expired.push(*token),
                Stage::Dying { report, overrun: None } => dead.push((*token, report)),
                Stage::Running { .. } => going_on.push(*token),
                _ => {}
            }
        }
        for (token, report) in dead {
            self.dead(agent, token, report);
        }
        for token in expired {
            self.stats.self_kills += 1;
            self.stats.overruns += 1;
            self.kill(agent, token, false);
            if let Some(attempt) = self.agents[agent].attempts.get_mut(&token) {
                attempt.stage = Stage::Dying { report: false, overrun: Some(now) };
            }
        }
        for token in going_on {
            self.check_running(token);
        }
    }

    /// The network between the agent and the core is gone for a while; its tasks run on.
    pub(super) fn cut_agent(&mut self, agent: usize, lasts: Ms) {
        let this = &mut self.agents[agent];
        if !this.alive {
            return;
        }
        let (name, conn, session) = (this.name(), this.conn.take(), this.session);
        this.cut_until = this.cut_until.max(self.now + lasts);
        self.broke(name, conn, session);
    }

    /// The leader notices a broken connection at once, or when its keepalive gives up.
    fn broke(&mut self, agent: String, conn: Option<(usize, u64)>, session: u64) {
        let Some((node, lead)) = conn else { return };
        let noticed = if self.rng.chance(50) { self.rng.range(0, 50) } else { self.rng.range(1, 60) * SECOND };
        self.after(noticed, Act::Broke { node, lead, agent, session });
    }
}

/// How often an agent looks whether a running attempt needs a renewal.
fn renew_check(lease: Ms) -> Ms {
    (lease / 4).min(ASK_AGAIN)
}

/// A killed attempt reports this, so a cancelling task learns that it stopped.
fn failed() -> Outcome {
    Outcome::Failure { retry: false, infra: false, reason: "killed on the core's order".into() }
}

/// What a restarted agent reports for an attempt that was running when it stopped.
fn restarted() -> Outcome {
    Outcome::Failure { retry: true, infra: true, reason: "its agent ended while it ran".into() }
}
