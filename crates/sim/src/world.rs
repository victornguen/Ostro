use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::sync::Arc;

use ostro_core::Core;
use ostro_core::graph::{Dag, FORMAT, Graph, Length, Mode, Task};
use ostro_core::model::{AttemptId, Change, Effect, Event, Ms, Outcome, PoolRow, RunId, RunKind, Start, TaskKey};
use ostro_core::schedule::Schedule;
use ostro_core::trigger::TriggerRule;

use crate::db::Db;
use crate::rng::Rng;

const SECOND: Ms = 1000;
const MINUTE: Ms = 60 * SECOND;
/// 2026-01-01, so dates in failures are readable.
const START: Ms = 1_767_225_600_000;
const HEARTBEAT: Ms = 5 * SECOND;
/// The agent stops its tasks this long after the last heartbeat that the core confirmed.
const STOP_AFTER: Ms = 10 * MINUTE;
const LEASE: Ms = 10 * SECOND;
const RENEW: Ms = 3 * SECOND;
const BATCH: Ms = 10;
/// The version without a schedule that every DAG gets when the faults stop.
const LAST: &str = "last";

/// What may go wrong, in percent or as an upper bound.
#[derive(Debug, Clone)]
pub struct Plan {
    pub nodes: usize,
    pub agents: usize,
    pub chaos_for: Ms,
    /// Mean time between faults, or none at all.
    pub fault_every: Option<Ms>,
    pub duplicate: i64,
    pub slow_message: i64,
    pub longest_delay: Ms,
    /// All cores go down at this moment for this long.
    pub outage: Option<(Ms, Ms)>,
    pub tasks_last: (Ms, Ms),
}

impl Plan {
    pub fn chaos(seed: u64) -> Self {
        let mut rng = Rng::new(seed ^ 0x5eed);
        Self {
            nodes: 3,
            agents: rng.range(1, 4) as usize,
            chaos_for: rng.range(5, 60) * MINUTE,
            fault_every: Some(rng.range(20, 600) * SECOND),
            duplicate: rng.range(0, 20),
            slow_message: rng.range(0, 10),
            longest_delay: rng.range(1, 15 * 60) * SECOND,
            outage: None,
            tasks_last: (10, rng.range(1, 900) * SECOND),
        }
    }

    pub fn calm() -> Self {
        Self {
            nodes: 3,
            agents: 3,
            chaos_for: 30 * MINUTE,
            fault_every: None,
            duplicate: 0,
            slow_message: 0,
            longest_delay: SECOND,
            outage: None,
            tasks_last: (10, 20 * MINUTE),
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct Stats {
    pub runs: usize,
    pub results: usize,
    pub takeovers: i64,
    pub commits: usize,
    pub refused_commits: usize,
    pub agent_crashes: usize,
    pub self_stops: usize,
    pub late_starts_refused: usize,
    pub rejected_results: usize,
    pub lost_attempts: usize,
    /// A hash of the final journal, so that two runs of one seed can be compared; over many seeds, their XOR.
    pub journal: u64,
}

impl Stats {
    pub fn add(&mut self, other: &Self) {
        self.runs += other.runs;
        self.results += other.results;
        self.takeovers += other.takeovers;
        self.commits += other.commits;
        self.refused_commits += other.refused_commits;
        self.agent_crashes += other.agent_crashes;
        self.self_stops += other.self_stops;
        self.late_starts_refused += other.late_starts_refused;
        self.rejected_results += other.rejected_results;
        self.lost_attempts += other.lost_attempts;
        self.journal ^= other.journal;
    }
}

#[derive(Debug, Clone)]
enum Up {
    Hello { group: String, capacity: u32, seq: u64, known: Vec<AttemptId> },
    Heartbeat(u64),
    Started(TaskKey, AttemptId),
    Finished(TaskKey, AttemptId, Outcome),
    Cut,
}

#[derive(Debug, Clone)]
enum Act {
    /// A core's timer or its batch window.
    Flush(usize),
    /// The database has received a batch. If its sender died meanwhile, `made_it` says whether it landed.
    Committed {
        node: usize,
        life: u64,
        batch: Batch,
        made_it: bool,
    },
    Renew(usize),
    NodeUp(usize),
    ToCore {
        node: usize,
        agent: usize,
        life: u64,
        up: Up,
    },
    ToAgent {
        agent: usize,
        life: u64,
        effect: Effect,
    },
    Beat {
        agent: usize,
        life: u64,
    },
    TaskEnds {
        agent: usize,
        life: u64,
        attempt: AttemptId,
    },
    AgentUp(usize),
    Reconnect {
        agent: usize,
        life: u64,
    },
    /// Kubernetes confirms that this worker is gone.
    Gone {
        agent: usize,
        life: u64,
    },
    Fault,
    Calm,
}

#[derive(Default)]
struct Node {
    up: bool,
    /// Changes with every restart, so acts of an earlier life are ignored.
    life: u64,
    stalled_until: Ms,
    active: Option<Active>,
}

#[derive(Debug, Clone)]
struct Batch {
    epoch: i64,
    changes: Vec<Change>,
    effects: Vec<Effect>,
}

struct Active {
    core: Core,
    epoch: i64,
    renewed_at: Ms,
    changes: Vec<Change>,
    effects: Vec<Effect>,
    /// A batch is being written: what follows waits until the commit is confirmed.
    writing: bool,
}

struct Agent {
    alive: bool,
    life: u64,
    group: String,
    capacity: u32,
    node: usize,
    seq: u64,
    sent: BTreeMap<u64, Ms>,
    /// When the last heartbeat that the core confirmed was sent.
    proven: Ms,
    cut_until: Ms,
    running: BTreeMap<AttemptId, TaskKey>,
    /// On disk: survives a crash of the agent.
    spool: BTreeMap<AttemptId, (TaskKey, Outcome)>,
    seen: BTreeSet<AttemptId>,
}

pub struct World {
    rng: Rng,
    plan: Plan,
    now: Ms,
    ticket: u64,
    acts: BinaryHeap<Reverse<(Ms, u64)>>,
    pending: BTreeMap<u64, Act>,
    db: Db,
    nodes: Vec<Node>,
    agents: Vec<Agent>,
    dags: Vec<Arc<Dag>>,
    calm: bool,
    stats: Stats,
}

impl World {
    pub fn new(seed: u64, plan: Plan) -> Self {
        let mut rng = Rng::new(seed);
        let dags = (0..rng.range(1, 4)).map(|n| random_dag(&mut rng, n)).collect();
        let agents = (0..plan.agents).map(|n| Agent::new(if n == 0 { 4 } else { rng.range(1, 6) as u32 })).collect();
        let nodes = (0..plan.nodes).map(|_| Node { up: true, ..Node::default() }).collect();
        let mut world = Self {
            rng,
            plan,
            now: START,
            ticket: 0,
            acts: BinaryHeap::new(),
            pending: BTreeMap::new(),
            db: Db::default(),
            nodes,
            agents,
            dags,
            calm: false,
            stats: Stats::default(),
        };
        for node in 0..world.nodes.len() {
            let jitter = world.rng.range(0, SECOND);
            world.after(jitter, Act::Renew(node));
        }
        for agent in 0..world.agents.len() {
            let jitter = world.rng.range(0, 5 * SECOND);
            world.after(jitter, Act::AgentUp(agent));
        }
        if world.plan.fault_every.is_some() || world.plan.outage.is_some() {
            let first = world.plan.outage.map_or(30 * SECOND, |(at, _)| at);
            world.after(first, Act::Fault);
        }
        world.after(world.plan.chaos_for, Act::Calm);
        world
    }

    /// Faults stop after `chaos_for`. Then everything that was started has to finish.
    pub fn run(mut self) -> Stats {
        let limit = START + self.plan.chaos_for + 48 * 60 * MINUTE;
        let mut steps = 0;
        while let Some(Reverse((at, ticket))) = self.acts.pop() {
            steps += 1;
            assert!(steps < 5_000_000, "livelock: {:?} at {at}, {:?}", self.pending.values().next(), self.unfinished());
            assert!(at <= limit, "a run never finished: {:?}", self.unfinished());
            self.now = at;
            let act = self.pending.remove(&ticket).expect("every ticket has an act");
            self.act(act);
            if self.calm && self.db.all_ended(LAST) && self.db.idle() && self.everything_delivered() {
                break;
            }
        }
        self.check_schedules();
        self.stats.runs = self.db.runs.len();
        self.stats.takeovers = self.db.epoch;
        self.stats.lost_attempts = self.db.tasks.values().map(|row| row.losses as usize).sum();
        self.stats.journal = self.db.fingerprint();
        self.stats
    }

    fn unfinished(&self) -> Vec<String> {
        let open = self.db.tasks.values().filter(|row| !row.state.is_final());
        open.take(5).map(|row| format!("{row:?}")).collect()
    }

    fn everything_delivered(&self) -> bool {
        self.nodes.iter().filter_map(|n| n.active.as_ref()).all(|a| a.changes.is_empty() && !a.writing)
    }

    /// Invariant 5, the other half: with catchup no scheduled run is missing either.
    fn check_schedules(&self) {
        // By the version of the runs: the last version of each DAG has no schedule.
        let mut due: BTreeMap<&str, (RunId, Vec<Ms>)> = BTreeMap::new();
        for run in self.db.runs.values().filter(|run| run.kind == RunKind::Scheduled) {
            due.entry(&run.dag_id).or_insert((run.id, Vec::new())).1.push(run.run_after);
        }
        for (run, due) in due.values_mut() {
            let dag = self.db.dag(*run);
            if !dag.graph.catchup {
                continue;
            }
            let schedule = dag.graph.schedule.as_ref().expect("scheduled runs have a schedule");
            due.sort_unstable();
            for pair in due.windows(2) {
                assert_eq!(schedule.after(pair[0]), Some(pair[1]), "invariant 5: a scheduled run is missing");
            }
        }
    }

    fn after(&mut self, delay: Ms, act: Act) {
        self.ticket += 1;
        self.acts.push(Reverse((self.now + delay, self.ticket)));
        self.pending.insert(self.ticket, act);
    }

    fn act(&mut self, act: Act) {
        match act {
            Act::Flush(node) => self.flush(node),
            Act::Committed { node, life, batch, made_it } => self.committed(node, life, batch, made_it),
            Act::Renew(node) => self.renew(node),
            Act::NodeUp(node) => {
                assert!(self.nodes[node].active.is_none(), "a crashed core came back with its memory");
                self.nodes[node].up = true;
            }
            Act::ToCore { node, agent, life, up } => self.core_receives(node, agent, life, up),
            Act::ToAgent { agent, life, effect } => self.agent_receives(agent, life, effect),
            Act::Beat { agent, life } => self.beat(agent, life),
            Act::TaskEnds { agent, life, attempt } => self.task_ends(agent, life, attempt),
            Act::AgentUp(agent) => self.agent_up(agent),
            Act::Reconnect { agent, life } => {
                if self.agents[agent].alive && self.agents[agent].life == life {
                    self.find_core(agent);
                    self.hello(agent);
                }
            }
            Act::Gone { .. } if !(0..self.nodes.len()).any(|node| self.leads(node)) => self.after(SECOND, act),
            Act::Gone { agent, life } => {
                let worker = worker_id(agent, life);
                self.broadcast(Event::WorkerGone { worker });
            }
            Act::Fault => self.fault(),
            // Pausing would not do: a paused DAG leaves its runs unfinished. Without a schedule they finish.
            Act::Calm => {
                if !self.calm {
                    self.calm = true;
                    self.dags = self.dags.iter().map(unscheduled).collect();
                }
                if self.db.all_ended(LAST) {
                    return;
                }
                self.after(SECOND, Act::Calm); // a failover may lose the request, as it may lose any other
                if (0..self.nodes.len()).any(|node| self.leads(node)) {
                    for dag in self.dags.clone() {
                        self.broadcast(Event::PutDag(dag));
                    }
                }
            }
        }
    }

    // --- control plane

    /// Delivers an event from outside the simulation to whichever core is active.
    fn broadcast(&mut self, event: Event) {
        match (0..self.nodes.len()).find(|&n| self.leads(n)) {
            Some(node) => self.feed(node, event),
            None => unreachable!("callers check that somebody leads"),
        }
    }

    fn leads(&self, node: usize) -> bool {
        self.nodes[node].active.as_ref().is_some_and(|active| active.epoch == self.db.epoch)
            && self.nodes[node].stalled_until <= self.now
    }

    fn feed(&mut self, node: usize, event: Event) {
        assert!(self.nodes[node].up, "a crashed core was given an event");
        let Some(active) = &mut self.nodes[node].active else { return };
        let was_idle = active.changes.is_empty() && active.effects.is_empty();
        let output = active.core.handle(event, self.now);
        self.stats.results += usize::from(output.accepted.is_some());
        active.changes.extend(output.changes);
        active.effects.extend(output.effects);
        if was_idle {
            self.after(BATCH, Act::Flush(node));
        }
    }

    fn flush(&mut self, node: usize) {
        if self.nodes[node].stalled_until > self.now {
            let wait = self.nodes[node].stalled_until - self.now;
            return self.after(wait, Act::Flush(node));
        }
        if self.nodes[node].active.as_ref().is_some_and(|a| a.core.next_wakeup().is_some_and(|at| at <= self.now)) {
            self.feed(node, Event::Tick);
        }
        let writing_takes = if self.rng.chance(2) { self.rng.range(20, 3000) } else { self.rng.range(1, 15) };
        let survives = self.rng.chance(50);
        let life = self.nodes[node].life;
        let Some(active) = &mut self.nodes[node].active else { return };
        if active.writing || (active.changes.is_empty() && active.effects.is_empty()) {
            return;
        }
        active.writing = true;
        let batch = Batch {
            epoch: active.epoch,
            changes: std::mem::take(&mut active.changes),
            effects: std::mem::take(&mut active.effects),
        };
        self.after(writing_takes, Act::Committed { node, life, batch, made_it: survives });
    }

    fn committed(&mut self, node: usize, life: u64, batch: Batch, made_it: bool) {
        let now = self.now;
        let sender = &mut self.nodes[node];
        let Some(active) = sender.active.as_mut().filter(|_| sender.life == life) else {
            // The sender died with everything it knew. Whether its last batch landed is up to the database.
            if made_it && !batch.changes.is_empty() {
                let valid = self.db.commit(batch.epoch, &batch.changes);
                self.stats.commits += usize::from(valid);
                self.stats.refused_commits += usize::from(!valid);
            }
            return;
        };
        if sender.stalled_until > now {
            let wait = sender.stalled_until - now;
            return self.after(wait, Act::Committed { node, life, batch, made_it });
        }
        active.writing = false;
        let Batch { epoch, changes, effects } = batch;
        // Without changes there is nothing to commit, but the lease must still be valid by the node's own clock.
        let valid = if changes.is_empty() { now < active.renewed_at + LEASE } else { self.db.commit(epoch, &changes) };
        self.stats.commits += usize::from(valid);
        if !valid {
            self.stats.refused_commits += 1;
            self.nodes[node].active = None; // a fenced core forgets everything and starts over as a standby
            return;
        }
        let settled = active.changes.is_empty();
        if settled && epoch == self.db.epoch && !changes.is_empty() {
            let rebuilt = self.db.load(now);
            let live = self.nodes[node].active.as_ref().expect("still active").core.snapshot();
            assert_eq!(live, rebuilt.snapshot(), "invariant 6: rebuilt state differs from the live one");
        }
        for effect in effects {
            let worker = match &effect {
                Effect::Start { worker, .. }
                | Effect::Stop { worker, .. }
                | Effect::Accepted { worker, .. }
                | Effect::Rejected { worker, .. }
                | Effect::Heard { worker, .. }
                | Effect::Reconnect { worker } => worker,
            };
            let (agent, life) = worker.split_once('.').expect("simulated worker ids have two parts");
            let (agent, life) = (agent.parse().expect("a number"), life.parse().expect("a number"));
            self.send(|effect| Act::ToAgent { agent, life, effect }, effect);
        }
        if self.nodes[node].active.as_ref().is_some_and(|a| !a.changes.is_empty() || !a.effects.is_empty()) {
            self.after(BATCH, Act::Flush(node));
        }
    }

    /// Messages are delayed at random, so they overtake each other. Some arrive twice.
    fn send<T: Clone>(&mut self, act: impl Fn(T) -> Act, message: T) {
        let copies = if self.rng.chance(self.plan.duplicate) { 2 } else { 1 };
        for _ in 0..copies {
            let slow = !self.calm && self.rng.chance(self.plan.slow_message);
            let delay = if slow { self.rng.range(1, self.plan.longest_delay) } else { self.rng.range(1, 50) };
            self.after(delay, act(message.clone()));
        }
    }

    fn renew(&mut self, node: usize) {
        self.after(RENEW / 3, Act::Renew(node));
        if !self.nodes[node].up || self.nodes[node].stalled_until > self.now {
            return;
        }
        let now = self.now;
        match &mut self.nodes[node].active {
            Some(active) if active.epoch == self.db.epoch => {
                active.renewed_at = now;
                self.db.lease_until = now + LEASE;
            }
            Some(_) => self.nodes[node].active = None,
            None if now > self.db.lease_until => {
                self.db.epoch += 1;
                self.db.lease_until = now + LEASE;
                let active = Active {
                    core: self.db.load(now),
                    epoch: self.db.epoch,
                    renewed_at: now,
                    changes: Vec::new(),
                    effects: Vec::new(),
                    writing: false,
                };
                self.nodes[node].active = Some(active);
                self.nodes[node].life += 1;
                for (name, slots) in [("small", 1), ("big", 5)] {
                    self.feed(node, Event::PutPool(PoolRow { name: name.into(), slots }));
                }
                for dag in self.dags.clone() {
                    self.feed(node, Event::PutDag(dag));
                }
            }
            None => return,
        }
        self.after(0, Act::Flush(node));
    }

    // --- agents

    fn core_receives(&mut self, node: usize, agent: usize, life: u64, up: Up) {
        if !self.nodes[node].up {
            return;
        }
        if self.nodes[node].stalled_until > self.now {
            let wait = self.nodes[node].stalled_until - self.now;
            return self.after(wait, Act::ToCore { node, agent, life, up });
        }
        let worker = worker_id(agent, life);
        self.feed(
            node,
            match up {
                Up::Hello { group, capacity, seq, known } => Event::WorkerUp { worker, group, capacity, seq, known },
                Up::Heartbeat(seq) => Event::Heartbeat { worker, seq },
                Up::Started(key, attempt) => Event::Started { key, attempt },
                Up::Finished(key, attempt, outcome) => Event::Finished { worker, key, attempt, outcome },
                Up::Cut => Event::WorkerCut { worker },
            },
        );
    }

    fn say(&mut self, agent: usize, up: Up) {
        let this = &self.agents[agent];
        if this.cut_until > self.now {
            return;
        }
        let (node, life) = (this.node, this.life);
        self.send(|up| Act::ToCore { node, agent, life, up }, up);
    }

    fn hello(&mut self, agent: usize) {
        let seq = self.agents[agent].stamp(self.now);
        let this = &self.agents[agent];
        let known = this.running.keys().chain(this.spool.keys()).copied().collect();
        self.say(agent, Up::Hello { group: this.group.clone(), capacity: this.capacity, seq, known });
        for (attempt, (key, outcome)) in self.agents[agent].spool.clone() {
            self.say(agent, Up::Finished(key, attempt, outcome));
        }
    }

    fn agent_up(&mut self, agent: usize) {
        let this = &mut self.agents[agent];
        this.alive = true;
        this.life += 1;
        // What ran when the agent died cannot have survived it, and the disk says what that was.
        for (attempt, key) in std::mem::take(&mut this.running) {
            this.spool.insert(attempt, (key, Outcome::Lost));
        }
        this.proven = self.now;
        this.sent.clear();
        self.find_core(agent);
        self.hello(agent);
        let life = self.agents[agent].life;
        self.after(HEARTBEAT, Act::Beat { agent, life });
    }

    fn find_core(&mut self, agent: usize) {
        let stale = self.rng.chance(10);
        let leader = (0..self.nodes.len()).find(|&n| self.leads(n));
        let random = self.rng.range(0, self.nodes.len() as i64 - 1) as usize;
        self.agents[agent].node = leader.filter(|_| !stale).unwrap_or(random);
    }

    fn beat(&mut self, agent: usize, life: u64) {
        let now = self.now;
        if !self.agents[agent].alive || self.agents[agent].life != life {
            return;
        }
        self.after(HEARTBEAT, Act::Beat { agent, life });
        let this = &mut self.agents[agent];
        if now >= this.proven + STOP_AFTER {
            for (attempt, key) in std::mem::take(&mut this.running) {
                this.spool.insert(attempt, (key, Outcome::Lost));
                self.stats.self_stops += 1;
            }
        }
        // Silence means this core is dead or no longer in charge: look for another one.
        if now > this.proven + 3 * HEARTBEAT {
            self.find_core(agent);
            return self.hello(agent);
        }
        let seq = this.stamp(now);
        self.say(agent, Up::Heartbeat(seq));
        for (attempt, (key, outcome)) in self.agents[agent].spool.clone() {
            self.say(agent, Up::Finished(key, attempt, outcome));
        }
    }

    fn agent_receives(&mut self, agent: usize, life: u64, effect: Effect) {
        let this = &mut self.agents[agent];
        if !this.alive || this.life != life || this.cut_until > self.now {
            return;
        }
        match effect {
            Effect::Start { start, .. } => self.start(agent, *start),
            Effect::Stop { attempt, .. } => {
                if let Some(key) = this.running.remove(&attempt) {
                    this.spool.insert(attempt, (key, Outcome::Lost));
                }
                this.seen.insert(attempt);
            }
            Effect::Accepted { attempt, .. } => {
                this.spool.remove(&attempt);
            }
            Effect::Rejected { attempt, .. } => {
                // Not counted if it was accepted before and only the answer got lost.
                let wasted = this.spool.remove(&attempt).is_some() && !self.db.accepted.contains(&attempt);
                self.stats.rejected_results += usize::from(wasted);
            }
            Effect::Heard { seq, .. } => this.heard(seq),
            Effect::Reconnect { .. } => self.hello(agent),
        }
    }

    fn start(&mut self, agent: usize, start: Start) {
        let this = &mut self.agents[agent];
        if !this.seen.insert(start.attempt) {
            return;
        }
        this.heard(start.heard);
        // Counting from the confirmed heartbeat, not from now: this message may have been on its way for long.
        if this.sent.get(&start.heard).is_none_or(|&sent| self.now >= sent + STOP_AFTER) {
            self.stats.late_starts_refused += 1;
            this.spool.insert(start.attempt, (start.key, Outcome::Lost));
            return;
        }
        this.running.insert(start.attempt, start.key);
        let life = this.life;
        self.check_start(&start);
        let (low, high) = self.plan.tasks_last;
        let lasts = if self.rng.chance(70) { self.rng.range(low, 5 * SECOND) } else { self.rng.range(low, high) };
        self.say(agent, Up::Started(start.key, start.attempt));
        self.after(lasts, Act::TaskEnds { agent, life, attempt: start.attempt });
    }

    /// Looks at the processes that really exist, whatever the core believes.
    fn check_start(&self, start: &Start) {
        let running = || self.agents.iter().filter(|a| a.alive).flat_map(|a| a.running.iter());
        let copies = running().filter(|(_, key)| **key == start.key).count();
        assert_eq!(copies, 1, "invariant 9: {:?} runs {copies} times at once", start.key);
        let committed = self.db.dispatched.contains(&(start.key, start.attempt));
        assert!(committed, "invariant 2: attempt {} started before it was committed", start.attempt);
        let dag = self.db.dag(start.key.run);
        let together = running().filter(|(_, key)| key.run == start.key.run).count();
        assert!(together <= dag.graph.max_active_tasks as usize, "max_active_tasks: {together} run in {:?}", start.key);
        for pool in self.db.pools() {
            let slots = |key: &TaskKey| {
                let task = self.db.dag(key.run).task(key.task);
                if task.pool == pool.name { task.pool_slots } else { 0 }
            };
            let used: u32 = running().map(|(_, key)| slots(key)).sum();
            assert!(used <= pool.slots, "invariant 7: pool {} has {} slots, {used} in use", pool.name, pool.slots);
        }
    }

    fn task_ends(&mut self, agent: usize, life: u64, attempt: AttemptId) {
        if !self.agents[agent].alive || self.agents[agent].life != life {
            return;
        }
        let Some(key) = self.agents[agent].running.remove(&attempt) else { return };
        let outcome = self.random_outcome(key);
        self.agents[agent].spool.insert(attempt, (key, outcome.clone()));
        self.say(agent, Up::Finished(key, attempt, outcome));
    }

    fn random_outcome(&mut self, key: TaskKey) -> Outcome {
        let dag = self.db.dag(key.run).clone();
        match self.rng.range(0, 99) {
            0..=9 => Outcome::Failed { retry: true, delay_ms: None },
            10..=12 => Outcome::Failed { retry: false, delay_ms: None },
            13..=16 => Outcome::Skipped,
            17..=20 => Outcome::Reschedule { at: self.now + self.rng.range(1, 120) * SECOND },
            21..=25 => {
                let others = dag.graph.tasks.iter().filter(|t| t.after.contains(&dag.task(key.task).id));
                let skip = others.filter(|_| self.rng.chance(50)).map(|t| (t.id.clone(), -1)).collect();
                Outcome::Success { length: Some(1), skip }
            }
            _ => {
                let length = if self.rng.chance(95) { Some(self.rng.range(0, 4) as u32) } else { None };
                Outcome::Success { length, skip: Vec::new() }
            }
        }
    }

    // --- faults

    fn fault(&mut self) {
        if self.calm {
            return;
        }
        if let Some((_, lasts)) = self.plan.outage {
            for node in 0..self.nodes.len() {
                self.kill_node(node, lasts);
            }
            return;
        }
        let every = self.plan.fault_every.unwrap_or(MINUTE);
        let next = self.rng.range(1, 2 * every);
        self.after(next, Act::Fault);
        let agent = self.rng.range(0, self.agents.len() as i64 - 1) as usize;
        let leader = (0..self.nodes.len()).find(|&n| self.leads(n));
        // No pauses: a paused DAG idles its pools, and with them the chance that a broken slot count shows. The
        // core's tests pause and fail over.
        match self.rng.range(0, 9) {
            0..=2 => {
                if let Some(node) = leader {
                    let down = self.rng.range(1, 120) * SECOND;
                    self.kill_node(node, down);
                }
            }
            // A stall: the process freezes and later goes on as if nothing had happened.
            3..=4 => {
                if let Some(node) = leader {
                    self.nodes[node].stalled_until = self.now + self.rng.range(1, 20 * 60) * SECOND;
                }
            }
            5..=6 => self.crash_agent(agent),
            _ => {
                let long = self.rng.chance(40);
                let lasts = if long { self.rng.range(5, 20) * MINUTE } else { self.rng.range(1, 90) * SECOND };
                if self.rng.chance(70) {
                    self.say(agent, Up::Cut);
                }
                self.agents[agent].cut_until = self.now + lasts;
                // Messages are only lost together with their connection, and the agent always notices that.
                let life = self.agents[agent].life;
                self.after(lasts, Act::Reconnect { agent, life });
            }
        }
    }

    /// Everything in memory is gone at once. A batch that is being written is settled in `committed`.
    fn kill_node(&mut self, node: usize, down: Ms) {
        self.nodes[node].up = false;
        self.nodes[node].active = None;
        self.nodes[node].life += 1;
        self.after(down, Act::NodeUp(node));
    }

    fn crash_agent(&mut self, agent: usize) {
        let this = &mut self.agents[agent];
        if !this.alive {
            return;
        }
        this.alive = false;
        self.stats.agent_crashes += 1;
        let life = this.life;
        if self.rng.chance(50) {
            // The machine is gone with its disk; a new one takes its place.
            this.spool.clear();
            this.running.clear();
            if self.rng.chance(70) {
                let noticed = self.rng.range(1, 300) * SECOND;
                self.after(noticed, Act::Gone { agent, life });
            }
        }
        let back = self.rng.range(1, 300) * SECOND;
        self.after(back, Act::AgentUp(agent));
    }
}

impl Agent {
    fn new(capacity: u32) -> Self {
        Self {
            alive: false,
            life: 0,
            group: "default".into(),
            capacity,
            node: 0,
            seq: 0,
            sent: BTreeMap::new(),
            proven: 0,
            cut_until: 0,
            running: BTreeMap::new(),
            spool: BTreeMap::new(),
            seen: BTreeSet::new(),
        }
    }

    fn stamp(&mut self, now: Ms) -> u64 {
        self.seq += 1;
        self.sent.insert(self.seq, now);
        self.seq
    }

    fn heard(&mut self, seq: u64) {
        if let Some(&sent) = self.sent.get(&seq) {
            self.proven = self.proven.max(sent);
        }
    }
}

fn unscheduled(dag: &Arc<Dag>) -> Arc<Dag> {
    let graph = Graph { schedule: None, ..dag.graph.clone() };
    Arc::new(Dag::new(graph, LAST.into()).expect("only the schedule differs"))
}

fn worker_id(agent: usize, life: u64) -> String {
    format!("{agent}.{life}")
}

fn random_dag(rng: &mut Rng, number: i64) -> Arc<Dag> {
    const RULES: [TriggerRule; 13] = [
        TriggerRule::AllSuccess,
        TriggerRule::AllFailed,
        TriggerRule::AllDone,
        TriggerRule::AllDoneMinOneSuccess,
        TriggerRule::AllDoneSetupSuccess,
        TriggerRule::AllSkipped,
        TriggerRule::OneSuccess,
        TriggerRule::OneFailed,
        TriggerRule::OneDone,
        TriggerRule::NoneFailed,
        TriggerRule::NoneFailedMinOneSuccess,
        TriggerRule::NoneSkipped,
        TriggerRule::Always,
    ];
    let name = |n: i64| format!("t{n}");
    let tasks = (0..rng.range(1, 8)).map(|n| {
        let mut after: Vec<String> = (0..n).filter(|_| rng.chance(35)).map(name).collect();
        let expand = (!after.is_empty() && rng.chance(20)).then(|| vec![Length::Task(rng.pick(&after).clone())]);
        let expand = expand.or_else(|| rng.chance(5).then(|| vec![Length::Literal(2), Length::Literal(2)]));
        after.dedup();
        let small = rng.chance(40);
        Task {
            id: name(n),
            after,
            trigger_rule: match if rng.chance(50) { TriggerRule::AllSuccess } else { *rng.pick(&RULES) } {
                // Airflow refuses `always` on a task mapped over another task's result.
                TriggerRule::Always if expand.iter().flatten().any(|length| matches!(length, Length::Task(_))) => {
                    TriggerRule::AllDone
                }
                rule => rule,
            },
            pool: if small { "small".into() } else { "big".into() },
            pool_slots: if small { 1 } else { rng.range(1, 3) as u32 },
            priority: rng.range(1, 3),
            retries: rng.range(0, 2) as u32,
            retry_delay_ms: rng.range(0, 300) * SECOND,
            retry_backoff: if rng.chance(30) { 2.0 } else { 1.0 },
            max_retry_delay_ms: None,
            mode: Mode::Warm,
            expand,
            setup: rng.chance(10),
            teardown: rng.chance(5),
            fail_run: rng.chance(50),
            setups: Vec::new(),
            scope: Vec::new(),
        }
    });
    let tasks = tasks.collect();
    let schedule = Schedule::Every { ms: rng.range(1, 15) * MINUTE, anchor: START, interval: rng.chance(30) };
    let graph = Graph {
        format: FORMAT,
        dag_id: format!("dag{number}"),
        file: "simulated.py".into(),
        worker_group: "default".into(),
        schedule: Some(schedule),
        catchup: rng.chance(50),
        start_ms: Some(START - rng.range(0, 30) * MINUTE),
        end_ms: None,
        max_active_runs: rng.range(1, 3) as u32,
        max_active_tasks: rng.range(1, 6) as u32,
        tasks,
    };
    Arc::new(Dag::new(graph, "v1".into()).expect("generated DAGs are valid"))
}
