//! The simulated world: three control-plane nodes over one journal, agents that run tasks, a network that loses,
//! repeats, delays and reorders messages, a workload, and faults drawn from the seed. The checks watch what really
//! happens: which facts are in the journal and which process runs user code at which instant.

mod agents;
mod checks;
mod flows;
mod load;
mod nodes;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

use ostro_core::fact::{Fact, Token};
use ostro_core::ir::Flow;
use ostro_core::leader::{Effect, Input};
use ostro_core::state::State;

use crate::db::{Db, Ms};
use crate::rng::Rng;
use agents::{Agent, KILL_WITHIN, Timer, Up};
use checks::Model;
use nodes::{Batch, Node};

pub const SECOND: Ms = 1000;
pub const MINUTE: Ms = 60 * SECOND;
const HOUR: Ms = 60 * MINUTE;
/// 2026-01-01, so dates in failures are readable.
pub const START: Ms = 1_767_225_600_000;
const NODES: usize = 3;
const POOLS: [&str; 2] = ["p0", "p1"];
const LIMITS: [&str; 2] = ["l0", "l1"];
/// More than any task's weight: once the faults stop, every task fits.
const CALM_CAPACITY: u32 = 10;
/// Once the faults stop, the journal must grow at least this often until every run has finished. The longest
/// wait without a fact: a task of 20 minutes, a retry of 2 minutes, an agent cut off for 20 minutes.
const PATIENCE: Ms = 2 * HOUR;
/// A backstop against a livelock that keeps writing facts.
const SETTLE: Ms = 7 * 24 * HOUR;
/// Node clocks run up to this far ahead of or behind the database's.
const SKEW: Ms = 2 * SECOND;

/// What may go wrong, in percent or as an upper bound.
#[derive(Debug, Clone)]
pub struct Plan {
    pub agents: usize,
    pub pools: usize,
    pub flows: usize,
    pub chaos_for: Ms,
    /// Mean time between faults, or none at all.
    pub fault_every: Option<Ms>,
    pub work_every: Ms,
    pub lost: i64,
    pub duplicated: i64,
    pub slow: i64,
    pub longest_delay: Ms,
    /// Per thousand commits.
    pub unknown_commits: i64,
    /// Percent of commits that take 20 ms to 3 s instead of a few milliseconds, so that batches pile up in flight.
    pub slow_commits: i64,
    pub longest_task: Ms,
    pub longest_retry: Ms,
    /// How long a killed process takes to stop, at most `KILL_WITHIN`.
    pub longest_kill: Ms,
    /// Every task's lease, or none to draw one per task.
    pub lease: Option<Ms>,
    /// All cores go down at this moment for this long.
    pub outage: Option<(Ms, Ms)>,
    /// When the operator enables the feature that records a failure's cause, after the start; never if none.
    pub feature_at: Option<Ms>,
    /// The same for the feature that keeps the times of attempts.
    pub times_at: Option<Ms>,
    /// When the second limit is created, after the start: until then tasks that name it wait. With the first if none.
    pub limit_at: Option<Ms>,
    /// When the operator enables pausing schedules, after the start; never if none.
    pub pause_at: Option<Ms>,
    /// Some versions of the flows are packed code, which only agents with the feature for it may be given. One agent of
    /// each pool always has it, so that all work can end; the others lack it, or may after a crash.
    pub packed: bool,
}

impl Plan {
    /// One seed in ten has a single outage of every core instead of random faults.
    pub fn for_seed(seed: u64) -> Self {
        if seed % 10 == 9 { Self::short_outage(seed) } else { Self::chaos(seed) }
    }

    pub fn chaos(seed: u64) -> Self {
        let mut rng = Rng::new(seed ^ 0x5eed);
        let agents = rng.range(1, 4) as usize;
        // One plan in five commits slowly and often without knowing whether it committed, and one in five has a
        // network that repeats and delays much: late copies of old messages.
        let slow_commits = rng.chance(20);
        let noisy = rng.chance(20);
        Self {
            agents,
            pools: rng.range(1, agents.min(2) as i64) as usize,
            flows: rng.range(1, 3) as usize,
            chaos_for: rng.range(5, 90) * MINUTE,
            fault_every: Some(rng.range(20, 300) * SECOND),
            work_every: rng.range(2, 60) * SECOND,
            lost: rng.range(0, 5),
            duplicated: if noisy { rng.range(20, 50) } else { rng.range(0, 10) },
            slow: if noisy { rng.range(20, 50) } else { rng.range(0, 10) },
            longest_delay: rng.range(1, 120) * SECOND,
            unknown_commits: if slow_commits { rng.range(10, 50) } else { rng.range(0, 5) },
            slow_commits: if slow_commits { rng.range(20, 80) } else { 2 },
            longest_task: rng.range(1, 600) * SECOND,
            longest_retry: rng.range(0, 120) * SECOND,
            longest_kill: rng.range(0, KILL_WITHIN / SECOND) * SECOND,
            lease: None,
            outage: None,
            // Drawn last, so that the draws above stay those of each seed before there was a feature.
            feature_at: rng.chance(75).then(|| rng.range(0, 90) * MINUTE),
            times_at: rng.chance(75).then(|| rng.range(0, 90) * MINUTE),
            limit_at: rng.chance(20).then(|| rng.range(1, 30) * MINUTE),
            pause_at: rng.chance(75).then(|| rng.range(0, 90) * MINUTE),
            packed: rng.chance(40),
        }
    }

    /// An outage that running tasks have to survive: tasks with a five minute lease, cores down for 30 s up to the
    /// bound of invariant 10, the later half of them near it. Every other such plan also loses, repeats and delays
    /// messages.
    pub fn short_outage(seed: u64) -> Self {
        let lease = 5 * MINUTE;
        let bound = survivable(lease) / SECOND;
        let n = seed as i64 / 10;
        let at = 10 * MINUTE + (n % 60) * SECOND;
        let lasts = if n % 4 < 2 { 30 + (n * 7919) % (bound - 29) } else { bound - (n * 7919) % 10 };
        let mut plan = Self::outage(seed, lease, at, lasts * SECOND);
        if n % 2 == 1 {
            let mut rng = Rng::new(seed ^ 0x0a7a);
            plan.lost = rng.range(1, 5);
            plan.duplicated = rng.range(1, 10);
            plan.slow = rng.range(1, 10);
            plan.longest_delay = rng.range(1, 3) * SECOND;
        }
        plan
    }

    /// No faults but one outage of every core.
    pub fn outage(seed: u64, lease: Ms, at: Ms, lasts: Ms) -> Self {
        Self {
            agents: 3,
            pools: 1,
            fault_every: None,
            lost: 0,
            duplicated: 0,
            slow: 0,
            unknown_commits: 0,
            slow_commits: 2,
            longest_task: 20 * MINUTE,
            lease: Some(lease),
            outage: Some((at, lasts)),
            chaos_for: at + lasts + 10 * MINUTE,
            feature_at: None,
            times_at: None,
            limit_at: None,
            pause_at: None,
            packed: false,
            ..Self::chaos(seed)
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Stats {
    /// Flow runs that finished.
    pub runs: usize,
    /// Those of them whose flow has tasks: a run of a flow without tasks finishes in the step that starts it.
    pub runs_with_tasks: usize,
    pub facts: usize,
    pub takeovers: usize,
    pub unknown_commits: usize,
    pub abandoned: usize,
    pub suspected: usize,
    pub late_accepted: usize,
    pub late_rejected: usize,
    /// Attempts whose user code started.
    pub started: usize,
    pub self_kills: usize,
    /// Attempts that ran user code and that the journal gave up on as lost.
    pub lost: usize,
    /// Attempts that ran on, up to `KILL_WITHIN`, after their machine woke from a freeze past their lease.
    pub overruns: usize,
    /// Facts a leader made and could not fold; it then stepped down.
    pub faults: usize,
    /// Simulations in which the feature that records a failure's cause was enabled.
    pub enabled: usize,
    /// Simulations in which the feature that keeps the times of attempts was enabled.
    pub timed: usize,
    /// Failures an agent reported as not the task's that the journal charged to the platform's budget.
    pub infra_reported: usize,
    /// Times the schedule of a flow was paused.
    pub pauses: usize,
    /// Runs created by a schedule that had been resumed before.
    pub after_resume: usize,
    /// Assignments of packed code that went out.
    pub packed: usize,
    /// Times a dispatch pass left a task of packed code ready because no agent with room had the feature, while one
    /// without it had room.
    pub passed_over: usize,
    /// Assignments of packed code that were still on their way when an agent that cannot run it had taken the name of
    /// the one they were for, and was connected.
    pub outlived: usize,
    /// A hash of the journal, so two runs of one seed can be compared; over many seeds, their XOR.
    pub journal: u64,
}

impl Stats {
    pub fn add(&mut self, other: &Self) {
        self.runs += other.runs;
        self.runs_with_tasks += other.runs_with_tasks;
        self.facts += other.facts;
        self.takeovers += other.takeovers;
        self.unknown_commits += other.unknown_commits;
        self.abandoned += other.abandoned;
        self.suspected += other.suspected;
        self.late_accepted += other.late_accepted;
        self.late_rejected += other.late_rejected;
        self.started += other.started;
        self.self_kills += other.self_kills;
        self.lost += other.lost;
        self.overruns += other.overruns;
        self.faults += other.faults;
        self.enabled += other.enabled;
        self.timed += other.timed;
        self.infra_reported += other.infra_reported;
        self.pauses += other.pauses;
        self.after_resume += other.after_resume;
        self.packed += other.packed;
        self.passed_over += other.passed_over;
        self.outlived += other.outlived;
        self.journal ^= other.journal;
    }
}

#[derive(Debug)]
enum Act {
    /// A node's own loop: a standby folds the journal's tail and may take over, a leader renews when idle.
    Poll {
        node: usize,
        life: u64,
    },
    Flush {
        node: usize,
        lead: u64,
    },
    Tick {
        node: usize,
        lead: u64,
    },
    /// A batch reaches the database.
    Arrive {
        node: usize,
        lead: u64,
        batch: Batch,
    },
    /// The database's answer: `None` when the connection broke and the outcome is unknown.
    Answer {
        node: usize,
        lead: u64,
        ok: Option<bool>,
    },
    NodeUp(usize),
    ToCore {
        node: usize,
        lead: u64,
        agent: String,
        session: u64,
        up: Up,
    },
    /// The leader notices that this connection of an agent broke.
    Broke {
        node: usize,
        lead: u64,
        agent: String,
        session: u64,
    },
    ToAgent {
        agent: usize,
        name: String,
        session: u64,
        epoch: i64,
        effect: Effect,
    },
    AgentTimer {
        agent: usize,
        life: u64,
        token: Token,
        timer: Timer,
    },
    AgentTick {
        agent: usize,
        life: u64,
    },
    AgentBack(usize),
    /// Another build takes the place and the name of this agent.
    Downgrade(usize),
    AgentWakes {
        agent: usize,
        life: u64,
    },
    /// What an agent sends is lost for this long, while what it is sent still arrives.
    Mute {
        agent: usize,
        lasts: Ms,
    },
    /// The cluster watcher is certain that this agent and everything on it is dead.
    Gone(String),
    Work,
    Fault,
    Calm,
}

struct Due {
    at: Ms,
    ticket: u64,
    act: Act,
}

impl Ord for Due {
    /// Earliest first, and in the order of scheduling within one instant.
    fn cmp(&self, other: &Self) -> Ordering {
        (other.at, other.ticket).cmp(&(self.at, self.ticket))
    }
}

impl PartialOrd for Due {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Due {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.ticket) == (other.at, other.ticket)
    }
}

impl Eq for Due {}

pub struct World {
    rng: Rng,
    plan: Plan,
    now: Ms,
    ticket: u64,
    queue: BinaryHeap<Due>,
    db: Db,
    nodes: Vec<Node>,
    agents: Vec<Agent>,
    /// The versions the workload wants active.
    flows: Vec<Flow>,
    versions: usize,
    limits: BTreeMap<String, u32>,
    model: Model,
    /// The core's fold of the journal, applied fact by fact as they are appended.
    mirror: State,
    leads: u64,
    calm: bool,
    done: bool,
    trace: bool,
    stats: Stats,
}

/// The longest outage of every core that running tasks of this lease survive. An agent renews every quarter lease
/// and gives up a full lease after the last renewal that was acknowledged, so the renewal sent just before an outage
/// may be the one lost: three quarters of a lease, less 10 s to elect a leader, reconnect and renew.
pub fn survivable(lease: Ms) -> Ms {
    lease * 3 / 4 - 10 * SECOND
}

impl World {
    pub fn new(seed: u64, plan: Plan) -> Self {
        let mut rng = Rng::new(seed);
        let pools = &POOLS[..plan.pools];
        let flows = (0..plan.flows)
            .map(|n| {
                let pool = *rng.pick(pools);
                let packed = plan.packed && flows::packed(n, 0);
                flows::random(&mut rng, n, pool, packed, plan.lease, plan.longest_retry)
            })
            .collect();
        let agent = |n| Agent::new(n, pools[n % pools.len()], rng.range(1, 4) as u32, n < pools.len());
        let agents = (0..plan.agents).map(agent).collect();
        let nodes = (0..NODES).map(|_| Node::new(rng.range(-SKEW, SKEW), rng.range(200, 1000))).collect();
        let limits = LIMITS.iter().map(|name| ((*name).to_owned(), rng.range(1, 4) as u32)).collect();
        let mut world = Self {
            rng,
            plan,
            now: START,
            ticket: 0,
            queue: BinaryHeap::new(),
            db: Db::default(),
            nodes,
            agents,
            flows,
            versions: 0,
            limits,
            model: Model::default(),
            mirror: State::default(),
            leads: 0,
            calm: false,
            done: false,
            trace: false,
            stats: Stats::default(),
        };
        for node in 0..NODES {
            let jitter = world.rng.range(0, SECOND);
            world.after(jitter, Act::Poll { node, life: 0 });
        }
        for agent in 0..world.agents.len() {
            let jitter = world.rng.range(0, 5 * SECOND);
            world.after(jitter, Act::AgentBack(agent));
        }
        world.after(0, Act::Work);
        if world.plan.fault_every.is_some() || world.plan.outage.is_some() {
            let first = world.plan.outage.map_or(30 * SECOND, |(at, _)| at);
            world.after(first, Act::Fault);
        }
        world.after(world.plan.chaos_for, Act::Calm);
        world.model.survivable = world.within_bound();
        world
    }

    /// The plan's outage is one running tasks must survive.
    fn within_bound(&self) -> bool {
        matches!((self.plan.outage, self.plan.lease), (Some((_, lasts)), Some(lease)) if lasts <= survivable(lease))
    }

    /// Prints every event to stderr.
    pub fn traced(mut self) -> Self {
        self.trace = true;
        self
    }

    pub fn run(mut self) -> Stats {
        self.play();
        self.stats
    }

    /// Like [`World::run`], but hands out the journal that came of it.
    pub fn journal(mut self) -> Vec<Fact> {
        self.play();
        self.db.facts().to_vec()
    }

    /// Faults stop after `chaos_for`; then every run has to finish, and the journal has to keep growing until then.
    fn play(&mut self) {
        let limit = START + self.plan.chaos_for + SETTLE;
        let mut progress = (0, START + self.plan.chaos_for);
        while let Some(Due { at, act, .. }) = self.queue.pop() {
            assert!(at <= limit, "liveness: runs never finished: {:?}", self.model.unfinished());
            if self.calm && self.db.len() != progress.0 {
                progress = (self.db.len(), at);
            }
            let idle = at - progress.1;
            assert!(!self.calm || idle <= PATIENCE, "liveness: no fact for {idle} ms: {:?}", self.model.unfinished());
            self.now = at;
            if self.trace {
                eprintln!("{:>10} {act:?}", at - START);
            }
            self.act(act);
            if self.stats.overruns > 0 {
                self.check_overruns();
            }
            if self.done {
                break;
            }
        }
        assert!(self.done, "liveness: the simulation ran out of events");
        let stats = &mut self.stats;
        stats.runs = self.model.finished_runs;
        stats.runs_with_tasks = self.model.finished_with_tasks;
        stats.facts = self.db.len();
        stats.abandoned = self.model.abandoned;
        stats.suspected = self.model.suspected;
        stats.late_accepted = self.model.late_accepted;
        stats.late_rejected = self.model.late_rejected();
        stats.started = self.model.started.len();
        stats.lost = self.model.lost;
        stats.enabled = usize::from(self.model.enabled_at.is_some());
        stats.timed = usize::from(self.model.timed);
        stats.infra_reported = self.model.infra_reported;
        stats.pauses = self.model.pauses;
        stats.after_resume = self.model.after_resume;
        stats.journal = self.db.hash();
        // No plan makes the core fail to fold its own facts.
        assert_eq!(stats.faults, 0, "invariant 4: a leader made facts it could not fold");
        if let Some((_, lasts)) = self.plan.outage
            && self.within_bound()
        {
            let running: BTreeSet<Token> = self.all_running().collect();
            let cut = self.model.cut_short(&running);
            assert!(cut.is_empty(), "invariant 10: a {lasts} ms outage cut short {} attempts: {cut:?}", cut.len());
        }
    }

    fn after(&mut self, delay: Ms, act: Act) {
        self.at(self.now + delay, act);
    }

    fn at(&mut self, at: Ms, act: Act) {
        self.ticket += 1;
        self.queue.push(Due { at, ticket: self.ticket, act });
    }

    fn act(&mut self, act: Act) {
        // A frozen process does nothing: what it would do waits until it wakes up.
        if let Some(until) = self.frozen(&act) {
            return self.at(until, act);
        }
        match act {
            Act::Poll { node, life } => self.poll(node, life),
            Act::Flush { node, lead } => self.flush(node, lead),
            Act::Tick { node, lead } => self.tick(node, lead),
            Act::Arrive { node, lead, batch } => self.arrive(node, lead, batch),
            Act::Answer { node, lead, ok } => self.answer(node, lead, ok),
            Act::NodeUp(node) => self.node_up(node),
            Act::ToCore { node, lead, agent, session, up } => self.core_hears(node, lead, agent, session, up),
            Act::Broke { node, lead, agent, session } => self.connection_broke(node, lead, agent, session),
            Act::ToAgent { agent, name, session, epoch, effect } => {
                self.agent_hears(agent, &name, session, epoch, effect)
            }
            Act::AgentTimer { agent, life, token, timer } => self.agent_timer(agent, life, token, timer),
            Act::AgentTick { agent, life } => self.agent_tick(agent, life),
            Act::AgentBack(agent) => self.agent_back(agent),
            Act::Downgrade(agent) => self.downgrade_agent(agent),
            Act::AgentWakes { agent, life } => self.agent_wakes(agent, life),
            Act::Gone(name) => match self.leader() {
                Some(node) => self.feed(node, Input::AgentGone { agent: name }),
                None => self.after(SECOND, Act::Gone(name)),
            },
            Act::Mute { agent, lasts } => self.agents[agent].mute_until = self.now + lasts,
            Act::Work => self.work(),
            Act::Fault => self.fault(),
            Act::Calm => self.calm(),
        }
    }

    fn frozen(&self, act: &Act) -> Option<Ms> {
        let until = match act {
            Act::Poll { node, .. }
            | Act::Flush { node, .. }
            | Act::Tick { node, .. }
            | Act::Answer { node, .. }
            | Act::ToCore { node, .. }
            | Act::Broke { node, .. } => self.nodes[*node].frozen_until,
            Act::ToAgent { agent, .. } | Act::AgentTimer { agent, .. } | Act::AgentTick { agent, .. } => {
                self.agents[*agent].frozen_until
            }
            _ => return None,
        };
        (until > self.now).then_some(until)
    }

    /// The delays of the copies of one message that arrive: none when it is lost, two when it is duplicated.
    fn copies(&mut self) -> [Option<Ms>; 2] {
        if self.calm {
            return [Some(self.rng.range(1, 50)), None];
        }
        if self.rng.chance(self.plan.lost) {
            return [None, None];
        }
        let first = self.delay();
        let second = if self.rng.chance(self.plan.duplicated) { Some(self.delay()) } else { None };
        [Some(first), second]
    }

    fn delay(&mut self) -> Ms {
        if self.rng.chance(self.plan.slow) { self.rng.range(1, self.plan.longest_delay) } else { self.rng.range(1, 50) }
    }
}
