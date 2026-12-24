//! A node that does not lead follows the journal: it folds every committed fact, answers reads from that state,
//! writes snapshots, and watches for the lease to come free. It never decides.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use ostro_core::fact::{self, Fact, RunEnd};
use ostro_core::leader::Leader;
use ostro_core::model::{Ms, RunId};
use ostro_core::state::{FoldError, Run, State, Task, TaskState};
use ostro_proto::console::{Head, Overview};
use ostro_proto::v2::{GetRunReply, TaskView};
use ostro_store::{Store, StoreError};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval};
use tracing::{info, warn};

use crate::clock;
use crate::hub::{Answer, Read, Reply};
use crate::node::stopped;
use crate::views::{self, MOST_SPANS, Source};
use crate::wire::state_name;

/// How often a standby asks whether the lease is free. A planned hand-off waits for this.
const ASK: Duration = Duration::from_millis(100);
/// Notifications can be lost, so the journal is read this often anyway.
const POLL: Duration = Duration::from_secs(1);
const PAGE: i64 = 1000;
/// Finished runs whose end state the node remembers.
const RECENT: usize = 10_000;
/// Finished runs whose tasks the node remembers too.
const KEPT: usize = 200;
/// How long one overview is handed out at least, and how many times as long as it took to build. Reads are answered in
/// the node's main loop, so building takes no more than about a twentieth of it, however many ask.
const FRESH: Duration = Duration::from_millis(250);
const FRESH_BUILDS: u32 = 20;

/// Why a follower stopped.
#[derive(Debug, thiserror::Error)]
pub enum Stop {
    /// Retry later.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The journal holds what this binary cannot fold, or is not contiguous. Folding past it would leave a corrupt
    /// state, so the node stops following and never leads.
    #[error("{0}")]
    Fault(String),
}

/// What a node remembers for reads beyond the state. Not journaled state: lost on rebuild.
pub struct Recent {
    /// The state's time when the node loaded it: from then on the node has seen every fact.
    pub since: Ms,
    /// How and when the latest runs ended, `RECENT` of them.
    ends: HashMap<RunId, (RunEnd, Ms)>,
    order: VecDeque<RunId>,
    /// The latest `KEPT` ended runs as they were when they ended, the oldest first.
    kept: VecDeque<(RunId, Run)>,
    /// Of unfinished runs and those kept.
    attempts: HashMap<RunId, Attempts>,
}

/// The attempts of a run. How the latest one of a task goes, or ended, is in the state, which says neither what came
/// before it nor, once it ended, where it ran.
#[derive(Default)]
pub struct Attempts {
    pub latest: HashMap<u16, Attempt>,
    /// Failed attempts that another one followed: the latest `MOST_SPANS`, which is all a page draws of a run. A task
    /// may go on failing for as long as its flow lets it.
    pub earlier: Vec<(u16, Attempt)>,
}

pub struct Attempt {
    pub number: u32,
    pub agent: String,
    /// It was accepted. An assignment that was abandoned never ran.
    pub ran: bool,
    pub started: Option<Ms>,
    pub failed: bool,
    pub ended: Option<Ms>,
    /// Its failure gave no reason: the one in the state is of an attempt before it.
    pub no_reason: bool,
}

impl Attempt {
    fn new(number: u32, agent: String) -> Self {
        Self { number, agent, ran: false, started: None, failed: false, ended: None, no_reason: false }
    }

    /// The latest attempt of a task, as far as the state keeps it.
    fn of(task: &Task) -> Self {
        // A ready task lost its latest attempt to a failure, or the assignment was abandoned.
        let failures = task.user_failures.saturating_add(task.infra_failures);
        let failed = match task.state {
            TaskState::RetryWait | TaskState::Failed => true,
            TaskState::Ready => task.ended_at.is_some() || failures == task.attempts,
            _ => false,
        };
        Self {
            ran: failed || task.started_at.is_some() || matches!(task.state, TaskState::Running | TaskState::Succeeded),
            started: task.started_at,
            failed,
            ended: task.ended_at,
            no_reason: task.suspected,
            ..Self::new(task.attempts, task.agent.clone().unwrap_or_default())
        }
    }
}

impl Recent {
    /// Of a node that starts from this state.
    pub fn new(state: &State) -> Self {
        let attempts = state.runs().iter().map(|(&run, row)| {
            let tried = (0u16..).zip(&row.tasks).filter(|(_, task)| task.attempts > 0);
            let latest = tried.map(|(position, task)| (position, Attempt::of(task))).collect();
            (run, Attempts { latest, earlier: Vec::new() })
        });
        Self {
            since: state.time(),
            ends: HashMap::new(),
            order: VecDeque::new(),
            kept: VecDeque::new(),
            attempts: attempts.collect(),
        }
    }

    /// The facts alone tell it: a leader's state is ahead of the fact by the rest of its decision.
    pub fn note(&mut self, fact: &Fact) {
        match fact {
            Fact::TaskAssigned { token, agent, .. } => {
                let run = self.attempts.entry(token.run).or_default();
                let before = run.latest.insert(token.task, Attempt::new(token.attempt, agent.clone()));
                if let Some(before) = before.filter(|before| before.failed) {
                    run.earlier.push((token.task, before));
                    if run.earlier.len() > MOST_SPANS {
                        // Not the first: a task may have waited long for the attempt after a late failure.
                        let oldest = run.earlier.iter().enumerate().min_by_key(|(_, (_, attempt))| attempt.ended);
                        if let Some((oldest, _)) = oldest {
                            run.earlier.remove(oldest);
                        }
                    }
                }
            }
            &Fact::TaskRunning { at, run, task } => {
                if let Some(attempt) = self.latest(run, task) {
                    (attempt.ran, attempt.started) = (true, Some(at));
                }
            }
            &Fact::TaskFailed { at, run, task, ref reason, .. } => self.failed(run, task, at, reason.is_none()),
            &Fact::AttemptSuspected { at, run, task, .. } => self.failed(run, task, at, true),
            // A success or a cancellation is always of the latest attempt, whose end the state keeps.
            &Fact::RunFinished { at, run, end } => {
                self.ends.insert(run, (end, at));
                self.order.push_back(run);
                if self.order.len() > RECENT
                    && let Some(old) = self.order.pop_front()
                {
                    self.ends.remove(&old);
                }
            }
            _ => {}
        }
    }

    fn latest(&mut self, run: RunId, task: u16) -> Option<&mut Attempt> {
        self.attempts.get_mut(&run)?.latest.get_mut(&task)
    }

    fn failed(&mut self, run: RunId, task: u16, at: Ms, no_reason: bool) {
        if let Some(attempt) = self.latest(run, task) {
            (attempt.failed, attempt.ended, attempt.no_reason) = (true, Some(at), no_reason);
        }
    }

    /// Keeps a run that just ended, as it was then.
    pub fn keep(&mut self, run: RunId, mut row: Run) {
        for task in &mut row.tasks {
            task.outputs = Vec::new(); // up to a megabyte each, and no page shows them
        }
        self.kept.push_back((run, row));
        if self.kept.len() > KEPT
            && let Some((old, _)) = self.kept.pop_front()
        {
            self.attempts.remove(&old);
        }
    }

    pub fn end(&self, run: RunId) -> Option<(RunEnd, Ms)> {
        self.ends.get(&run).copied()
    }

    /// Ended runs with their tasks, the latest first.
    pub fn kept(&self) -> impl Iterator<Item = (RunId, &Run)> {
        self.kept.iter().rev().map(|(run, row)| (*run, row))
    }

    pub fn attempts(&self, run: RunId) -> Option<&Attempts> {
        self.attempts.get(&run)
    }
}

/// Folds a fact and remembers what the state does not keep of it.
pub fn fold(state: &mut State, recent: &mut Recent, fact: &Fact) -> Result<(), FoldError> {
    // Folding its end takes the run out of the state.
    let ended = match fact {
        Fact::RunFinished { run, .. } => state.run(*run).cloned().map(|row| (*run, row)),
        _ => None,
    };
    state.fold(fact)?;
    recent.note(fact);
    if let Some((run, row)) = ended {
        recent.keep(run, row);
    }
    Ok(())
}

/// The overview a node built last.
#[derive(Default)]
pub struct Built {
    /// When it was built, and how long that took.
    last: Option<(Instant, Duration, Arc<Overview>)>,
}

impl Built {
    fn get(&mut self, clock: impl Fn() -> Instant, build: impl FnOnce() -> Overview) -> Arc<Overview> {
        let asked = clock();
        if let Some((at, took, overview)) = &self.last
            && asked.duration_since(*at) < FRESH.max(*took * FRESH_BUILDS)
        {
            return overview.clone();
        }
        let overview = Arc::new(build());
        let done = clock();
        self.last = Some((done, done.duration_since(asked), overview.clone()));
        overview
    }
}

/// What a node answers: `leader` is there while it leads. A leader knows its agents and ignores what it is given.
pub fn answer(
    read: Read,
    (state, seq): (&State, i64),
    recent: &Recent,
    leader: Option<&Leader>,
    built: &mut Built,
) -> (Reply, Result<Answer, tonic::Status>) {
    let known = |given| leader.map(|leader| Arc::new(views::agents(leader))).or(given);
    let base = Source { state, recent, seq, agents: None };
    let stamp = |head: &mut Option<Head>| {
        if let Some(head) = head {
            head.as_of_ms = clock::wall();
        }
    };
    match read {
        Read::Run { run, reply } => (reply, Ok(Answer::View(view(state, recent, run)))),
        Read::State { reply } => {
            let json = serde_json::to_string(state).map_err(|error| tonic::Status::internal(error.to_string()));
            (reply, json.map(|json| Answer::State { seq, json }))
        }
        Read::Overview { agents, reply } => {
            let overview = built.get(Instant::now, || {
                let mut overview = views::overview(&Source { agents: known(agents).as_deref(), ..base });
                stamp(&mut overview.head);
                overview
            });
            (reply, Ok(Answer::Overview(overview)))
        }
        Read::Flow { flow, agents, reply } => {
            let mut page = views::flow_page(&Source { agents: known(agents).as_deref(), ..base }, &flow);
            if let Some(page) = &mut page {
                stamp(&mut page.head);
            }
            (reply, Ok(Answer::Flow(page)))
        }
        Read::RunPage { run, agents, reply } => {
            let mut page = views::run_page(&Source { agents: known(agents).as_deref(), ..base }, run);
            if let Some(page) = &mut page {
                stamp(&mut page.head);
            }
            (reply, Ok(Answer::RunPage(page)))
        }
        Read::Agents { reply } => {
            (reply, leader.map(|leader| Answer::Agents(views::agents(leader))).ok_or_else(ostro_proto::standby))
        }
    }
}

/// What a client sees of a run: in full while unfinished, its end state for a while after.
fn view(state: &State, recent: &Recent, run: RunId) -> Option<GetRunReply> {
    let Some(row) = state.run(run) else {
        return recent.end(run).map(|(end, _)| GetRunReply { run, state: state_name(end), ..Default::default() });
    };
    let flow = state.flow_of(run);
    let tasks = (0u16..).zip(&row.tasks).map(|(position, task)| TaskView {
        id: flow.and_then(|flow| flow.task(position)).map(|spec| spec.id.clone()).unwrap_or_default(),
        state: state_name(task.state),
        attempts: task.attempts,
        reason: task.reason.clone().unwrap_or_default(),
    });
    Some(GetRunReply {
        run,
        flow: row.flow.clone(),
        key: row.key.clone(),
        state: state_name(row.state),
        tasks: tasks.collect(),
    })
}

pub struct Follower {
    pub state: State,
    /// The state is the fold of the journal up to this seq, exactly.
    pub applied: i64,
    pub recent: Recent,
    built: Built,
    snapshot: Option<JoinHandle<()>>,
    /// The seq of the last snapshot this node wrote.
    snapshotted: i64,
}

pub enum Next {
    /// The lease looks free.
    Ask,
    Stop,
}

impl Follower {
    /// From the latest snapshot; the journal from its start if there is none. A latest snapshot that cannot be read
    /// stops the node, and no older one is tried: a newer binary may have written them too, after journal content
    /// this binary does not understand, and starting from one would skip that content instead of stopping at it.
    pub async fn load(store: &Store) -> Result<Self, Stop> {
        let (state, applied) = match store.latest_snapshot().await? {
            Some((seq, body)) => {
                let state = serde_json::from_slice(&body)
                    .map_err(|error| Stop::Fault(format!("the snapshot at seq {seq} cannot be read: {error}")))?;
                info!(seq, bytes = body.len(), "loaded the snapshot");
                (state, seq)
            }
            None => (State::default(), 0),
        };
        let recent = Recent::new(&state);
        Ok(Self { state, applied, recent, built: Built::default(), snapshot: None, snapshotted: applied })
    }

    /// Folds what the journal has after `applied`; with `until`, exactly up to that seq, which must exist.
    pub async fn catch_up(&mut self, store: &Store, until: Option<i64>) -> Result<(), Stop> {
        if until.is_some_and(|until| until < self.applied) {
            return Err(Stop::Fault(format!("the journal ends at {until:?}, before seq {}", self.applied)));
        }
        loop {
            let limit = until.map_or(PAGE, |until| (until - self.applied).min(PAGE));
            if limit == 0 {
                return Ok(());
            }
            let entries = store.read_after(self.applied, limit).await?;
            if entries.is_empty() {
                return match until {
                    // The lease row and the facts commit together, so they cannot be missing.
                    Some(until) => {
                        Err(Stop::Fault(format!("the lease says {until}, the journal ends at {}", self.applied)))
                    }
                    None => Ok(()),
                };
            }
            for entry in entries {
                // A gap would make this state the fold of a different journal.
                if entry.seq != self.applied + 1 {
                    return Err(Stop::Fault(format!("seq {} follows seq {}", entry.seq, self.applied)));
                }
                let fact = fact::decode(&entry.kind, &entry.payload)
                    .map_err(|error| Stop::Fault(format!("seq {}: {error}", entry.seq)))?;
                fold(&mut self.state, &mut self.recent, &fact)
                    .map_err(|error| Stop::Fault(format!("seq {}: {error}", entry.seq)))?;
                self.applied = entry.seq;
            }
        }
    }

    /// Follows the journal until the lease looks free, from `ask_after` on, or until the node is told to stop.
    pub async fn follow(
        &mut self,
        store: &Store,
        tail: &mut watch::Receiver<i64>,
        reads: &mut mpsc::Receiver<Read>,
        stop: &mut watch::Receiver<bool>,
        ask_after: Instant,
        snapshots: Duration,
    ) -> Result<Next, Stop> {
        let mut poll = interval(POLL);
        let mut ask = interval(ASK);
        let mut snapshot = interval(snapshots);
        for timer in [&mut poll, &mut ask, &mut snapshot] {
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        }
        snapshot.reset(); // not at once: a node that just started has nothing new to write
        loop {
            tokio::select! {
                biased;
                () = stopped(stop) => return Ok(Next::Stop),
                read = reads.recv() => match read {
                    Some(read) => self.answer(read),
                    None => return Ok(Next::Stop),
                },
                _ = tail.changed() => self.keep_up(store).await?,
                _ = poll.tick() => self.keep_up(store).await?,
                _ = ask.tick() => {
                    // Read first: a fact this node cannot fold must stop it before it asks.
                    if Instant::now() >= ask_after && { self.keep_up(store).await?; self.lease_free(store).await } {
                        return Ok(Next::Ask);
                    }
                }
                _ = snapshot.tick() => self.snapshot(store),
            }
        }
    }

    /// A store error only delays: the next notification or poll tries again.
    async fn keep_up(&mut self, store: &Store) -> Result<(), Stop> {
        match self.catch_up(store, None).await {
            Err(Stop::Store(error)) => {
                warn!("cannot read the journal: {error}");
                Ok(())
            }
            other => other,
        }
    }

    async fn lease_free(&self, store: &Store) -> bool {
        match store.leader().await {
            Ok(leader) => leader.is_none(),
            Err(error) => {
                warn!("cannot read the lease: {error}");
                false
            }
        }
    }

    fn answer(&mut self, read: Read) {
        let (reply, answer) = answer(read, (&self.state, self.applied), &self.recent, None, &mut self.built);
        drop(reply.send(answer)); // the caller may have given up
    }

    /// Writes the state in the background, then lets go of journal partitions that it covers.
    fn snapshot(&mut self, store: &Store) {
        if self.applied == self.snapshotted || self.snapshot.as_ref().is_some_and(|writing| !writing.is_finished()) {
            return;
        }
        self.snapshotted = self.applied;
        let body = match serde_json::to_vec(&self.state) {
            Ok(body) => body,
            Err(error) => return warn!("cannot write a snapshot: {error}"),
        };
        let (store, seq) = (store.clone(), self.applied);
        self.snapshot = Some(tokio::spawn(async move {
            let written = store.put_snapshot(seq, &body).await;
            for result in [written, store.drop_old_fact_partitions().await] {
                if let Err(error) = result {
                    warn!(seq, "snapshot and partition upkeep: {error}");
                }
            }
        }));
    }
}

/// Hears of commits to the journal for as long as the process lives.
pub async fn tail(store: Store, seen: watch::Sender<i64>) {
    loop {
        match store.listen().await {
            Ok(mut tail) => loop {
                match tail.recv().await {
                    Ok(seq) => drop(seen.send_replace(seq)),
                    Err(error) => {
                        warn!("lost the journal's notifications: {error}");
                        break;
                    }
                }
            },
            Err(error) => warn!("cannot listen to the journal: {error}"),
        }
        tokio::time::sleep(POLL).await;
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn an_overview_is_handed_out_until_it_is_20_builds_old() {
        let now = Cell::new(Instant::now());
        let (mut built, mut builds) = (Built::default(), 0);
        let mut ask = |after: u64, took: u64| {
            now.set(now.get() + Duration::from_millis(after));
            built.get(
                || now.get(),
                || {
                    now.set(now.get() + Duration::from_millis(took));
                    builds += 1;
                    Overview { flows_left_out: builds, ..Default::default() }
                },
            )
        };
        assert_eq!(ask(0, 1).flows_left_out, 1);
        assert_eq!(ask(249, 1).flows_left_out, 1, "a quick build is handed out for a quarter of a second");
        assert_eq!(ask(1, 30).flows_left_out, 2);
        assert_eq!(ask(599, 1).flows_left_out, 2, "a build of 30 ms for 600 ms");
        assert_eq!(ask(1, 1).flows_left_out, 3);
    }
}
