//! A node that does not lead follows the journal: it folds every committed fact, answers reads from that state,
//! writes snapshots, and watches for the lease to come free. It never decides.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ostro_core::fact::{self, Cause, Fact, Feature, RunEnd};
use ostro_core::leader::Leader;
use ostro_core::model::{Ms, RunId};
use ostro_core::state::{FoldError, Run, State, Task, TaskState};
use ostro_proto::console::{FailedBy, Head, Overview};
use ostro_proto::v2::{Agents, GetRunReply, TaskView};
use ostro_store::{Store, StoreError};
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::{Instant, MissedTickBehavior, interval};
use tracing::{info, warn};

use crate::clock;
use crate::hub::{Answer, Leads, Read, Reply};
use crate::node::stopped;
use crate::views::{self, Blocks, MOST_SPANS, Source};
use crate::wire::state_name;

/// How often a standby asks whether the lease is free. A planned hand-off waits for this.
const ASK: Duration = Duration::from_millis(100);
/// Notifications can be lost, so the journal is read this often anyway.
pub const POLL: Duration = Duration::from_secs(1);
pub const PAGE: i64 = 1000;
/// Finished runs whose end state the node remembers.
const RECENT: usize = 10_000;
/// Finished runs whose tasks the node remembers too.
const KEPT: usize = 200;
/// And their tasks in all, so that huge flows cannot fill the memory: 200 runs of 100 tasks, or 5 of the largest.
const KEPT_TASKS: usize = 20_000;
/// How long one overview is handed out at least, and how many times as long as it took to build; the same for what
/// holds ready tasks back. Reads are answered in the node's main loop, so these take no more than about a tenth of it,
/// however many ask. Readers with agents of another epoch, or with none, have it built anew: a console asks a leader
/// for its agents once a second at most, so what its readers bring changes no more often.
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
    /// The state's time when the node loaded it, or the first fact's if it started with an empty one: from then on
    /// the node has seen every fact. 0 until it has seen one.
    pub since: Ms,
    /// `failure-cause` as of the latest fact noted: without it a failure's cause does not tell the task's own code from
    /// the platform. Kept here because a leader's state may already hold a feature that a fact before it did not have.
    tells_causes: bool,
    /// How and when the latest runs ended, `RECENT` of them.
    ends: HashMap<RunId, (RunEnd, Ms)>,
    order: VecDeque<RunId>,
    /// The latest ended runs as they were when they ended, the oldest first: at most `KEPT`, of `KEPT_TASKS` in all.
    kept: VecDeque<(RunId, Run)>,
    /// Of unfinished runs and those kept.
    attempts: HashMap<RunId, Attempts>,
}

/// The attempts of a run. How the latest one of a task goes, or ended, is in the state, which says neither what came
/// before it nor, once it ended, where it ran.
#[derive(Default)]
pub struct Attempts {
    pub latest: HashMap<u16, Attempt>,
    /// Failed attempts that another one followed. A node keeps the latest `MOST_SPANS`, which is all its page draws of
    /// a run: a task may go on failing for as long as its flow lets it. A run from history has those that history read
    /// and whose spans fit.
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
    /// Its failure gave no reason, or that is not known: the one in the state may be of an attempt before it.
    pub no_reason: bool,
    /// Who caused its failure, if it failed.
    pub failed_by: FailedBy,
}

impl Attempt {
    fn new(number: u32, agent: String) -> Self {
        let failed_by = FailedBy::Unknown;
        Self { number, agent, ran: false, started: None, failed: false, ended: None, no_reason: false, failed_by }
    }

    /// The latest attempt of a task, as far as the state keeps it.
    fn of(task: &Task, tells_causes: bool) -> Self {
        // A ready task lost its latest attempt to a failure, or the assignment was abandoned.
        let failures = task.user_failures.saturating_add(task.infra_failures);
        let failed = match task.state {
            TaskState::RetryWait | TaskState::Failed => true,
            TaskState::Ready => task.ended_at.is_some() || failures == task.attempts,
            // Cancelled while it waited for the next attempt: this one had failed by itself.
            TaskState::Cancelled => failures == task.attempts,
            _ => false,
        };
        let cancelled = task.state == TaskState::Cancelled;
        // The state counts failures of each kind but not their order: of two kinds, either may have been the last.
        let failed_by = match (task.suspected, task.user_failures, task.infra_failures) {
            _ if !failed => FailedBy::Unknown,
            (true, ..) => FailedBy::Lost,
            // A reason is journaled only with `failure-cause`, so one here proves that the latest `TaskFailed` came
            // after it was enabled. Without one, a failure of the platform may have been recorded as the task's own.
            (false, 1.., 0) if task.reason.is_some() => FailedBy::Task,
            // Needs no reason: `Cause::Infra` is written only for what is the platform's, and an agent confirmed gone
            // gives none.
            (false, 0, 1..) if tells_causes => FailedBy::Platform,
            _ => FailedBy::Unknown,
        };
        Self {
            ran: failed || task.started_at.is_some() || matches!(task.state, TaskState::Running | TaskState::Succeeded),
            started: task.started_at,
            failed,
            // A cancelled task has the time of its cancellation there: when the attempt failed is gone.
            ended: task.ended_at.filter(|_| !(failed && cancelled)),
            // The state keeps the latest reason that was given, but not by which failure. Of one failure it can only
            // be that one's; of several it may be an older one's, and no reason is better than a wrong one.
            no_reason: task.suspected || failures > 1,
            failed_by,
            ..Self::new(task.attempts, task.agent.clone().unwrap_or_default())
        }
    }
}

impl Recent {
    /// Of a node that starts from this state.
    pub fn new(state: &State) -> Self {
        let tells_causes = state.enabled(Feature::FailureCause);
        let attempts = state.runs().iter().map(|(&run, row)| {
            let tried = (0u16..).zip(&row.tasks).filter(|(_, task)| task.attempts > 0);
            let latest = tried.map(|(position, task)| (position, Attempt::of(task, tells_causes))).collect();
            (run, Attempts { latest, earlier: Vec::new() })
        });
        Self {
            since: state.time(),
            tells_causes,
            ends: HashMap::new(),
            order: VecDeque::new(),
            kept: VecDeque::new(),
            attempts: attempts.collect(),
        }
    }

    /// What a node that saw all of one ended run keeps of it, made of the rows of history: its page is built by the
    /// same code as a node's own.
    pub fn past(run: RunId, end: (RunEnd, Ms), row: Run, attempts: Attempts) -> Self {
        Self {
            since: 0,
            tells_causes: false,
            ends: HashMap::from([(run, end)]),
            order: VecDeque::from([run]),
            kept: VecDeque::from([(run, row)]),
            attempts: HashMap::from([(run, attempts)]),
        }
    }

    /// The facts alone tell it: a leader's state is ahead of the fact by the rest of its decision.
    pub fn note(&mut self, fact: &Fact) {
        if self.since == 0 {
            self.since = fact.at();
        }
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
            Fact::FeatureEnabled { feature: Feature::FailureCause, .. } => self.tells_causes = true,
            &Fact::TaskFailed { at, run, task, cause, ref reason, .. } => {
                let by = match cause {
                    _ if !self.tells_causes => FailedBy::Unknown,
                    Cause::User => FailedBy::Task,
                    Cause::Infra => FailedBy::Platform,
                };
                self.failed(run, task, at, reason.is_none(), by);
            }
            &Fact::AttemptSuspected { at, run, task, .. } => self.failed(run, task, at, true, FailedBy::Lost),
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

    fn failed(&mut self, run: RunId, task: u16, at: Ms, no_reason: bool, by: FailedBy) {
        if let Some(attempt) = self.latest(run, task) {
            (attempt.failed, attempt.ended, attempt.no_reason, attempt.failed_by) = (true, Some(at), no_reason, by);
        }
    }

    /// Keeps a run that ends, as it is then, without its outputs: they take up to a megabyte a task, no page shows
    /// them, and a task's data is then read from history.
    pub fn keep(&mut self, run: RunId, row: &Run) {
        let task = |task: &Task| Task {
            outputs: Vec::new(),
            state: task.state,
            attempts: task.attempts,
            user_failures: task.user_failures,
            infra_failures: task.infra_failures,
            token: task.token,
            agent: task.agent.clone(),
            suspected: task.suspected,
            ready_at: task.ready_at,
            retry_at: task.retry_at,
            reason: task.reason.clone(),
            assigned_at: task.assigned_at,
            started_at: task.started_at,
            ended_at: task.ended_at,
        };
        let row = Run {
            tasks: row.tasks.iter().map(task).collect(),
            flow: row.flow.clone(),
            version: row.version.clone(),
            key: row.key.clone(),
            partition: row.partition.clone(),
            generation: row.generation,
            params: row.params.clone(),
            trigger: row.trigger,
            state: row.state,
            created_at: row.created_at,
            started_at: row.started_at,
            open: row.open,
            active: row.active,
            cancel_at: row.cancel_at,
        };
        self.kept.push_back((run, row));
        let mut tasks: usize = self.kept.iter().map(|(_, row)| row.tasks.len()).sum();
        // The newest always stays, whole.
        while self.kept.len() > KEPT || (tasks > KEPT_TASKS && self.kept.len() > 1) {
            let Some((old, row)) = self.kept.pop_front() else { break };
            tasks -= row.tasks.len();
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
    // Before the fold, which takes the run out of the state. A fact that does not fold stops the node.
    if let Fact::RunFinished { run, .. } = fact
        && let Some(row) = state.run(*run)
    {
        recent.keep(*run, row);
    }
    state.fold(fact)?;
    recent.note(fact);
    Ok(())
}

/// Something built from the whole state, handed out for a while.
struct Fresh<T> {
    at: Instant,
    took: Duration,
    /// The leader with whose agents it was built, by its epoch.
    agents: Option<i64>,
    value: T,
}

impl<T: Clone> Fresh<T> {
    /// What was built, unless it is too old, or was built with other agents than this reader's: neither those of the
    /// last leader nor none are the next one's.
    fn get(built: &Option<Self>, now: Instant, agents: Option<i64>) -> Option<T> {
        let fresh = built.as_ref().filter(|b| now.duration_since(b.at) < FRESH.max(b.took * FRESH_BUILDS));
        fresh.filter(|built| built.agents == agents).map(|built| built.value.clone())
    }
}

/// What a node built last.
#[derive(Default)]
pub struct Built {
    overview: Option<Fresh<Arc<Overview>>>,
    blocks: Option<Fresh<Arc<OnceLock<Blocks>>>>,
}

impl Built {
    /// Builds a page from what holds ready tasks back as it was a moment ago. If that is too old and the page asks for
    /// it, it is worked out anew and kept.
    fn page<P>(&mut self, clock: impl Fn() -> Instant, source: Source<'_>, build: impl FnOnce(&Source<'_>) -> P) -> P {
        let (asked, agents) = (clock(), source.agents.map(|agents| agents.epoch));
        let kept = Fresh::get(&self.blocks, asked, agents);
        let known = kept.is_some();
        let source = Source { blocks: kept.unwrap_or_default(), ..source };
        let page = build(&source);
        if !known && source.blocks.get().is_some() {
            let at = clock();
            // The rest of the page counts too, which only makes it rarer.
            self.blocks = Some(Fresh { at, took: at.duration_since(asked), agents, value: source.blocks });
        }
        page
    }

    /// `agents` lists those of the leader of `epoch`. A leader works its own out, which is spared if nothing is built.
    fn overview(
        &mut self,
        clock: impl Fn() -> Instant,
        source: Source<'_>,
        epoch: Option<i64>,
        agents: impl FnOnce() -> Option<Arc<Agents>>,
        build: impl FnOnce(&Source<'_>) -> Overview,
    ) -> Arc<Overview> {
        let asked = clock();
        if let Some(overview) = Fresh::get(&self.overview, asked, epoch) {
            return overview;
        }
        let agents = agents();
        let value = Arc::new(self.page(&clock, Source { agents: agents.as_deref(), ..source }, build));
        let at = clock();
        self.overview = Some(Fresh { at, took: at.duration_since(asked), agents: epoch, value: value.clone() });
        value
    }
}

/// What a node answers: `leader` is there while it leads.
pub fn answer(
    read: Read,
    (state, seq): (&State, i64),
    recent: &Recent,
    leader: Option<&Leader>,
    built: &mut Built,
) -> (Reply, Result<Answer, tonic::Status>) {
    // This node itself, if it is the leader the reader means.
    let own = |leads: &Leads| leader.filter(|leader| Some(leader.epoch()) == leads.epoch);
    let known = |leads: Leads| own(&leads).map(|leader| Arc::new(views::agents(leader))).or(leads.agents);
    let base = Source { state, recent, seq, agents: None, blocks: Arc::default() };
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
        Read::Overview { leads, reply } => {
            let epoch = own(&leads).map(Leader::epoch).or(leads.agents.as_ref().map(|agents| agents.epoch));
            let overview = built.overview(
                Instant::now,
                base,
                epoch,
                || known(leads),
                |source| {
                    let mut overview = views::overview(source);
                    stamp(&mut overview.head);
                    overview
                },
            );
            (reply, Ok(Answer::Overview(overview)))
        }
        Read::Flow { flow, leads, reply } => {
            let agents = known(leads);
            let source = Source { agents: agents.as_deref(), ..base };
            let mut page = built.page(Instant::now, source, |source| views::flow_page(source, &flow));
            if let Some(page) = &mut page {
                stamp(&mut page.head);
            }
            (reply, Ok(Answer::Flow(page)))
        }
        Read::RunPage { run, specs_of, leads, reply } => {
            let agents = known(leads);
            let source = Source { agents: agents.as_deref(), ..base };
            let mut page =
                built.page(Instant::now, source, |source| views::run_page(source, run, MOST_SPANS, &specs_of));
            if let Some(page) = &mut page {
                stamp(&mut page.head);
            }
            (reply, Ok(Answer::RunPage(page)))
        }
        Read::TaskData { run, task, reply } => {
            (reply, Ok(Answer::TaskData(views::task_data(state, recent, run, &task))))
        }
        Read::TaskLog { run, task, reply } => (reply, Ok(Answer::TaskLog(views::task_log(state, recent, run, &task)))),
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
                let unread = |error: String| Stop::Fault(format!("the snapshot at seq {seq} cannot be read: {error}"));
                let bytes = body.len();
                // On a thread for blocking work: a server that leads loads one too, for history, and must go on.
                let state = spawn_blocking(move || serde_json::from_slice(&body)).await;
                let state = state.map_err(|error| unread(error.to_string()))?;
                let state = state.map_err(|error| unread(error.to_string()))?;
                info!(seq, bytes, "loaded the snapshot");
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
        // Once before the first answer, or that would be of the state the node loaded. Without the database it goes on
        // all the same, as it does below.
        tokio::select! {
            biased;
            () = stopped(stop) => return Ok(Next::Stop),
            kept_up = self.keep_up(store) => kept_up?,
        }
        loop {
            tokio::select! {
                biased;
                () = stopped(stop) => return Ok(Next::Stop),
                _ = tail.changed() => self.keep_up(store).await?,
                _ = poll.tick() => self.keep_up(store).await?,
                _ = ask.tick() => {
                    // Read first: a fact this node cannot fold must stop it before it asks.
                    if Instant::now() >= ask_after && { self.keep_up(store).await?; self.lease_free(store).await } {
                        return Ok(Next::Ask);
                    }
                }
                _ = snapshot.tick() => self.snapshot(store),
                // Last: however many ask, the journal and the lease wait for one answer at most. The other way round,
                // a node would show ever older states as fresh, and never take the lease.
                read = reads.recv() => match read {
                    Some(read) => {
                        self.answer(read);
                        continue;
                    }
                    None => return Ok(Next::Stop),
                },
            }
            // One after each turn of the others: commits that never pause, or a database so slow that the next question
            // is always due, must not keep readers waiting.
            if let Ok(read) = reads.try_recv() {
                self.answer(read);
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

    /// Asks `built` for an overview, a while after the last one was answered; building one takes `took`. Its
    /// `flows_left_out` is how many times the agents were listed, which is once for each build and never without one.
    fn ask(
        built: &mut Built,
        now: &Cell<Instant>,
        lists: &Cell<u32>,
        after: u64,
        took: u64,
        epoch: Option<i64>,
    ) -> u32 {
        now.set(now.get() + Duration::from_millis(after));
        let (state, recent) = (State::default(), Recent::new(&State::default()));
        let source = Source { state: &state, recent: &recent, seq: 0, agents: None, blocks: Arc::default() };
        let agents = || {
            lists.set(lists.get() + 1);
            epoch.map(|epoch| Arc::new(Agents { epoch, ..Default::default() }))
        };
        let overview = built.overview(
            || now.get(),
            source,
            epoch,
            agents,
            |source| {
                assert_eq!(source.agents.map(|agents| agents.epoch), epoch);
                now.set(now.get() + Duration::from_millis(took));
                Overview { flows_left_out: lists.get(), ..Default::default() }
            },
        );
        overview.flows_left_out
    }

    #[test]
    fn a_node_that_started_with_an_empty_state_follows_since_its_first_fact() {
        let (mut state, mut recent) = (State::default(), Recent::new(&State::default()));
        assert_eq!(recent.since, 0);
        for at in [7, 9] {
            fold(&mut state, &mut recent, &Fact::LimitSet { at, name: "x".into(), capacity: 1 }).unwrap();
            assert_eq!(recent.since, 7);
        }
        assert_eq!(Recent::new(&state).since, 9, "a node that loads this state has seen nothing before");
    }

    #[test]
    fn an_overview_is_handed_out_until_it_is_20_builds_old() {
        let (now, mut built, lists) = (Cell::new(Instant::now()), Built::default(), Cell::new(0));
        let mut ask = |after, took| ask(&mut built, &now, &lists, after, took, Some(1));
        assert_eq!(ask(0, 1), 1);
        assert_eq!(ask(249, 1), 1, "a quick build is handed out for a quarter of a second");
        assert_eq!(ask(1, 30), 2);
        assert_eq!(ask(599, 1), 2, "a build of 30 ms for 600 ms");
        assert_eq!(ask(1, 1), 3);
    }

    #[test]
    fn an_overview_is_only_for_readers_with_the_agents_it_was_built_with() {
        let (now, mut built, lists) = (Cell::new(Instant::now()), Built::default(), Cell::new(0));
        let ask = |epoch| ask(&mut built, &now, &lists, 1, 1, epoch);
        let epochs = [None, None, Some(1), Some(1), None, Some(1), Some(2), Some(2), Some(1)];
        assert_eq!(epochs.map(ask), [1, 1, 2, 2, 3, 4, 5, 5, 6]);
    }

    #[test]
    fn what_holds_tasks_back_is_worked_out_once_for_many_pages_and_only_if_one_asks() {
        let now = Cell::new(Instant::now());
        let (state, recent) = (State::default(), Recent::new(&State::default()));
        let [agents, next] = [1, 2].map(|epoch| Agents { epoch, ..Default::default() });
        let mut built = Built::default();
        // Whether this page found it worked out.
        let mut page = |after: u64, asks: bool, agents: Option<&Agents>| {
            now.set(now.get() + Duration::from_millis(after));
            let source = Source { state: &state, recent: &recent, seq: 0, agents, blocks: Arc::default() };
            built.page(
                || now.get(),
                source,
                |source| {
                    let found = source.blocks.get().is_some();
                    if asks {
                        source.blocks();
                        now.set(now.get() + Duration::from_millis(20));
                    }
                    found
                },
            )
        };
        assert!(!page(0, false, None), "nobody asked before");
        assert!(!page(249, true, None), "the page before did not need it, and its age does not count");
        assert!(page(0, true, None));
        assert!(!page(0, true, Some(&agents)), "it was worked out without agents");
        assert!(page(379, true, Some(&agents)));
        assert!(!page(1, true, Some(&agents)), "20 times 20 ms after it was worked out");
        assert!(!page(0, true, Some(&next)), "it was worked out with the last leader's agents");
        assert!(!page(0, true, None), "nor is it for a reader without agents");
    }
}
