//! A node that does not lead follows the journal: it folds every committed fact, answers reads from that state,
//! writes snapshots, and watches for the lease to come free. It never decides.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use ostro_core::fact::{self, Fact, RunEnd};
use ostro_core::model::RunId;
use ostro_core::state::State;
use ostro_proto::v2::{GetRunReply, TaskView};
use ostro_store::{Store, StoreError};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval};
use tracing::{info, warn};

use crate::hub::{Answer, Read};
use crate::node::stopped;
use crate::wire::state_name;

/// How often a standby asks whether the lease is free. A planned hand-off waits for this.
const ASK: Duration = Duration::from_millis(100);
/// Notifications can be lost, so the journal is read this often anyway.
const POLL: Duration = Duration::from_secs(1);
const PAGE: i64 = 1000;
/// Finished runs whose end state the node remembers.
const RECENT: usize = 10_000;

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

/// End states of recently finished runs, for reads. Not journaled state: lost on rebuild.
#[derive(Default)]
pub struct Recent {
    ends: HashMap<RunId, RunEnd>,
    order: VecDeque<RunId>,
}

impl Recent {
    pub fn note(&mut self, fact: &Fact) {
        if let Fact::RunFinished { run, end, .. } = fact {
            self.ends.insert(*run, *end);
            self.order.push_back(*run);
            if self.order.len() > RECENT
                && let Some(old) = self.order.pop_front()
            {
                self.ends.remove(&old);
            }
        }
    }
}

/// What a client sees of a run: in full while unfinished, its end state for a while after.
pub fn view(state: &State, recent: &Recent, run: RunId) -> Option<GetRunReply> {
    let Some(row) = state.run(run) else {
        return recent.ends.get(&run).map(|end| GetRunReply { run, state: state_name(end), ..Default::default() });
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
        Ok(Self { state, applied, recent: Recent::default(), snapshot: None, snapshotted: applied })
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
                self.state.fold(&fact).map_err(|error| Stop::Fault(format!("seq {}: {error}", entry.seq)))?;
                self.recent.note(&fact);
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

    fn answer(&self, read: Read) {
        let (reply, answer) = match read {
            Read::Run { run, reply } => (reply, Answer::View(view(&self.state, &self.recent, run))),
            Read::State { reply } => match serde_json::to_string(&self.state) {
                Ok(json) => (reply, Answer::State { seq: self.applied, json }),
                Err(error) => {
                    drop(reply.send(Err(tonic::Status::internal(error.to_string()))));
                    return;
                }
            },
        };
        drop(reply.send(Ok(answer))); // the caller may have given up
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
