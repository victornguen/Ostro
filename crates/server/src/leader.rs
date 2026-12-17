//! The active core: applies events, writes what changed every 10 ms, and only then sends messages.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use ostro_core::model::{Effect, Event, Ms, PoolRow};
use ostro_core::{Config, Core, SCHEDULED};
use ostro_store::{Batch, Lease, RunFilter, Store, StoreError};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, sleep_until};
use tonic::Status;
use tracing::{info, warn};

use crate::hub::{Command, Hub, Reply};
use crate::wire;

const LEASE: Duration = Duration::from_secs(10);
const RENEW: Duration = Duration::from_secs(3);
const BATCH: Duration = Duration::from_millis(10);
const UPKEEP: Duration = Duration::from_secs(3600);

/// Competes for the lease for as long as the process lives.
pub async fn run(store: Store, holder: String, hub: Arc<Hub>) {
    loop {
        let asked_at = Instant::now();
        match store.take_lease(&holder, LEASE).await {
            Ok(Some(lease)) => {
                info!(epoch = lease.epoch, "took the lease");
                if let Err(error) = lead(&store, lease, asked_at, &hub).await {
                    warn!(epoch = lease.epoch, "stepped down: {error:#}");
                }
                hub.set_leader(None);
            }
            Ok(None) => {}
            Err(error) => warn!("cannot ask for the lease: {error}"),
        }
        sleep(Duration::from_secs(1)).await;
    }
}

/// The database's time at the takeover plus a monotonic clock. All cores agree on it and it never jumps.
// ponytail: follows changes of the database's clock only at the next takeover; re-anchor slowly if that matters.
#[derive(Clone, Copy)]
struct Clock {
    base: Ms,
    at: Instant,
}

impl Clock {
    fn now(&self) -> Ms {
        self.base + self.at.elapsed().as_millis() as Ms
    }

    fn instant(&self, at: Ms) -> Instant {
        self.at + Duration::from_millis(u64::try_from(at - self.base).unwrap_or(0))
    }
}

/// Everything since the last write.
#[derive(Default)]
struct Pending {
    batch: Batch,
    effects: Vec<Effect>,
    replies: Vec<(oneshot::Sender<Reply>, Reply)>,
    flush_at: Option<Instant>,
}

struct Leader<'a> {
    store: &'a Store,
    hub: &'a Hub,
    epoch: i64,
    clock: Clock,
    core: Core,
    pending: Pending,
    /// The batch that is being written. What follows from it waits here.
    writing: Option<JoinHandle<Result<Pending, StoreError>>>,
    /// Until when this node holds the lease for certain, by its own clock.
    valid_until: watch::Receiver<Instant>,
}

async fn lead(store: &Store, lease: Lease, asked_at: Instant, hub: &Hub) -> anyhow::Result<()> {
    let clock = Clock { base: lease.now, at: Instant::now() };
    let (renewed, mut valid_until) = watch::channel(asked_at + LEASE);
    let mut background = JoinSet::new(); // stops its tasks when it is dropped
    background.spawn(renew(store.clone(), lease.epoch, renewed));
    store.keep_partitions().await.context("journal partitions")?;
    background.spawn(upkeep(store.clone()));

    let rows = store.load().await.context("reading the journal")?;
    let no_pool = !rows.pools.iter().any(|pool| pool.name == "default_pool");
    let core = Core::restore(lease.epoch, Config::default(), rows, clock.now())?;
    let (ready, running, runs) = core.load();
    info!(epoch = lease.epoch, ready, running, runs, took = ?clock.at.elapsed(), "active");

    let (commands, mut inbox) = mpsc::channel::<Command>(10_000);
    hub.set_leader(Some(commands));
    let (pending, writing) = (Pending::default(), None);
    let mut leader =
        Leader { store, hub, epoch: lease.epoch, clock, core, pending, writing, valid_until: valid_until.clone() };
    if no_pool {
        leader.apply(Event::PutPool(PoolRow { name: "default_pool".into(), slots: 128 })); // as Airflow does
    }
    loop {
        let expires = *valid_until.borrow_and_update();
        let wakeup = leader.core.next_wakeup().map(|at| clock.instant(at));
        let flush_at = leader.pending.flush_at.filter(|_| leader.writing.is_none());
        tokio::select! {
            biased;
            () = sleep_until(expires) => bail!("the lease could not be renewed in time"),
            changed = valid_until.changed() => changed.context("another core has the lease")?,
            written = finish(&mut leader.writing) => {
                leader.writing = None;
                leader.deliver(written?)?;
            }
            () = sleep_until(flush_at.unwrap_or(expires)), if flush_at.is_some() => leader.write(),
            () = sleep_until(wakeup.unwrap_or(expires)), if wakeup.is_some() => drop(leader.apply(Event::Tick)),
            command = inbox.recv() => leader.obey(command.context("the gateway is gone")?).await?,
        }
    }
}

impl Leader<'_> {
    fn apply(&mut self, event: Event) -> ostro_core::model::Output {
        let mut output = self.core.handle(event, self.clock.now());
        self.pending.batch.changes.append(&mut output.changes);
        self.pending.effects.append(&mut output.effects);
        self.touch();
        output
    }

    fn touch(&mut self) {
        self.pending.flush_at.get_or_insert_with(|| Instant::now() + BATCH);
    }

    async fn obey(&mut self, command: Command) -> anyhow::Result<()> {
        match command {
            Command::Event { event, xcoms, reply } => {
                let output = self.apply(event);
                if output.accepted.is_some() {
                    self.pending.batch.xcoms.extend(xcoms);
                }
                self.pending.replies.extend(reply.map(|reply| (reply, Ok(true))));
            }
            Command::Trigger { dag_id, run_key, logical_at, conf, reply } => {
                let answer = if run_key.starts_with(SCHEDULED) {
                    Err(Status::invalid_argument(format!("run keys starting with {SCHEDULED} belong to the schedule")))
                } else if !self.core.has_dag(&dag_id) {
                    Err(Status::not_found(format!("no DAG {dag_id}")))
                } else if self.core.has_active_run(&dag_id, &run_key) || self.has(&dag_id, by_key(&run_key)).await? {
                    Ok(false)
                } else if let Some(at) = logical_at
                    && self.has(&dag_id, RunFilter { logical_at: vec![at], ..RunFilter::default() }).await?
                {
                    // As in Airflow. Sensors that wait for a run on a date count on finding one.
                    Err(Status::already_exists(format!("{dag_id} has a run with this logical date already")))
                } else {
                    self.apply(Event::Trigger { dag_id, run_key, logical_at, conf });
                    Ok(true)
                };
                self.pending.replies.push((reply, answer));
                self.touch();
            }
        }
        Ok(())
    }

    /// Whether there is such a run. Only the journal knows finished ones, and only once everything before is written.
    // ponytail: the core waits for about one commit per trigger. Look several up at once if triggers come in hundreds
    // per second.
    async fn has(&mut self, dag_id: &str, filter: RunFilter) -> anyhow::Result<bool> {
        while self.writing.is_some() || self.pending.flush_at.is_some() {
            if self.writing.is_none() {
                self.write();
            }
            let written = finish(&mut self.writing).await?;
            self.writing = None;
            self.deliver(written)?;
        }
        Ok(!self.store.find_runs(dag_id, &filter).await?.is_empty())
    }

    fn write(&mut self) {
        let pending = std::mem::take(&mut self.pending);
        let (store, epoch) = (self.store.clone(), self.epoch);
        self.writing = Some(tokio::spawn(async move {
            if !pending.batch.changes.is_empty() {
                store.commit(epoch, &pending.batch).await?;
            }
            Ok(pending)
        }));
    }

    /// Invariant 2: the only place where messages leave, and they come out of a finished write.
    fn deliver(&mut self, written: Pending) -> anyhow::Result<()> {
        if written.batch.changes.is_empty() && Instant::now() >= *self.valid_until.borrow() {
            bail!("the lease ran out"); // no commit has proven that it is still ours
        }
        for effect in written.effects {
            let (worker, message) = wire::to_agent(effect);
            self.hub.send(&worker, message);
        }
        for (reply, answer) in written.replies {
            drop(reply.send(answer)); // the caller may have given up
        }
        Ok(())
    }
}

/// Waits for the write in progress, or forever if there is none.
async fn finish(writing: &mut Option<JoinHandle<Result<Pending, StoreError>>>) -> anyhow::Result<Pending> {
    match writing {
        Some(writing) => Ok(writing.await.context("write task")??),
        None => std::future::pending().await,
    }
}

/// Ends when another core has taken over, which closes the channel.
async fn renew(store: Store, epoch: i64, renewed: watch::Sender<Instant>) {
    loop {
        sleep(RENEW).await;
        let asked_at = Instant::now();
        match store.renew_lease(epoch, LEASE).await {
            Ok(true) => drop(renewed.send(asked_at + LEASE)),
            Ok(false) => return,
            Err(error) => warn!(epoch, "cannot renew the lease: {error}"),
        }
    }
}

async fn upkeep(store: Store) {
    loop {
        sleep(UPKEEP).await;
        for result in [store.keep_partitions().await, store.analyze_journal().await] {
            if let Err(error) = result {
                warn!("journal upkeep: {error}");
            }
        }
    }
}

fn by_key(run_key: &str) -> RunFilter {
    RunFilter { run_keys: vec![run_key.to_owned()], ..RunFilter::default() }
}
