//! A node's life: follow the journal, take the lease when it is free, lead, and after a term rebuild the state from
//! the journal before anything else.

use std::time::Duration;

use ostro_store::Store;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep, timeout};
use tracing::{error, info, warn};

use crate::hub::{Hub, Read};
use crate::leader::{self, LEASE, Term};
use crate::standby::{Follower, Next, Stop};

/// After a term that ended early, the node waits this long before it asks again, doubling up to `LONGEST_PAUSE`: a
/// batch that the journal refuses would come back with every takeover, and so would this node.
const PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(64);
/// Leading for less than this counts as failing to lead.
const STEADY: Duration = Duration::from_secs(60);

pub struct Node {
    pub url: String,
    pub shard: i16,
    /// Unique per process: the next leader ends this node's sessions by this name.
    pub holder: String,
    /// Where clients and agents reach this node.
    pub address: String,
    /// For everything but the leader's own writes.
    pub plain: Store,
    pub snapshots: Duration,
}

/// Returns only when told to stop, after a planned hand-off if it leads.
pub async fn run(node: Node, hub: &Hub, mut reads: mpsc::Receiver<Read>, mut stop: watch::Receiver<bool>) {
    let (seen, mut tail) = watch::channel(0);
    let listener = tokio::spawn(crate::standby::tail(node.plain.clone(), seen));
    let (mut pause, mut ask_after) = (Duration::ZERO, Instant::now());
    'rebuild: loop {
        let mut follower = match Follower::load(&node.plain).await {
            Ok(follower) => follower,
            Err(Stop::Store(error)) => {
                warn!("cannot read the latest snapshot: {error}");
                sleep(PAUSE).await;
                continue;
            }
            Err(Stop::Fault(fault)) => break park(&fault, reads, &mut stop).await,
        };
        loop {
            let next = follower.follow(&node.plain, &mut tail, &mut reads, &mut stop, ask_after, node.snapshots);
            match next.await {
                Ok(Next::Stop) => break 'rebuild,
                Ok(Next::Ask) => {}
                Err(Stop::Fault(fault)) => break 'rebuild park(&fault, reads, &mut stop).await,
                Err(Stop::Store(error)) => warn!("cannot read the journal: {error}"),
            }
            let asked_at = Instant::now();
            let Some(term) = take_over(&node, asked_at).await else { continue };
            // Exactly the journal the lease names: the core decides from nothing else.
            match follower.catch_up(&node.plain, Some(term.held.last_seq)).await {
                Ok(()) => {}
                Err(Stop::Fault(fault)) => break 'rebuild park(&fault, reads, &mut stop).await,
                Err(Stop::Store(error)) => {
                    // The lease runs out by itself; the state is still the fold of committed facts.
                    warn!("cannot read the journal after taking the lease: {error}");
                    continue;
                }
            }
            let result = leader::lead(term, &node.plain, follower, hub, &mut reads, &mut stop).await;
            hub.set_leader(None);
            match result {
                Ok(()) => break 'rebuild,
                Err(error) => warn!("stepped down: {error:#}"),
            }
            pause = if asked_at.elapsed() < STEADY { (pause * 2).clamp(PAUSE, LONGEST_PAUSE) } else { PAUSE };
            ask_after = Instant::now() + pause;
            // The state held facts that may never have been committed.
            continue 'rebuild;
        }
    }
    listener.abort();
}

async fn take_over(node: &Node, asked_at: Instant) -> Option<Term> {
    // A fresh connection for every term: one whose batch timed out may still have a `COMMIT` waiting.
    let own = match Store::connect_as(&node.url, node.shard, &node.holder).await {
        Ok(own) => own,
        Err(error) => {
            warn!("cannot connect to take the lease: {error}");
            return None;
        }
    };
    // The takeover commits on its own, and a commit can wait without end for a synchronous standby.
    match timeout(LEASE, own.take_over(&node.holder, &node.address, LEASE)).await {
        Ok(Ok(Some(held))) => {
            info!(epoch = held.epoch, last_seq = held.last_seq, "took the lease");
            Some(Term { own, held, asked_at })
        }
        Ok(Ok(None)) => None,
        Ok(Err(error)) => {
            warn!("cannot take the lease: {error}");
            None
        }
        Err(_) => {
            warn!("taking the lease took too long");
            None
        }
    }
}

/// The node stops following and never leads, but keeps serving as a gateway until it is told to stop.
async fn park(fault: &str, reads: mpsc::Receiver<Read>, stop: &mut watch::Receiver<bool>) {
    error!("stopped following the journal and will not lead: {fault}");
    drop(reads); // reads are refused from now on
    stopped(stop).await;
}

/// Returns once the node is told to stop. Holds nothing across awaits, so the futures that wait for it stay `Send`.
pub async fn stopped(stop: &mut watch::Receiver<bool>) {
    drop(stop.wait_for(|stop| *stop).await);
}
