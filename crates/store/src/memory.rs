//! The journal in this process's memory, for a run on one machine. It gives the answers of the SQL in `journal.rs`, and
//! `tests/memory.rs` holds both to the same cases.
// ponytail: it keeps every fact, key and audit row until the process ends, behind one lock. That is for one node and a
// run that a person waits for; let go of what a snapshot covers when something longer runs on it.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ostro_core::model::{Ms, RunId};

use crate::journal::check_holder;
use crate::{
    AuditFilter, AuditPage, AuditRow, Entry, Held, LeaderInfo, MOST_BYTES, NewAudit, NewFact, NewKey, Page, StoreError,
};

#[derive(Clone, Default)]
pub(crate) struct Memory(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    /// `None`: nobody has ever led.
    lease: Option<Lease>,
    /// The fact with seq `n` is at `n - 1`.
    facts: Vec<Entry>,
    /// By flow and key. Nothing reads a key's generation back, so it is not kept.
    keys: HashMap<(String, String), RunId>,
    /// The one with id `n` is at `n - 1`.
    audit: Vec<AuditRow>,
    /// Only the latest: the older ones in Postgres are for a person to recover from.
    snapshot: Option<(i64, Vec<u8>)>,
}

struct Lease {
    epoch: i64,
    holder: String,
    address: String,
    /// By the monotonic clock, which is the one that the leader counts its lease with. The wall clock can be set, and
    /// that would end the lease under a leader that still holds it.
    renewed: Instant,
    lasts: Duration,
}

impl Lease {
    /// A lease of no length is over at once, also if the clock has not moved since.
    fn held(&self) -> bool {
        self.renewed.elapsed() < self.lasts
    }

    fn renew(&mut self, lasts: Duration) {
        (self.renewed, self.lasts) = (Instant::now(), lasts);
    }
}

impl State {
    fn last_seq(&self) -> i64 {
        self.facts.len() as i64
    }

    fn lease_of(&mut self, epoch: i64) -> Result<&mut Lease, StoreError> {
        self.lease.as_mut().filter(|lease| lease.epoch == epoch).ok_or(StoreError::Fenced(epoch))
    }
}

/// Without what is in it: values and params may hold secrets.
impl fmt::Debug for Memory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Memory").finish_non_exhaustive()
    }
}

impl Memory {
    /// A panic under the lock leaves nothing half done: each change below is made only after all that can fail.
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn take_over(&self, holder: &str, address: &str, lasts: Duration) -> Result<Option<Held>, StoreError> {
        check_holder(holder)?;
        let mut state = self.state();
        if state.lease.as_ref().is_some_and(Lease::held) {
            return Ok(None);
        }
        let epoch = state.lease.as_ref().map_or(0, |lease| lease.epoch) + 1;
        let (holder, address) = (holder.to_owned(), address.to_owned());
        state.lease = Some(Lease { epoch, holder, address, renewed: Instant::now(), lasts });
        Ok(Some(Held { epoch, last_seq: state.last_seq(), now: wall() }))
    }

    /// The caller has looked at the size of the batch.
    pub fn append(
        &self,
        epoch: i64,
        prev_seq: i64,
        facts: &[NewFact<'_>],
        keys: &[NewKey<'_>],
        audit: &[NewAudit],
        lasts: Duration,
    ) -> Result<i64, StoreError> {
        let mut state = self.state();
        state.lease_of(epoch)?;
        if state.last_seq() != prev_seq {
            return Err(StoreError::Fenced(epoch));
        }
        let mut new = HashMap::with_capacity(keys.len());
        for key in keys {
            let name = (key.flow.to_owned(), key.key.to_owned());
            if state.keys.contains_key(&name) || new.contains_key(&name) {
                return Err(StoreError::KeyClash(format!("{}/{}", key.flow, key.key)));
            }
            new.insert(name, key.run);
        }
        let facts = (prev_seq + 1..).zip(facts).map(|(seq, fact)| Entry {
            seq,
            at: fact.at,
            kind: fact.kind.to_owned(),
            payload: fact.payload.to_owned(),
        });
        let facts: Vec<_> = facts.collect();
        let audit = (state.audit.len() as i64 + 1..).zip(audit.iter().cloned()).map(|(id, row)| {
            let NewAudit { at, by, action, target, details } = row;
            AuditRow { id, at, epoch, by, action: action.into(), target, details }
        });
        let audit: Vec<_> = audit.collect();
        state.lease_of(epoch)?.renew(lasts);
        state.facts.extend(facts);
        state.keys.extend(new);
        state.audit.extend(audit);
        Ok(state.last_seq())
    }

    pub fn release(&self, epoch: i64) -> Result<(), StoreError> {
        self.state().lease_of(epoch)?.renew(Duration::ZERO);
        Ok(())
    }

    pub fn last_seq(&self) -> i64 {
        self.state().last_seq()
    }

    pub fn read_page(&self, seq: i64, limit: i64) -> Page {
        let state = self.state();
        let after = usize::try_from(seq).unwrap_or(0).min(state.facts.len());
        let (read, rest) = state.facts.split_at(after);
        let mut bytes = 0;
        // No payload is over the bound by itself, for `append` takes none: the first fact always fits.
        let fits = |entry: &&Entry| {
            bytes += entry.payload.len();
            bytes <= MOST_BYTES
        };
        let facts: Vec<_> = rest.iter().take(usize::try_from(limit).unwrap_or(0)).take_while(fits).cloned().collect();
        Page { before: read.last().filter(|_| !facts.is_empty()).map(|entry| entry.at), facts }
    }

    pub fn audit(&self, filter: &AuditFilter, limit: usize) -> AuditPage {
        let mut rows: Vec<_> = self.state().audit.iter().filter(|row| filter.takes(row)).cloned().collect();
        rows.sort_by_key(|row| std::cmp::Reverse((row.at, row.id)));
        rows.truncate(limit + 1);
        AuditPage::of(rows, limit)
    }

    pub fn find_key(&self, flow: &str, key: &str) -> Option<RunId> {
        self.state().keys.get(&(flow.to_owned(), key.to_owned())).copied()
    }

    pub fn leader(&self) -> Option<LeaderInfo> {
        let state = self.state();
        let Lease { epoch, holder, address, .. } = state.lease.as_ref().filter(|lease| lease.held())?;
        let (holder, address) = (holder.clone(), address.clone());
        Some(LeaderInfo { epoch: *epoch, holder, address, last_seq: state.last_seq() })
    }

    pub fn put_snapshot(&self, seq: i64, body: &[u8]) -> Result<(), StoreError> {
        let mut state = self.state();
        if state.lease.is_none() || seq > state.last_seq() {
            return Err(StoreError::SnapshotAhead(seq));
        }
        if state.snapshot.as_ref().is_none_or(|(latest, _)| *latest < seq) {
            state.snapshot = Some((seq, body.to_owned()));
        }
        Ok(())
    }

    pub fn latest_snapshot(&self) -> Option<(i64, Vec<u8>)> {
        self.state().snapshot.clone()
    }
}

/// The time that the leader's clock starts from. 0 if this machine's clock is set before 1970.
pub fn wall() -> Ms {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    Ms::try_from(since.as_millis()).unwrap_or(Ms::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panic_under_the_lock_does_not_end_the_journal() {
        let memory = Memory::default();
        let other = memory.clone();
        let panicked = std::thread::spawn(move || {
            let _state = other.state();
            panic!("under the lock, as the test wants it");
        });
        assert!(panicked.join().is_err() && memory.0.is_poisoned());
        assert!(memory.take_over("a", "a:1", Duration::from_secs(300)).unwrap().is_some());
    }
}
