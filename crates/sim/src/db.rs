//! The journal as the store keeps it: one lease row, the facts in order with the epoch that wrote each, and the
//! run keys. A batch is appended in one fenced step, as the store's single statement does it.

use std::collections::BTreeMap;

use ostro_core::fact::{Fact, decode, encode};

pub type Ms = i64;
pub type RunId = i64;

/// A leader that commits nothing for this long loses the lease.
pub const LEASE: Ms = 5_000;

#[derive(Default)]
pub struct Db {
    pub epoch: i64,
    pub holder: Option<usize>,
    /// By the database's own clock, the simulation's true time.
    pub expires_at: Ms,
    facts: Vec<Fact>,
    writers: Vec<i64>,
    keys: BTreeMap<(String, String), RunId>,
    hash: Fnv,
}

/// The batch's epoch or its idea of the journal's end is out of date: nothing was written.
#[derive(Debug)]
pub struct Fenced;

impl Db {
    pub fn len(&self) -> usize {
        self.facts.len()
    }

    pub fn facts(&self) -> &[Fact] {
        &self.facts
    }

    /// The epoch that wrote the fact at this position.
    pub fn writer(&self, seq: usize) -> i64 {
        self.writers[seq]
    }

    pub fn run_of(&self, flow: &str, key: &str) -> Option<RunId> {
        self.keys.get(&(flow.to_owned(), key.to_owned())).copied()
    }

    /// Equal for two runs of the same seed.
    pub fn hash(&self) -> u64 {
        self.hash.0
    }

    /// Takes an expired lease: the new epoch and the journal's length.
    pub fn take_over(&mut self, node: usize, now: Ms) -> Option<(i64, usize)> {
        if now <= self.expires_at {
            return None;
        }
        self.epoch += 1;
        self.holder = Some(node);
        self.expires_at = now + LEASE;
        Some((self.epoch, self.facts.len()))
    }

    /// A planned hand-off: the lease is free at once.
    pub fn release(&mut self, epoch: i64, now: Ms) {
        if epoch == self.epoch {
            self.holder = None;
            self.expires_at = now - 1;
        }
    }

    /// Appends the facts and renews the lease, or does nothing at all.
    pub fn append(&mut self, epoch: i64, prev: usize, facts: &[Fact], now: Ms) -> Result<(), Fenced> {
        if epoch != self.epoch {
            return Err(Fenced);
        }
        if prev != self.facts.len() {
            return Err(Fenced);
        }
        for fact in facts {
            let (kind, bytes) = encode(fact).expect("every fact can be encoded");
            let stored = decode(kind, &bytes).expect("every encoded fact can be decoded");
            assert_eq!(&stored, fact, "invariant 4: a fact changed in its stored form");
            if let Fact::RunCreated { run, flow, key, .. } = &stored {
                let other = self.keys.insert((flow.clone(), key.clone()), *run);
                assert!(other.is_none(), "invariant 8: key {key} of flow {flow} made runs {other:?} and {run}");
            }
            self.hash.write(kind.as_bytes());
            self.hash.write(&bytes);
            self.facts.push(stored);
            self.writers.push(epoch);
        }
        self.expires_at = now + LEASE;
        Ok(())
    }
}

/// FNV-1a: the same value on every platform and toolchain, unlike the standard library's hasher.
struct Fnv(u64);

impl Default for Fnv {
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl Fnv {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}
