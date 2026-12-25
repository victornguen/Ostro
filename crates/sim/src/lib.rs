//! Deterministic simulator. One seed fixes the flows, the load, and every crash, freeze, delay, duplicate and
//! reordering. A broken invariant panics with its number; running the same seed again reproduces it.

mod db;
mod rng;
mod world;

use ostro_core::fact::Fact;
pub use world::{MINUTE, Plan, SECOND, Stats, World};

/// Runs one seed to the end and returns what happened in it.
pub fn run(seed: u64) -> Stats {
    World::new(seed, Plan::for_seed(seed)).run()
}

/// The facts that [`run`] of the same seed leaves in the journal, in order.
pub fn journal(seed: u64) -> Vec<Fact> {
    World::new(seed, Plan::for_seed(seed)).journal()
}

/// Like [`run`], printing every event.
pub fn trace(seed: u64) -> Stats {
    World::new(seed, Plan::for_seed(seed)).traced().run()
}
