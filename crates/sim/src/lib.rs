//! Deterministic simulator. One seed fixes the DAGs, the load, and every crash, delay, duplicate and reordering.
//! A broken invariant panics; running the same seed again reproduces it.

mod db;
mod rng;
mod world;

pub use world::{Plan, Stats, World};

/// Runs one seed to the end and returns what happened in it.
pub fn run(seed: u64) -> Stats {
    World::new(seed, Plan::chaos(seed)).run()
}
