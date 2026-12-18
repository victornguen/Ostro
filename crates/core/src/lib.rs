//! Pure scheduling state machine: `(state, event, now) -> (changes, effects)`.
//!
//! No I/O, no async, no clock. The caller commits `changes` to the journal first and only then carries out
//! `effects`. Rebuilding a [`Core`] from the committed rows gives the same state back.

pub mod graph;
mod machine;
pub mod model;
pub mod schedule;
pub mod trigger;

pub use machine::{Config, Core, IdsExhausted, RestoreError, Rows, SCHEDULED, Snapshot};

/// Working name of the project. Rename it here, in the crate prefix and in the proto package.
pub const PROJECT: &str = "ostro";
