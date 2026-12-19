//! Pure scheduling core. No I/O, no async, no clock.
//!
//! The core records facts: [`leader::Leader::decide`] turns an input into facts and effects, and
//! [`state::State::fold`] applies facts, the same way on the leader and on every replica. The caller commits the
//! facts first and only then carries out the effects. [`ir`] is a flow version as the compiler publishes it, and
//! [`fact`] the journal's facts and their encoding.

pub mod fact;
pub mod ir;
pub mod leader;
pub mod model;
pub mod schedule;
pub mod state;

/// Working name of the project. Rename it here, in the crate prefix and in the proto package.
pub const PROJECT: &str = "ostro";
