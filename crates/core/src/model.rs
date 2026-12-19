//! Types that the modules and the crates around the core share.

/// Milliseconds since the Unix epoch. Always passed in, never read from a clock.
pub type Ms = i64;
pub type RunId = i64;
