//! Generated from `ostro.proto`.

tonic::include_proto!("ostro.v1");

/// A run may return several values at once, so messages may be larger than the usual 4 MiB.
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
