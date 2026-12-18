//! Generated from `ostro.proto`.

tonic::include_proto!("ostro.v1");

/// A run may return several values at once, so messages may be larger than the usual 4 MiB.
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// Metadata key of a refusal by a node that is not the active core. The request had no effect, so a client may try the
/// next node without wondering whether the first one did something.
pub const STANDBY: &str = "ostro-standby";

/// The refusal of a node that is not the active core.
pub fn standby() -> tonic::Status {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(STANDBY, tonic::metadata::MetadataValue::from_static("1"));
    tonic::Status::with_metadata(tonic::Code::Unavailable, "this node is a standby", metadata)
}

/// Whether a node said that it is not the active core.
pub fn is_standby(status: &tonic::Status) -> bool {
    status.metadata().contains_key(STANDBY)
}
