//! Generated from `v2.proto`, the protocol of the core that journals facts, in [`v2`], and from `console.proto`, what a
//! browser may ask a node, in [`console`].

pub mod v2 {
    tonic::include_proto!("ostro.v2");
}

pub mod console {
    tonic::include_proto!("ostro.console.v1");
}

/// What the two files declare, encoded: for tests that must not leave a call out.
pub const DESCRIPTORS: &[u8] = tonic::include_file_descriptor_set!("descriptors");

mod token;

pub use prost;
pub use token::{Bearer, OwnToken, TOKEN_VARIABLES};

/// A run may return several values at once, so messages may be larger than the usual 4 MiB.
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// How many tasks an agent may run at once: one decision may assign them all to it, a fact each.
pub const MOST_CAPACITY: u32 = 1_000;
/// The attempts an `Up` lists: up to its capacity running, and as many finished whose results are not settled yet.
/// The server refuses an `Up` with more capacity or attempts than these.
pub const MOST_ATTEMPTS: usize = 2 * MOST_CAPACITY as usize;
/// The longest name the server takes, in bytes: it ends up in a text column. As in Airflow.
pub const LONGEST_NAME: usize = 250;

/// Metadata key of a refusal by a node that is not the active core. The request had no effect, so a client may try the
/// next node without wondering whether the first one did something.
pub const STANDBY: &str = "ostro-standby";

/// Metadata key of the leader's address in a standby's refusal, when the standby knows it.
pub const LEADER: &str = "ostro-leader";

/// Metadata key of a refusal by a node that has not read who may do what. As for [`STANDBY`], the next one may know.
pub const ROLES_UNREAD: &str = "ostro-roles-unread";

/// The refusal of a node that is not the active core.
pub fn standby() -> tonic::Status {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(STANDBY, tonic::metadata::MetadataValue::from_static("1"));
    tonic::Status::with_metadata(tonic::Code::Unavailable, "this node is a standby", metadata)
}

/// The refusal of a node that is not the active core, pointing at the one that is.
pub fn standby_of(leader: &str) -> tonic::Status {
    let mut status = standby();
    if let Ok(value) = leader.parse() {
        status.metadata_mut().insert(LEADER, value);
    }
    status
}

/// Whether a node said that it is not the active core.
pub fn is_standby(status: &tonic::Status) -> bool {
    status.metadata().contains_key(STANDBY)
}
