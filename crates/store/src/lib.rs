//! The journal, in Postgres or, for a run on one machine, in memory. This crate holds all SQL.

use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};

mod history;
mod journal;
mod memory;
pub use history::{
    Blame, EndedRun, FailedTask, Gap, History, MOST_ATTEMPTS, MOST_OUTPUT_BYTES, Outcome, PastAttempt, PastOutputs,
    PastRun, PastTask, Pinned, Projector, Reach, Wanted,
};
pub use journal::{Entry, Held, LeaderInfo, MOST_BYTES, MOST_ROWS, NewFact, NewKey, Page, Tail};

/// Sessions that are not a leader's. No holder may take this name: a takeover ends the old holder's sessions by name.
const PLAIN_NAME: &str = "ostro";

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database: {0}")]
    Database(#[from] sqlx::Error),
    #[error("migration: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    /// Invariant 3: another core is active now, or the journal no longer ends where the batch says. Nothing was
    /// written.
    #[error("epoch {0} cannot write: another core has taken the lease, or the journal moved")]
    Fenced(i64),
    /// Nothing was sent.
    #[error("a batch of {rows} rows and {bytes} bytes is over the limit")]
    TooBig { rows: usize, bytes: usize },
    /// A run key is taken already. Nothing was written: the leader that tried is wrong and steps down.
    #[error("run key taken: {0}")]
    KeyClash(String),
    /// The connection failed at or after `COMMIT`: the batch may or may not be in the journal.
    #[error("the outcome of a commit is unknown: {0}")]
    Unknown(sqlx::Error),
    #[error("{0:?} cannot be a session's application name")]
    Holder(String),
    /// A snapshot past the end of the journal would let partitions go that nothing covers.
    #[error("snapshot at seq {0} is past the end of the journal")]
    SnapshotAhead(i64),
    /// Nothing was written.
    #[error("history is no longer at seq {0}: another server moved it")]
    Moved(i64),
}

#[derive(Debug, Clone)]
pub struct Store {
    journal: Journal,
    shard: i16,
}

#[derive(Debug, Clone)]
enum Journal {
    Postgres(PgPool),
    Memory(memory::Memory),
}

impl Store {
    pub async fn connect(url: &str, shard: i16, connections: u32) -> Result<Self, StoreError> {
        let options = journal_options(url)?;
        // A commit that hangs would block the core for good. A core that fails steps down and starts over.
        let options =
            options.application_name(PLAIN_NAME).options([("statement_timeout", "30s"), ("lock_timeout", "10s")]);
        let pool = PgPoolOptions::new().max_connections(connections).acquire_timeout(Duration::from_secs(10));
        Ok(Self { journal: Journal::Postgres(pool.connect_with(options).await?), shard })
    }

    /// A journal of its own in this process's memory, gone with the last clone: they all share it. It answers as one in
    /// Postgres does, but for what is said at each call.
    pub fn memory() -> Self {
        Self { journal: Journal::Memory(memory::Memory::default()), shard: 0 }
    }

    /// Brings the schema up to date. Call it while holding the lease: a migration may lock tables that the active
    /// core writes.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        // In memory there is no schema.
        let Journal::Postgres(pool) = &self.journal else { return Ok(()) };
        // An index build may take longer than any statement of the core. The later setting wins.
        // Not under a leader's name either, so that a takeover cannot end a migration halfway.
        let options = (*pool.connect_options()).clone().application_name(PLAIN_NAME);
        let options = options.options([("statement_timeout", "0")]);
        let pool = PgPoolOptions::new().max_connections(1).connect_with(options).await?;
        let migrated = sqlx::migrate!().run(&pool).await;
        pool.close().await;
        Ok(migrated?)
    }

    /// Creates the schema in a database that has none. An existing one is left to [`Store::migrate`].
    pub async fn create(&self) -> Result<(), StoreError> {
        let Journal::Postgres(pool) = &self.journal else { return Ok(()) }; // as in `migrate`
        let sql = "select to_regclass('core_lease') is null";
        if sqlx::query_scalar(sql).fetch_one(pool).await? {
            self.migrate().await?; // nodes that start together wait for each other there
        }
        Ok(())
    }
}

/// What every session of the journal starts from. The journal's tables have no schema in their names, and Postgres
/// looks first in one named like the role. For a role named `history` that is the schema of the read model, which may
/// share the database: its table of migrations would be taken for the journal's, and no leader could migrate.
// Only for that role: a journal that an operator keeps in another schema must still be found there. Looked for in
// `public`, it would seem to be missing, and an empty one would be made.
fn journal_options(url: &str) -> Result<PgConnectOptions, StoreError> {
    let options: PgConnectOptions = url.parse()?;
    let clash = options.get_username() == history::SCHEMA;
    Ok(if clash { options.options([("search_path", "public")]) } else { options })
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Of the role `history`, Postgres itself would look there first.
    #[test]
    fn a_role_named_as_the_schema_of_history_does_not_find_it_in_the_journals_sessions() {
        let journal = |role: &str| journal_options(&format!("postgres://{role}@db.test/d")).unwrap();
        assert_eq!(journal("history").get_options(), Some("-c search_path=public"));
        assert_eq!(journal("other").get_options(), None, "an operator's own search path stays");
    }
}
