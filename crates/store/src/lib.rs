//! The journal in Postgres. This crate holds all SQL.

use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};

mod journal;
pub use journal::{Entry, Held, LeaderInfo, MOST_BYTES, MOST_ROWS, NewFact, NewKey, Tail};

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
    KeyClash(sqlx::Error),
    /// The connection failed at or after `COMMIT`: the batch may or may not be in the journal.
    #[error("the outcome of a commit is unknown: {0}")]
    Unknown(sqlx::Error),
    #[error("{0:?} cannot be a session's application name")]
    Holder(String),
    /// A snapshot past the end of the journal would let partitions go that nothing covers.
    #[error("snapshot at seq {0} is past the end of the journal")]
    SnapshotAhead(i64),
}

#[derive(Debug, Clone)]
pub struct Store {
    pool: PgPool,
    shard: i16,
}

impl Store {
    pub async fn connect(url: &str, shard: i16, connections: u32) -> Result<Self, StoreError> {
        let options: PgConnectOptions = url.parse()?;
        // A commit that hangs would block the core for good. A core that fails steps down and starts over.
        let options =
            options.application_name(PLAIN_NAME).options([("statement_timeout", "30s"), ("lock_timeout", "10s")]);
        let pool = PgPoolOptions::new().max_connections(connections).acquire_timeout(Duration::from_secs(10));
        Ok(Self { pool: pool.connect_with(options).await?, shard })
    }

    /// Brings the schema up to date. Call it while holding the lease: a migration may lock tables that the active
    /// core writes.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        // An index build may take longer than any statement of the core. The later setting wins.
        // Not under a leader's name either, so that a takeover cannot end a migration halfway.
        let options = (*self.pool.connect_options()).clone().application_name(PLAIN_NAME);
        let options = options.options([("statement_timeout", "0")]);
        let pool = PgPoolOptions::new().max_connections(1).connect_with(options).await?;
        let migrated = sqlx::migrate!().run(&pool).await;
        pool.close().await;
        Ok(migrated?)
    }

    /// Creates the schema in a database that has none. An existing one is left to [`Store::migrate`].
    pub async fn create(&self) -> Result<(), StoreError> {
        let sql = "select to_regclass('core_lease') is null";
        if sqlx::query_scalar(sql).fetch_one(&self.pool).await? {
            self.migrate().await?; // nodes that start together wait for each other there
        }
        Ok(())
    }
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}
