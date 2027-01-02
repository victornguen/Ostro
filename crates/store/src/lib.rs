//! The journal, in Postgres or, for a run on one machine, in memory. This crate holds all SQL. YugabyteDB is a Postgres
//! here, but for what `database.rs` and the places that ask it say.

use std::borrow::Cow;
use std::time::Duration;

use sqlx::migrate::{MigrateError, Migrator};
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPoolOptions};
use sqlx::{AssertSqlSafe, ConnectOptions, Connection};
use tokio::sync::watch;
use tokio::time::{sleep, timeout};

mod access;
mod archive;
mod audit;
mod database;
mod history;
mod journal;
mod memory;
mod pool;
pub use access::{Access, AccessChange, Changed};
pub use archive::{ArchivedDay, Archiver, Day};
pub use audit::{Actor, AuditFilter, AuditPage, AuditRow, NewAudit};
pub use database::{Database, Tries};
pub use history::{
    Blame, EndedRun, FailedTask, Gap, History, MOST_ATTEMPTS, MOST_OUTPUT_BYTES, MOST_REMOVED_RUNS, OldRuns, Outcome,
    PastAttempt, PastOutputs, PastRun, PastTask, Pinned, Projector, Reach, Wanted,
};
pub use journal::{Entry, Held, LeaderInfo, MOST_BYTES, MOST_ROWS, NewFact, NewKey, OldDays, Page, Tail};

use pool::Pool;

/// Sessions that are not a leader's. No holder may take this name: a takeover ends the old holder's sessions by name.
const PLAIN_NAME: &str = "ostro";

/// Where `changes/` is recorded. Not in sqlx's own table, `_sqlx_migrations`: builds from before this one refuse to lead
/// once that has a row they do not know, so it holds the first migration alone for ever.
const CHANGES: &str = "schema_change";
/// The lock that nodes take in turn to run `changes/`, for all shards of the database. Not sqlx's, a single big integer:
/// those older builds wait for that one at the start of each term, and a long change would cost them the lease. Nor
/// history's, whose first number is another.
const CHANGES_LOCK: (i32, i32) = (1_751_741_301, 0);
/// The longest between two tries to get that lock.
const TURN_AGAIN: Duration = Duration::from_millis(250);
/// Between two looks whether Postgres still has the session that changes the schema. The longest that one look may take,
/// and the start of that session.
const LOOK: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database: {0}")]
    Database(#[from] sqlx::Error),
    #[error("migration: {0}")]
    Migration(#[from] MigrateError),
    /// What is missing, and how to have it.
    #[error("this database cannot be used: {0}")]
    Unfit(String),
    /// Until [`Store::migrate`] has succeeded, this build must not lead.
    #[error("the schema lacks what this build needs: {0}")]
    Lacks(String),
    /// Postgres no longer has the session, or never answered. What it had committed stays.
    #[error("the connection that changes the schema is lost")]
    Lost,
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
    /// In a day of the journal, facts are missing between these two.
    #[error("the journal's day {day} has a hole: after seq {after} comes seq {next}")]
    Hole { day: Day, after: i64, next: i64 },
    /// A record past the end of its day would let a late fact go that is in no archive.
    #[error("the journal's day {day} has no facts from seq {first_seq} to {last_seq}: it is not recorded")]
    NotOfDay { day: Day, first_seq: i64, last_seq: i64 },
    /// Nothing was written.
    #[error("history is no longer at seq {0}: another server moved it")]
    Moved(i64),
    /// Nothing was written. It left with its last run, and is to be given to [`Projector::apply_with`].
    #[error("history no longer has the version of a flow that a run is of")]
    NoVersion,
    /// Nothing was written.
    #[error("there is no role {0:?}")]
    NoRole(String),
    /// Nothing was written.
    #[error("the role {role:?} is given by {grants} grants")]
    Granted { role: String, grants: i64 },
    /// Nothing was written.
    #[error("there are {most} {what} already, which is as many as there can be")]
    Full { what: &'static str, most: i64 },
    /// A read was given up.
    #[error("the answer took longer than it may")]
    Slow,
    /// As a lock that is not waited for any longer, where the database ends the wait as it ends any statement.
    #[error("somebody else had a row for longer than it is waited for")]
    RowHeld,
    /// It is the oldest, and not even by itself did it leave the history in time. Nothing was changed.
    #[error("run {run} of the flow {flow:?} alone takes too long to remove")]
    LargeRun { run: ostro_core::model::RunId, flow: String },
    #[error("a journal in memory has no roles")]
    NoRoles,
}

impl StoreError {
    /// A lock was not waited for any longer: somebody else has the table or the row. Nothing was changed.
    pub fn locked(&self) -> bool {
        matches!(self, Self::RowHeld)
            || matches!(self, Self::Database(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03"))
    }

    /// What the database calls its refusal, of a migration too.
    fn code(&self) -> Option<Cow<'_, str>> {
        match self {
            Self::Database(error)
            | Self::Migration(MigrateError::Execute(error) | MigrateError::ExecuteMigration(error, _)) => {
                error.as_database_error()?.code()
            }
            _ => None,
        }
    }

    /// Postgres ended the statement, as it took longer than it may. Nothing was changed.
    pub fn cancelled(&self) -> bool {
        matches!(self, Self::Database(sqlx::Error::Database(error)) if error.code().as_deref() == Some(audit::CANCELLED))
    }
}

#[derive(Debug, Clone)]
pub struct Store {
    journal: Journal,
    shard: i16,
    /// `None`: in memory.
    database: Option<Database>,
    /// The `last_seq` of the latest commit, for the task that tells the others. Only a leader's store has it, and only
    /// in a database that can tell them.
    committed: Option<watch::Sender<i64>>,
}

#[derive(Debug, Clone)]
enum Journal {
    Postgres(Pool),
    Memory(memory::Memory),
}

impl Store {
    pub async fn connect(url: &str, shard: i16, connections: u32) -> Result<Self, StoreError> {
        let options = journal_options(url)?;
        // A commit that hangs would block the core for good. A core that fails steps down and starts over.
        let options = options.application_name(PLAIN_NAME).options([
            ("lock_timeout", "10s"),
            // As the leader's: each time a connection falls silent, Postgres would keep the session for hours.
            ("tcp_keepalives_idle", "5"),
            ("tcp_keepalives_interval", "1"),
            ("tcp_keepalives_count", "3"),
        ]);
        let pool = PgPoolOptions::new().max_connections(connections).acquire_timeout(Duration::from_secs(10));
        let pool = Pool::new(pool, options, Duration::from_secs(30));
        // A server that cannot connect is not to start, nor one whose database lacks what it needs.
        let database = Some(pool.run(Database::of).await?);
        Ok(Self { journal: Journal::Postgres(pool), shard, database, committed: None })
    }

    /// A journal of its own in this process's memory, gone with the last clone: they all share it. It answers as one in
    /// Postgres does, but for what is said at each call.
    pub fn memory() -> Self {
        Self { journal: Journal::Memory(memory::Memory::default()), shard: 0, database: None, committed: None }
    }

    /// `None`: the journal is in memory.
    pub fn database(&self) -> Option<&Database> {
        self.database.as_ref()
    }

    /// Whether followers are told of commits. If not, [`Store::listen`] gives a tail that never says anything, and they
    /// learn of a commit when they next look.
    pub fn notifies(&self) -> bool {
        self.database.as_ref().is_some_and(|database| !database.yugabyte)
    }

    /// How often to try what may be tried again there: [`Store::drop_old_fact_partitions`] and
    /// [`Store::drop_old_audit_partitions`]. Not done by them, as whoever drops in the name of an epoch has to look
    /// before each try whether it still is the one.
    pub fn tries(&self) -> Tries {
        Tries::of(self.yugabyte())
    }

    /// To be waited for after each transaction that drops old days, or makes new ones, before whatever locks the leader's
    /// tables next: in YugabyteDB long enough for the writes that queued behind it, in Postgres not at all. A wait for a
    /// lock takes about two seconds there, and with two in a row a write may be behind both, and the lease runs out.
    pub async fn room(&self) {
        if self.yugabyte() {
            sleep(database::AGAIN).await;
        }
    }

    fn yugabyte(&self) -> bool {
        self.database.as_ref().is_some_and(|database| database.yugabyte)
    }

    /// Brings the schema up to date, for as long as that takes. Other nodes lead meanwhile, of this build and of older
    /// ones, so never call it under a lease. After an error it may be called again.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        // In memory there is no schema.
        let Journal::Postgres(pool) = &self.journal else { return Ok(()) };
        // Not under a leader's name, so that a takeover cannot end a change halfway.
        let options = pool.connect_options().application_name(PLAIN_NAME).options([
            // The later setting wins.
            ("statement_timeout", "0"),
            // A node that froze or vanished must not keep the locks of its change, nor the turn. Nor may a session stay
            // that waits for a word which got lost: `ended` would take it for one at work.
            ("idle_in_transaction_session_timeout", "5s"),
            ("idle_session_timeout", "5s"),
            ("tcp_keepalives_idle", "5"),
            ("tcp_keepalives_interval", "1"),
            ("tcp_keepalives_count", "3"),
        ]);
        let start = async {
            let mut connection = options.connect().await?;
            let sql = "select pid, backend_start::text from pg_stat_activity where pid = pg_backend_pid()";
            let session: (i32, String) = sqlx::query_as(sql).fetch_one(&mut connection).await?;
            Ok::<_, sqlx::Error>((connection, session))
        };
        let (mut connection, session) = timeout(LOOK, start).await.map_err(|_| StoreError::Lost)??;
        // No limit for the change itself, which may be long. But this side would wait for ever for a host that vanished.
        let migrated = tokio::select! {
            biased;
            migrated = migrate(&mut connection, self.yugabyte()) => migrated,
            () = ended(&options, &session) => return Err(StoreError::Lost),
        };
        // Whatever became of it, this session has nothing more to say, and its end gives the turn to the next node.
        drop(timeout(LOOK, connection.close()).await);
        migrated
    }

    /// [`StoreError::Lacks`] while the schema lacks a change that this build needs. One query. What a newer build has
    /// added does not matter.
    pub async fn check_schema(&self) -> Result<(), StoreError> {
        let Journal::Postgres(pool) = &self.journal else { return Ok(()) }; // as in `migrate`
        let sql = AssertSqlSafe(format!("select version, checksum from {CHANGES}"));
        let there: Vec<(i64, Vec<u8>)> = match pool.run(async |c| sqlx::query_as(sql).fetch_all(c).await).await {
            // No such table: no change was ever made here.
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("42P01") => vec![],
            there => there?,
        };
        let changes = changes();
        let lacks = changes.iter().filter(|change| {
            !there.iter().any(|(version, checksum)| *version == change.version && *checksum == *change.checksum)
        });
        let lacks: Vec<_> = lacks.map(|change| format!("{:04} {}", change.version, change.description)).collect();
        if lacks.is_empty() { Ok(()) } else { Err(StoreError::Lacks(lacks.join(", "))) }
    }

    /// Creates the schema in a database that has none. An existing one is left to [`Store::migrate`].
    pub async fn create(&self) -> Result<(), StoreError> {
        let Journal::Postgres(pool) = &self.journal else { return Ok(()) }; // as in `migrate`
        let sql = "select to_regclass('core_lease') is null";
        if pool.run(async |c| sqlx::query_scalar(sql).fetch_one(c).await).await? {
            self.migrate().await?; // nodes that start together wait for each other there
        }
        Ok(())
    }
}

/// What was added to the schema after its first migration, which stays alone in its directory.
fn changes() -> Migrator {
    let mut changes = sqlx::migrate!("./changes");
    changes.dangerous_set_table_name(CHANGES);
    changes.set_locking(false);
    // Those of newer builds, which only add.
    changes.set_ignore_missing(true);
    changes
}

// `run_direct` for the reason that is given in `history.rs`.
async fn migrate(connection: &mut PgConnection, yugabyte: bool) -> Result<(), StoreError> {
    let mut tries = Tries::of(yugabyte);
    while let Err(error) = sqlx::migrate!().run_direct(None, &mut *connection, false).await {
        tries.again(error.into()).await?;
    }
    // Asked for again and again, not waited for in a statement: that would hold an old snapshot for as long, and an index
    // that the node before builds concurrently waits until there is none.
    // At first after a moment: nodes that make a new database together serve nobody before that is done.
    let mut pause = Duration::from_millis(10);
    let turn = "select pg_try_advisory_lock($1, $2)";
    while !sqlx::query_scalar(turn).bind(CHANGES_LOCK.0).bind(CHANGES_LOCK.1).fetch_one(&mut *connection).await? {
        sleep(pause).await;
        pause = (pause * 2).min(TURN_AGAIN);
    }
    // How long a change that sets no limit of its own waits for a lock: as little as the upkeep of partitions, since the
    // leader's writes queue behind it.
    sqlx::raw_sql("set lock_timeout = '200ms'").execute(&mut *connection).await?;
    // Each change is a transaction of its own, and those that were made are not made again.
    let mut tries = Tries::of(yugabyte);
    while let Err(error) = changes().run_direct(None, &mut *connection, false).await {
        tries.again(error.into()).await?;
    }
    Ok(())
}

/// Returns once Postgres no longer has this session. Asked on a connection of its own each time: those of a pool may be
/// as dead as the session's.
async fn ended(options: &PgConnectOptions, (pid, since): &(i32, String)) {
    loop {
        sleep(LOOK).await;
        let look = async {
            let mut connection = options.connect().await?;
            // With its start: after a failover another session may have the number.
            let sql = "select exists (select from pg_stat_activity where pid = $1 and backend_start::text = $2)";
            let there: bool = sqlx::query_scalar(sql).bind(pid).bind(since).fetch_one(&mut connection).await?;
            drop(connection.close().await);
            Ok::<_, sqlx::Error>(there)
        };
        // A look that fails tells nothing of the session.
        if let Ok(Ok(false)) = timeout(LOOK, look).await {
            return;
        }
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

// The suites' kit names this crate as they do.
#[cfg(test)]
extern crate self as ostro_store;
#[cfg(test)]
#[path = "../tests/kit/mod.rs"]
mod kit;

#[cfg(test)]
mod tests {
    use super::*;

    /// A second file here would keep every older build from leading. It belongs in `changes/`.
    #[test]
    fn the_first_migration_stays_alone() {
        assert_eq!(sqlx::migrate!().iter().map(|migration| migration.version).collect::<Vec<_>>(), [1]);
    }

    /// As Postgres says it of the session's socket.
    #[tokio::test]
    async fn postgres_looks_whether_anybody_is_at_the_other_end_of_a_plain_session() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            assert!(std::env::var_os("CI").is_none(), "SKIPPED: TEST_DATABASE_URL is not set (and CI is set)");
            return eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
        };
        let admin = sqlx::PgPool::connect(&url).await.unwrap();
        kit::create(&admin, "ostro_test_keepalives").await;
        let url = format!("{}/ostro_test_keepalives", url.rsplit_once('/').unwrap().0);
        let store = Store::connect(&url, 0, 1).await.unwrap();
        let Journal::Postgres(pool) = &store.journal else { panic!("in memory") };
        let sql = "select array[current_setting('tcp_keepalives_idle'), current_setting('tcp_keepalives_interval'),
                                current_setting('tcp_keepalives_count')]";
        let set: Vec<String> = pool.run(async |c| sqlx::query_scalar(sql).fetch_one(c).await).await.unwrap();
        assert_eq!(set, ["5", "1", "3"]);
        kit::drop(&url).await;
    }

    /// Of the role `history`, Postgres itself would look there first.
    #[test]
    fn a_role_named_as_the_schema_of_history_does_not_find_it_in_the_journals_sessions() {
        let journal = |role: &str| journal_options(&format!("postgres://{role}@db.test/d")).unwrap();
        assert_eq!(journal("history").get_options(), Some("-c search_path=public"));
        assert_eq!(journal("other").get_options(), None, "an operator's own search path stays");
    }
}
