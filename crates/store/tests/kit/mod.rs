//! What the suites share so that they ask the same of Postgres and of YugabyteDB.
#![allow(clippy::unwrap_used, clippy::panic, dead_code)]

use std::cell::RefCell;
use std::sync::Once;
use std::time::{Duration, Instant};

use ostro_store::{OldDays, Store, StoreError};
use sqlx::{AssertSqlSafe, PgPool};
use tracing_subscriber::filter::LevelFilter;

/// The address of the tests' Postgres. `None`, after saying so, without `TEST_DATABASE_URL`.
pub fn server() -> Option<String> {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        // In CI a skipped suite would show as a pass.
        assert!(
            std::env::var_os("CI").is_none(),
            "SKIPPED: TEST_DATABASE_URL is not set (and CI is set, so the suite fails)"
        );
        eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
        return None;
    };
    Some(url)
}

/// A new database of this name on that server, as [`create`] makes it; its address.
pub async fn database(server: &str, name: &str) -> String {
    create(&PgPool::connect(server).await.unwrap(), name).await;
    format!("{}/{name}", server.rsplit_once('/').unwrap().0)
}

thread_local! {
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(vec![]) };
}

/// Writes to [`LOG`]. `#[tokio::test]` runs all of a test, what it spawns and sqlx's connections included, on one
/// thread.
struct Log;

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.with_borrow_mut(|log| log.write(bytes))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// One subscriber for all tests, there before any of them has a connection. With one for each test, `tracing` may learn of
/// sqlx's warnings on the thread of a test that has none, and then never gives them to anybody.
pub fn listen() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        tracing_subscriber::fmt().with_max_level(LevelFilter::WARN).with_ansi(false).with_writer(|| Log).init();
    });
}

/// What has been logged on this test's thread, as a warning or worse, since the last call.
pub fn logged() -> String {
    String::from_utf8(LOG.take()).unwrap()
}

/// Whether `TEST_DATABASE_URL` is a YugabyteDB. A test that can only be true of Postgres says so and ends there.
pub async fn yugabyte(pool: &PgPool) -> bool {
    sqlx::query_scalar("select version() like '%-YB-%'").fetch_one(pool).await.unwrap()
}

/// How long the leader's batch may be behind somebody who waits for a lock no longer than 200 ms: that, and what a busy
/// machine adds.
///
/// YugabyteDB ends a wait for a lock up to 1.8 s late, whatever limit ends it. So the other's wait takes up to 2 s, and
/// the batch's own, which has a limit of 1 s, up to 2.8 s before it is sent again and gets through; 2.98 s were seen. A
/// busy machine has the rest up to 4 s, which is what the 5 s of a lease leave a leader that renews it each second.
pub fn behind_a_lock(yugabyte: bool) -> Duration {
    Duration::from_millis(if yugabyte { 4_000 } else { 700 })
}

/// As a server drops old days: in YugabyteDB a few times, as a lock may be late there with nobody in the way.
pub async fn drop_old_facts(store: &Store, days: i32) -> Result<OldDays, StoreError> {
    let mut tries = store.tries();
    loop {
        match store.drop_old_fact_partitions(days).await {
            Err(error) => tries.again(error).await?,
            dropped => return dropped,
        }
    }
}

pub async fn drop_old_audits(store: &Store, days: i32) -> Result<OldDays, StoreError> {
    let mut tries = store.tries();
    loop {
        match store.drop_old_audit_partitions(days).await {
            Err(error) => tries.again(error).await?,
            dropped => return dropped,
        }
    }
}

/// The same for whatever else drops them, which has to come through. Its future does not go to another thread.
pub async fn tried<T, E: Into<StoreError>>(store: &Store, mut drop: impl AsyncFnMut() -> Result<T, E>) -> T {
    let mut tries = store.tries();
    loop {
        match drop().await {
            Ok(dropped) => return dropped,
            Err(error) => tries.again(error.into()).await.unwrap(),
        }
    }
}

/// A new database in the place of whatever a run before has left under this name.
pub async fn create(admin: &PgPool, name: &str) {
    // Otherwise each table, index and day would be a tablet of its own, and a small node soon has no room for more.
    let how = if yugabyte(admin).await { " with colocation = true" } else { "" };
    drop_if_there(admin, name).await;
    sqlx::raw_sql(AssertSqlSafe(format!("create database {name}{how}"))).execute(admin).await.unwrap();
}

/// The same database by way of `TEST_DATABASE_URL_2`, which is another node of the same cluster, so that two who contend
/// for something meet there from two nodes. Without that variable it is the address itself.
pub fn second(url: &str) -> String {
    let Ok(server) = std::env::var("TEST_DATABASE_URL_2") else { return url.to_owned() };
    format!("{}/{}", server.rsplit_once('/').unwrap().0, url.rsplit_once('/').unwrap().1)
}

/// The database of this address.
pub async fn drop(url: &str) {
    let (server, name) = url.rsplit_once('/').unwrap();
    drop_if_there(&PgPool::connect(&format!("{server}/postgres")).await.unwrap(), name).await;
}

async fn drop_if_there(admin: &PgPool, name: &str) {
    let mut session = admin.acquire().await.unwrap();
    // A drop waits for every session of the server to have heard of it. YugabyteDB's automatic `analyze`, where it is
    // on, opens sessions in the database that is going, which are never up and never hear: without an end of its own
    // one drop would hold up the whole run for ever. The next one comes through.
    sqlx::raw_sql("set statement_timeout = '10s'").execute(&mut *session).await.unwrap();
    for tries in 1.. {
        let sql = format!("drop database if exists {name} with (force)");
        match sqlx::raw_sql(AssertSqlSafe(sql)).execute(&mut *session).await {
            // The catalog changed meanwhile, as it does when another test's database goes: YugabyteDB has one start
            // again.
            Err(sqlx::Error::Database(error)) if matches!(error.code().as_deref(), Some("40001" | "57014")) => {
                assert!(tries < 10, "{error}");
                eprintln!("{name} is dropped again: {error}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            dropped => {
                dropped.unwrap();
                break;
            }
        }
    }
    sqlx::raw_sql("reset statement_timeout").execute(&mut *session).await.unwrap();
}

/// How many rows YugabyteDB has read from its storage for the pages of the audit record in this database: its
/// `pg_stat_user_tables` does not tell. The pages are read by a cursor.
pub async fn rows_read_for_pages(pool: &PgPool) -> i64 {
    let sql = "select coalesce(sum(docdb_rows_scanned), 0)::bigint from pg_stat_statements
               where query like 'fetch % from page'
                 and dbid = (select oid from pg_database where datname = current_database())";
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

/// What keeps whom from a table, as both databases have it.
const KEEPS_OUT: &str = "(values ('AccessShareLock', '{AccessExclusiveLock}'::text[]),
    ('RowShareLock', '{ExclusiveLock,AccessExclusiveLock}'),
    ('RowExclusiveLock', '{ShareLock,ShareRowExclusiveLock,ExclusiveLock,AccessExclusiveLock}'),
    ('ShareUpdateExclusiveLock',
     '{ShareUpdateExclusiveLock,ShareLock,ShareRowExclusiveLock,ExclusiveLock,AccessExclusiveLock}'),
    ('ShareLock',
     '{RowExclusiveLock,ShareUpdateExclusiveLock,ShareRowExclusiveLock,ExclusiveLock,AccessExclusiveLock}'),
    ('ShareRowExclusiveLock', '{RowExclusiveLock,ShareUpdateExclusiveLock,ShareLock,ShareRowExclusiveLock,ExclusiveLock,
      AccessExclusiveLock}'),
    ('ExclusiveLock', '{RowShareLock,RowExclusiveLock,ShareUpdateExclusiveLock,ShareLock,ShareRowExclusiveLock,
      ExclusiveLock,AccessExclusiveLock}'),
    ('AccessExclusiveLock', '{AccessShareLock,RowShareLock,RowExclusiveLock,ShareUpdateExclusiveLock,ShareLock,
      ShareRowExclusiveLock,ExclusiveLock,AccessExclusiveLock}')) as k (wants, by)";

/// How many sessions that `which` holds for wait for a lock: a condition on a row of `pg_stat_activity`.
///
/// In YugabyteDB `pg_stat_activity` does not say that it is a lock that a session waits for, and `pg_locks` does not
/// say which session it is that waits: there it is as many as are at a statement, and no more than wait in this
/// database. So `which` has to hold for everybody who may wait in it just then.
///
/// Nor does `pg_locks` tell there a lock that is waited for from one that is only being asked for, which takes a moment
/// for each table, also for one that is free: both are not granted. So a lock of a table counts only if another
/// transaction has one that keeps it out. A row comes into the view only once it is waited for.
pub async fn waiting(observer: &PgPool, which: &str) -> i64 {
    waiting_beside(observer, which, 0).await
}

/// The same while so many others wait for whom `which` does not hold, as at another node of YugabyteDB: of sessions
/// `pg_stat_activity` has only those of its own node, and of locks `pg_locks` has those of every node.
async fn waiting_beside(observer: &PgPool, which: &str, others: i64) -> i64 {
    let named = format!(
        "select pid from pg_stat_activity where datname = current_database() and state = 'active'
           and pid <> pg_backend_pid() and ({which})"
    );
    if !yugabyte(observer).await {
        let sql = format!("select count(distinct pid) from pg_locks where not granted and pid in ({named})");
        return sqlx::query_scalar(AssertSqlSafe(sql)).fetch_one(observer).await.unwrap();
    }
    let mut session = observer.acquire().await.unwrap();
    // It leaves out transactions that are younger than a second unless it is told not to.
    sqlx::raw_sql("set yb_locks_min_txn_age = 0").execute(&mut *session).await.unwrap();
    let sql = format!(
        "with locks as materialized (
             select relation, mode, granted, to_jsonb(l) -> 'ybdetails' ->> 'transactionid' as by from pg_locks l
             where database = (select oid from pg_database where datname = current_database())),
         waits as (
             select distinct w.by from locks w
             where not w.granted and (w.mode not like '%Lock' or exists (
                 select from locks h, {KEEPS_OUT}
                 where h.granted and h.relation = w.relation and h.by <> w.by
                   and k.wants = w.mode and h.mode = any(k.by))))
         select least((select count(*) from ({named}) n), (select count(*) from waits) - {others})"
    );
    sqlx::query_scalar(AssertSqlSafe(sql)).fetch_one(&mut *session).await.unwrap()
}

/// Returns once so many of them wait, so that the test knows that the race is really on.
pub async fn until_waiting(observer: &PgPool, which: &str, many: i64) {
    until_waiting_beside(observer, which, many, 0).await;
}

/// The same for one of each of these, who are each asked for at the node where they are.
pub async fn until_each_waits(sessions: &[(&PgPool, &str)]) {
    for (observer, which) in sessions {
        until_waiting_beside(observer, which, 1, sessions.len() as i64 - 1).await;
    }
}

/// Returns once a leader's upkeep, which makes the days ahead and drops old ones, waits for somebody who has the journal.
pub async fn until_upkeep_waits(observer: &PgPool) {
    until_waiting(observer, "query like '%keep_fact_partitions(%' or query like '%drop_old_fact_days(%'", 1).await;
}

async fn until_waiting_beside(observer: &PgPool, which: &str, many: i64, others: i64) {
    let start = Instant::now();
    while waiting_beside(observer, which, others).await < many {
        assert!(start.elapsed() < Duration::from_secs(5), "not all of them waited for a lock: {which}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// From now on a batch waits in its `COMMIT` for as long as somebody has the row that [`hold_commits`] takes. By a
/// deferred foreign key, as YugabyteDB has no constraint triggers: what it refers to is looked up, and locked, only
/// then.
pub async fn commits_can_be_held(pool: &PgPool) {
    let sql = "create table gate (seq bigint primary key);
               insert into gate select generate_series(0, 100);
               alter table core_lease add constraint gate foreign key (last_seq) references gate
                   deferrable initially deferred";
    sqlx::raw_sql(sql).execute(pool).await.unwrap();
}

/// Holds up the commit of whatever moves the journal to this seq, until the transaction ends.
pub async fn hold_commits(pool: &PgPool, seq: i64) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("select from gate where seq = $1 for update").bind(seq).execute(&mut *gate).await.unwrap();
    gate
}
