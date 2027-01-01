//! Which days of the journal are archived, and what may be dropped, against a real Postgres. Needs `TEST_DATABASE_URL`,
//! and says so when it is missing.
#![allow(clippy::unwrap_used)]

use std::cell::RefCell;
use std::sync::Once;
use std::time::{Duration, Instant};

use ostro_store::{ArchivedDay, Archiver, Day, MOST_BYTES, NewFact, OldDays, Store, StoreError};
use sqlx::PgPool;
use tracing_subscriber::filter::LevelFilter;

const LEASE: Duration = Duration::from_secs(60);
const DAY: i64 = 24 * 60 * 60 * 1000;
/// 2020-01-01 00:00:01 UTC, and the day after: long before any partition that upkeep makes.
const FIRST: i64 = 1_577_836_801_000;
const SECOND: i64 = FIRST + DAY;

/// A journal that somebody leads, in a database of its own.
struct Journal {
    url: String,
    db: PgPool,
    leader: Store,
    /// As what does not lead has it: a standby, or whoever archives.
    plain: Store,
    now: i64,
}

impl Journal {
    async fn start(name: &str) -> Option<Self> {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            // In CI a skipped suite would show as a pass.
            assert!(
                std::env::var_os("CI").is_none(),
                "SKIPPED: TEST_DATABASE_URL is not set (and CI is set, so the suite fails)"
            );
            eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
            return None;
        };
        listen();
        let admin = PgPool::connect(&url).await.unwrap();
        let name = format!("ostro_test_archive_{name}");
        for sql in [format!("drop database if exists {name} with (force)"), format!("create database {name}")] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
        }
        let url = format!("{}/{name}", url.rsplit_once('/').unwrap().0);
        let plain = Store::connect(&url, 0, 2).await.unwrap();
        plain.create().await.unwrap();
        plain.keep_partitions().await.unwrap();
        let (leader, now) = lead(&url, 0).await;
        Some(Self { db: PgPool::connect(&url).await.unwrap(), url, leader, plain, now })
    }

    async fn drop(self) {
        let (server, name) = self.url.rsplit_once('/').unwrap();
        let admin = PgPool::connect(&format!("{server}/postgres")).await.unwrap();
        let sql = format!("drop database {name} with (force)");
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
    }

    /// The partition for the UTC day of this moment, as upkeep would have made it then.
    async fn partition(&self, at: i64) {
        self.partition_of("fact", at).await;
    }

    async fn partition_of(&self, table: &str, at: i64) {
        let sql = "select format('create table %I partition of %I for values from (%L) to (%L)',
                                 $2 || '_' || to_char(day, 'YYYYMMDD'), $2, day || 'Z', day + 1 || 'Z')
                   from (select (from_ms($1) at time zone 'utc')::date as day) d";
        let sql: String = sqlx::query_scalar(sql).bind(at).bind(table).fetch_one(&self.db).await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&self.db).await.unwrap();
    }

    /// One batch, with a fact at each of these times. Returns the journal's last seq.
    async fn append(&self, times: &[i64]) -> i64 {
        append(&self.leader, times).await
    }

    /// The partitions of the days of 2020 that are still there.
    async fn old(&self) -> Vec<String> {
        let sql = "select relname::text from pg_class where relname like 'fact\\_2020%' and relkind = 'r' order by 1";
        sqlx::query_scalar(sql).fetch_all(&self.db).await.unwrap()
    }

    /// How many days old the past partitions of this table are, the oldest first.
    async fn ages(&self, table: &str) -> Vec<i32> {
        let sql = "select current_date - to_date(right(relname, 8), 'YYYYMMDD') as age from pg_class
                   where relkind = 'r' and relname ~ ('^' || $1 || '_[0-9]{8}$')
                     and to_date(right(relname, 8), 'YYYYMMDD') < current_date order by 1 desc";
        sqlx::query_scalar(sql).bind(table).fetch_all(&self.db).await.unwrap()
    }

    /// The UTC date so many days ago, as the store writes it.
    async fn date(&self, age: i32) -> Option<String> {
        let sql = "select (current_date - $1)::text";
        Some(sqlx::query_scalar(sql).bind(age).fetch_one(&self.db).await.unwrap())
    }

    async fn count(&self, sql: &'static str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(&self.db).await.unwrap()
    }

    /// A batch that has written the journal's next fact at this time, and is open: a drop waits for it at that day.
    async fn late(&self, at: i64) -> sqlx::Transaction<'static, sqlx::Postgres> {
        let mut batch = self.db.begin().await.unwrap();
        let sql = "with lease as (update core_lease set last_seq = last_seq + 1 where shard = 0 returning last_seq)
                   insert into fact select 0, last_seq, from_ms($1), 'test', '' from lease";
        sqlx::query(sql).bind(at).execute(&mut *batch).await.unwrap();
        batch
    }

    fn spawn_drop(&self) -> tokio::task::JoinHandle<Result<OldDays, StoreError>> {
        let plain = self.plain.clone();
        tokio::spawn(async move { plain.drop_old_fact_partitions(30).await })
    }

    /// Returns once so many drops wait for a lock.
    async fn dropping(&self, drops: i64) {
        let waits = "select count(*) from pg_stat_activity where query like '%drop_old_fact_days%'
                     and wait_event_type = 'Lock' and datname = current_database()";
        until(async || self.count(waits).await == drops, "the drop never waited").await;
    }

    async fn archiver(&self) -> Archiver {
        self.plain.archiver().await.unwrap().unwrap()
    }
}

/// Holder names are unique per database and shard: takeovers end sessions by that name.
async fn lead(url: &str, shard: i16) -> (Store, i64) {
    let holder = format!("{}-{shard}", url.rsplit_once('/').unwrap().1);
    let store = Store::connect_as(url, shard, &holder).await.unwrap();
    let held = store.take_over(&holder, "a:1", LEASE).await.unwrap().unwrap();
    (store, held.now)
}

async fn append(leader: &Store, times: &[i64]) -> i64 {
    let facts: Vec<_> = times.iter().map(|&at| NewFact { at, kind: "test", payload: b"{}" }).collect();
    leader.append(1, leader.last_seq().await.unwrap(), &facts, &[], &[], LEASE).await.unwrap()
}

/// What an archiver does with the next day that is due, without writing it anywhere.
async fn archive(archiver: &mut Archiver) -> Result<Option<(String, i64, i64)>, StoreError> {
    let Some(day) = archiver.next_day().await? else { return Ok(None) };
    let mut seqs: Vec<i64> = vec![];
    loop {
        let page = archiver.facts(&day, seqs.last().copied().unwrap_or(0), 2).await?;
        if page.is_empty() {
            break;
        }
        seqs.extend(page.iter().map(|entry| entry.seq));
    }
    let (first, last) = (seqs[0], seqs[seqs.len() - 1]);
    archiver.record(&day, first, last).await?;
    Ok(Some((day.to_string(), first, last)))
}

fn done(day: &str, first: i64, last: i64) -> Option<(String, i64, i64)> {
    Some((day.to_owned(), first, last))
}

thread_local! {
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(vec![]) };
}

/// Writes to [`LOG`]. `#[tokio::test]` runs all of a test, sqlx's connections included, on one thread.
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
fn listen() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        tracing_subscriber::fmt().with_max_level(LevelFilter::WARN).with_ansi(false).with_writer(|| Log).init();
    });
}

/// What Postgres has warned this test of since the last call.
fn warned() -> String {
    String::from_utf8(LOG.take()).unwrap()
}

#[tokio::test]
async fn a_day_is_dropped_only_once_it_is_archived_and_behind_the_snapshots() {
    let Some(journal) = Journal::start("both").await else { return };
    journal.partition(FIRST).await;
    journal.partition(SECOND).await;
    let now = journal.now;
    assert_eq!(journal.append(&[FIRST, FIRST, SECOND, SECOND + 1, SECOND + 2, now, now]).await, 7);
    let mut archiver = journal.archiver().await;
    let both = ["fact_20200101", "fact_20200102"];

    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, both, "neither archived nor behind a snapshot");
    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-01", 1, 2));
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, both, "no snapshot covers the archived day");
    // Of the second day only a part.
    journal.plain.put_snapshot(4, b"state").await.unwrap();
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, both[1..], "the first day is archived and covered");
    journal.plain.put_snapshot(7, b"state").await.unwrap();
    sqlx::raw_sql("delete from snapshot where seq = 4").execute(&journal.db).await.unwrap();
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, both[1..], "the second day is covered and not archived");
    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-02", 3, 5));
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert!(journal.old().await.is_empty(), "the second day is both");

    assert_eq!(archive(&mut archiver).await.unwrap(), None);
    let left: Vec<_> = journal.plain.read_after(0, 10).await.unwrap().iter().map(|entry| entry.seq).collect();
    assert_eq!(left, [6, 7], "recent days stay");
    let recent = "select count(*) from pg_inherits where inhparent = 'fact'::regclass";
    assert_eq!(journal.count(recent).await, 8, "today and the seven days ahead");
    journal.drop().await;
}

/// The rule is in the function that every build calls by its name, those from before it too.
#[tokio::test]
async fn a_node_that_does_not_archive_drops_nothing_unarchived() {
    let Some(journal) = Journal::start("older_node").await else { return };
    journal.partition(FIRST).await;
    journal.append(&[FIRST, FIRST, journal.now]).await;
    // Its turn is over at once, and no server archives any more.
    drop(journal.archiver().await);
    journal.plain.put_snapshot(3, b"state").await.unwrap();
    let as_before = "select drop_old_fact_partitions(30)";
    sqlx::raw_sql(as_before).execute(&journal.db).await.unwrap();
    assert_eq!(journal.old().await, ["fact_20200101"]);
    // What a server from before sends has the number as a value.
    sqlx::query("select drop_old_fact_partitions($1)").bind(30_i32).execute(&journal.db).await.unwrap();
    assert_eq!(journal.old().await, ["fact_20200101"]);
    journal.drop().await;
}

fn days(gone: i32, more: i32, waiting: i32, up_to: Option<String>) -> OldDays {
    OldDays { gone, more, waiting, up_to }
}

#[tokio::test]
async fn a_day_goes_when_it_is_older_than_the_age_and_not_before() {
    let Some(journal) = Journal::start("age").await else { return };
    for age in [41, 40, 31, 30] {
        journal.partition(journal.now - age * DAY).await;
        journal.partition_of("audit", journal.now - age * DAY).await;
    }
    for (kept, oldest, left) in [(40, 41, vec![40, 31, 30]), (39, 40, vec![31, 30]), (30, 31, vec![30])] {
        let gone = days(1, 0, 0, journal.date(oldest).await);
        assert_eq!(journal.plain.old_fact_partitions(kept).await.unwrap(), gone);
        assert_eq!(journal.plain.drop_old_fact_partitions(kept).await.unwrap(), gone);
        assert_eq!(journal.ages("fact").await, left);
        assert_eq!(journal.plain.old_audit_partitions(kept).await.unwrap(), gone);
        assert_eq!(journal.plain.drop_old_audit_partitions(kept).await.unwrap(), gone);
        assert_eq!(journal.ages("audit").await, left);
    }
    for table in ["fact", "audit"] {
        let ahead = "select count(*) from pg_inherits where inhparent = $1::regclass";
        let there: i64 = sqlx::query_scalar(ahead).bind(table).fetch_one(&journal.db).await.unwrap();
        assert_eq!(there, 9, "{table}: today, the seven days ahead and the one kept");
    }
    journal.drop().await;
}

/// Twenty old days, of which the newest three are behind no snapshot: eight at a time go, the oldest first, and an older
/// build's call takes no more than that either.
#[tokio::test]
async fn at_most_eight_days_go_at_a_time() {
    let Some(journal) = Journal::start("eight").await else { return };
    let old: Vec<i64> = (31..=50).rev().map(|age| journal.now - age * DAY).collect();
    for &at in &old {
        journal.partition(at).await;
        journal.partition_of("audit", at).await;
    }
    journal.append(&old).await;
    journal.plain.put_snapshot(17, b"state").await.unwrap();
    let plain = &journal.plain;
    let ages = |from: i32| (31..=from).rev().collect::<Vec<_>>();

    assert_eq!(plain.old_fact_partitions(30).await.unwrap(), days(17, 0, 3, journal.date(34).await));
    assert_eq!(journal.ages("fact").await, ages(50), "to ask drops nothing");
    assert_eq!(plain.drop_old_fact_partitions(30).await.unwrap(), days(8, 9, 3, journal.date(43).await));
    assert_eq!(journal.ages("fact").await, ages(42));
    // What a server from before sends.
    sqlx::query("select drop_old_fact_partitions($1)").bind(30_i32).execute(&journal.db).await.unwrap();
    assert_eq!(journal.ages("fact").await, ages(34));
    assert_eq!(plain.drop_old_fact_partitions(30).await.unwrap(), days(1, 0, 3, journal.date(34).await));
    assert_eq!(plain.drop_old_fact_partitions(30).await.unwrap(), days(0, 0, 3, None));
    assert_eq!(journal.ages("fact").await, ages(33), "no snapshot covers these");

    assert_eq!(plain.old_audit_partitions(30).await.unwrap(), days(20, 0, 0, journal.date(31).await));
    for (gone, more, up_to) in [(8, 12, 43), (8, 4, 35), (4, 0, 31)] {
        assert_eq!(journal.ages("audit").await.len(), (gone + more) as usize);
        let went = plain.drop_old_audit_partitions(30).await.unwrap();
        assert_eq!(went, days(gone, more, 0, journal.date(up_to).await));
    }
    assert_eq!(plain.drop_old_audit_partitions(30).await.unwrap(), OldDays::default());
    assert_eq!(warned(), "");
    journal.drop().await;
}

/// A server of an older build goes on with the sessions that it has, which hold its statement prepared.
#[tokio::test]
async fn an_older_builds_session_goes_on_after_the_change() {
    let Some(journal) = Journal::start("older_session").await else { return };
    // As 0003 left it.
    let before = include_str!("../changes/0003_drop_only_archived_days.sql");
    let before = before[before.find("create or replace function drop_old").unwrap()..].to_owned();
    let undo = "drop function old_fact_days; drop function drop_old_fact_days; drop function old_audit_days;
                drop function drop_old_audit_days; delete from schema_change where version = 6;";
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("{undo}{before}"))).execute(&journal.db).await.unwrap();
    let mut session = journal.db.acquire().await.unwrap();
    for changed in [false, true] {
        if changed {
            journal.plain.migrate().await.unwrap();
        }
        journal.partition(FIRST).await;
        for _ in 0..2 {
            let call = sqlx::query("select drop_old_fact_partitions($1)").bind(30_i32);
            call.execute(&mut *session).await.unwrap();
        }
        assert!(journal.old().await.is_empty());
    }
    drop(session);
    journal.drop().await;
}

/// Somebody who reads the record in a transaction that stays open, as a dump does, keeps its days and nothing else.
#[tokio::test]
async fn a_reader_of_the_audit_keeps_its_old_days_for_as_long_as_it_reads() {
    let Some(journal) = Journal::start("audit_reader").await else { return };
    journal.partition_of("audit", FIRST).await;
    journal.partition(FIRST).await;
    let mut dump = journal.db.begin().await.unwrap();
    sqlx::query("select from audit").execute(&mut *dump).await.unwrap();
    let asked = Instant::now();
    let error = journal.plain.drop_old_audit_partitions(1).await.unwrap_err();
    assert!(error.locked(), "{error}");
    assert!(asked.elapsed() < Duration::from_secs(2), "{:?}", asked.elapsed());
    assert_eq!(journal.plain.old_audit_partitions(1).await.unwrap().gone, 1, "to ask waits for nobody");
    assert_eq!(journal.plain.drop_old_fact_partitions(30).await.unwrap().gone, 1);
    dump.rollback().await.unwrap();
    assert_eq!(journal.plain.drop_old_audit_partitions(1).await.unwrap().gone, 1);
    journal.drop().await;
}

#[tokio::test]
async fn without_an_archive_the_drop_is_as_before() {
    let Some(journal) = Journal::start("never_on").await else { return };
    journal.partition(FIRST).await;
    journal.append(&[FIRST, FIRST, journal.now]).await;
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, ["fact_20200101"], "no snapshot covers it");
    journal.plain.put_snapshot(1, b"state").await.unwrap();
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, ["fact_20200101"], "the snapshot covers a part of it");
    sqlx::raw_sql("update snapshot set seq = 2").execute(&journal.db).await.unwrap();
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert!(journal.old().await.is_empty());
    assert_eq!(journal.count("select count(*) from fact_archiving").await, 0);
    assert_eq!(warned(), "");
    journal.drop().await;
}

/// The snapshot here is of a seq that the journal has not reached, which no store writes: so only the archive can be
/// what keeps the late fact.
#[tokio::test]
async fn a_late_fact_makes_an_archived_day_due_again_and_keeps_it() {
    let Some(journal) = Journal::start("late").await else { return };
    journal.partition(FIRST).await;
    journal.append(&[FIRST, FIRST]).await;
    sqlx::raw_sql("insert into snapshot (shard, seq, body) values (0, 100, '')").execute(&journal.db).await.unwrap();
    let mut archiver = journal.archiver().await;
    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-01", 1, 2));
    assert_eq!(archiver.next_day().await.unwrap(), None);

    assert_eq!(journal.append(&[FIRST]).await, 3);
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, ["fact_20200101"]);
    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-01", 1, 3), "the whole day again");
    assert_eq!(archiver.next_day().await.unwrap(), None);

    // The next late batch has written its fact and waits in `COMMIT` until the test lets it go.
    sqlx::raw_sql(
        "create function wait_at_commit() returns trigger language plpgsql as
             $$ begin perform pg_advisory_xact_lock(7); return null; end $$;
         create constraint trigger wait_at_commit after update on core_lease deferrable initially deferred
             for each row execute function wait_at_commit();",
    )
    .execute(&journal.db)
    .await
    .unwrap();
    let mut gate = journal.db.acquire().await.unwrap();
    sqlx::query("select pg_advisory_lock(7)").execute(&mut *gate).await.unwrap();
    let late = tokio::spawn({
        let leader = journal.leader.clone();
        async move { append(&leader, &[FIRST]).await }
    });
    let waits = "select count(*) from pg_stat_activity
                 where query = 'COMMIT' and wait_event_type = 'Lock' and datname = current_database()";
    until(async || journal.count(waits).await == 1, "the batch never waited in COMMIT").await;
    let upkeep = journal.spawn_drop();
    journal.dropping(1).await;
    // As long as a commit takes on a busy disk. The drop waits for it, or it would be put off until the next upkeep.
    tokio::time::sleep(Duration::from_millis(500)).await;
    sqlx::query("select pg_advisory_unlock(7)").execute(&mut *gate).await.unwrap();
    assert_eq!(late.await.unwrap(), 4);
    upkeep.await.unwrap().unwrap();
    assert_eq!(journal.old().await, ["fact_20200101"], "a committed fact that is in no archive was dropped");

    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-01", 1, 4));
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert!(journal.old().await.is_empty());
    journal.drop().await;
}

async fn until(is: impl AsyncFn() -> bool, otherwise: &str) {
    let start = Instant::now();
    while !is().await {
        assert!(start.elapsed() < Duration::from_secs(5), "{otherwise}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn a_day_with_a_hole_is_never_recorded() {
    let Some(journal) = Journal::start("hole").await else { return };
    journal.partition(FIRST).await;
    journal.append(&[FIRST, FIRST, FIRST, FIRST, FIRST, journal.now]).await;
    sqlx::raw_sql("delete from fact where seq = 3").execute(&journal.db).await.unwrap();
    let mut archiver = journal.archiver().await;
    let day = archiver.next_day().await.unwrap().expect("no day is due");
    let hole = |read: Result<_, StoreError>| match read {
        Err(error @ StoreError::Hole { after: 2, next: 4, .. }) => error.to_string(),
        other => panic!("{other:?}"),
    };
    let said = "the journal's day 2020-01-01 has a hole: after seq 2 comes seq 4";
    assert_eq!(hole(archiver.facts(&day, 0, 10).await.map(drop)), said, "within a page");
    assert_eq!(hole(archiver.facts(&day, 2, 10).await.map(drop)), said, "between two pages");
    assert_eq!(hole(archive(&mut archiver).await.map(drop)), said);
    assert_eq!(journal.count("select count(*) from fact_archive").await, 0);
    assert_eq!(archiver.next_day().await.unwrap(), Some(day), "it stays due");
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, ["fact_20200101"]);
    journal.drop().await;
}

/// Late facts with a seq up to a last one that is too high would be taken for archived, and dropped. A first one that is not
/// the day's would mislead who reads the archive.
#[tokio::test]
async fn a_day_is_recorded_only_from_and_up_to_facts_of_its_own() {
    let Some(journal) = Journal::start("ends").await else { return };
    journal.partition(FIRST).await;
    journal.partition(SECOND).await;
    journal.append(&[FIRST, SECOND, SECOND, journal.now]).await;
    let mut archiver = journal.archiver().await;
    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-01", 1, 1));
    let day = archiver.next_day().await.unwrap().unwrap();
    // Seqs 1 and 4 are there, on other days.
    for (first, last) in [(2, 4), (2, 5), (1, 3), (-5, 3), (3, 2)] {
        let refused = archiver.record(&day, first, last).await.map_err(|error| error.to_string());
        let said = format!("the journal's day 2020-01-02 has no facts from seq {first} to {last}: it is not recorded");
        assert_eq!(refused, Err(said));
    }
    assert_eq!(archiver.next_day().await.unwrap(), Some(day));
    journal.drop().await;
}

/// The other end of the record is in `a_late_fact_makes_an_archived_day_due_again_and_keeps_it`.
#[tokio::test]
async fn a_fact_before_the_first_that_is_recorded_makes_the_day_due_again_and_keeps_it() {
    let Some(journal) = Journal::start("before").await else { return };
    journal.partition(FIRST).await;
    journal.append(&[FIRST, FIRST, journal.now]).await;
    journal.plain.put_snapshot(3, b"state").await.unwrap();
    let mut archiver = journal.archiver().await;
    let day = archiver.next_day().await.unwrap().unwrap();
    archiver.record(&day, 2, 2).await.unwrap();
    assert_eq!(archiver.next_day().await.unwrap(), Some(day));
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, ["fact_20200101"]);
    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-01", 1, 2));
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert!(journal.old().await.is_empty());
    journal.drop().await;
}

/// A drop has judged the first day when a shard begins to archive, and is held up at the second one.
#[tokio::test]
async fn a_day_that_an_archiver_is_given_is_not_dropped_by_a_drop_that_had_begun() {
    let Some(journal) = Journal::start("switched").await else { return };
    journal.partition(FIRST).await;
    journal.partition(SECOND).await;
    journal.append(&[FIRST, SECOND]).await;
    journal.plain.put_snapshot(2, b"state").await.unwrap();
    let late = journal.late(SECOND).await;
    let drop = journal.spawn_drop();
    journal.dropping(1).await;
    let archiver = tokio::spawn({
        let plain = journal.plain.clone();
        async move {
            let mut archiver = plain.archiver().await.unwrap().unwrap();
            (archiver.next_day().await.unwrap().map(|day| day.to_string()), Instant::now(), archiver)
        }
    });
    let waits = "select count(*) from pg_stat_activity where query like 'insert into fact_archiving%'
                 and wait_event_type = 'Lock' and datname = current_database()";
    until(async || archiver.is_finished() || journal.count(waits).await == 1, "no archiver came").await;
    let released = Instant::now();
    late.commit().await.unwrap();
    drop.await.unwrap().unwrap();
    let (given, at, _archiver) = archiver.await.unwrap();
    println!("the first archiver had its day {:?} after the drop could go on", at.saturating_duration_since(released));
    assert_eq!(journal.old().await, ["fact_20200102"], "the snapshot does not cover the late fact");
    assert_eq!(given.as_deref(), Some("2020-01-02"), "a day that was going was handed out");
    journal.drop().await;
}

/// The leader's of the hour and a standby's after its snapshot. Each would wait for what the other one has.
#[tokio::test]
async fn drops_at_the_same_time_take_turns() {
    let Some(journal) = Journal::start("two_drops").await else { return };
    journal.partition(FIRST).await;
    journal.partition(SECOND).await;
    journal.append(&[FIRST, SECOND]).await;
    sqlx::raw_sql("insert into snapshot (shard, seq, body) values (0, 100, '')").execute(&journal.db).await.unwrap();
    let late = journal.late(FIRST).await;
    let drops = [journal.spawn_drop(), journal.spawn_drop()];
    journal.dropping(2).await;
    late.commit().await.unwrap();
    for drop in drops {
        drop.await.unwrap().unwrap();
    }
    assert!(journal.old().await.is_empty());
    journal.drop().await;
}

/// The reverse of what a drop does for a late batch: `fact` itself is not waited for as long, since every batch of the leader
/// queues behind.
#[tokio::test]
async fn the_leader_does_not_queue_for_long_behind_a_drop() {
    let Some(journal) = Journal::start("queue").await else { return };
    journal.partition(FIRST).await;
    journal.append(&[FIRST, journal.now]).await;
    journal.plain.put_snapshot(2, b"state").await.unwrap();
    // As a dump does.
    let mut dump = journal.db.begin().await.unwrap();
    sqlx::raw_sql("lock table only fact in access share mode").execute(&mut *dump).await.unwrap();
    let drop = journal.spawn_drop();
    journal.dropping(1).await;
    let sent = Instant::now();
    journal.append(&[journal.now]).await;
    let refused = drop.await.unwrap().unwrap_err().to_string();
    let behind = sent.elapsed();
    println!("a batch was behind the drop for {behind:?}");
    assert!(refused.contains("lock timeout"), "{refused}");
    // 200 ms, and what a busy machine adds.
    assert!(behind < Duration::from_millis(700), "{behind:?}");
    dump.rollback().await.unwrap();
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert!(journal.old().await.is_empty());
    journal.drop().await;
}

/// Such a transaction does not see what was committed while it waited for a lock: a late fact would go unseen.
#[tokio::test]
async fn a_drop_that_would_not_see_late_facts_refuses() {
    let Some(journal) = Journal::start("isolation").await else { return };
    journal.partition(FIRST).await;
    journal.append(&[FIRST, journal.now]).await;
    journal.plain.put_snapshot(2, b"state").await.unwrap();
    for level in ["repeatable read", "serializable"] {
        let name = journal.url.rsplit_once('/').unwrap().1;
        let sql = format!("alter database {name} set default_transaction_isolation = '{level}'");
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&journal.db).await.unwrap();
        let store = Store::connect(&journal.url, 0, 1).await.unwrap();
        let refused = store.drop_old_fact_partitions(30).await.unwrap_err().to_string();
        let said =
            format!("old days of the journal are dropped only at the isolation level read committed, not {level}");
        assert!(refused.contains(&said), "{refused}");
        assert_eq!(journal.old().await, ["fact_20200101"]);
    }
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert!(journal.old().await.is_empty(), "the sessions from before have the usual level");
    journal.drop().await;
}

#[tokio::test]
async fn an_archiver_that_lost_its_lock_records_nothing() {
    let Some(journal) = Journal::start("lost").await else { return };
    journal.partition(FIRST).await;
    journal.append(&[FIRST, FIRST]).await;
    let mut lost = journal.archiver().await;
    let day = lost.next_day().await.unwrap().expect("no day is due");
    assert_eq!(lost.facts(&day, 0, 10).await.unwrap().len(), 2);
    // The one session with a lock of two numbers whose second is the shard.
    let sql = "select count(pg_terminate_backend(pid, 5000)) from pg_locks l
               where locktype = 'advisory' and objsubid = 2 and objid = 0
                 and l.database = (select oid from pg_database where datname = current_database())";
    assert_eq!(journal.count(sql).await, 1);

    let mut next = journal.archiver().await;
    assert_eq!(next.next_day().await.unwrap(), Some(day.clone()), "the same day");
    let refused = lost.record(&day, 1, 2).await;
    assert!(matches!(refused, Err(StoreError::Database(_))), "{refused:?}");
    assert_eq!(journal.count("select count(*) from fact_archive").await, 0);
    next.record(&day, 1, 2).await.unwrap();
    assert_eq!(journal.count("select count(*) from fact_archive").await, 1);
    journal.drop().await;
}

#[tokio::test]
async fn one_archiver_at_a_time_for_a_shard() {
    let Some(journal) = Journal::start("turns").await else { return };
    let one = journal.archiver().await;
    assert!(journal.plain.archiver().await.unwrap().is_none());
    let other_shard = Store::connect(&journal.url, 1, 1).await.unwrap();
    let other = other_shard.archiver().await.unwrap();
    assert!(other.is_some(), "another shard's archiver does not wait for this one's");
    let on = "select shard, since::text from fact_archiving order by shard";
    let first: Vec<(i16, String)> = sqlx::query_as(on).fetch_all(&journal.db).await.unwrap();
    assert_eq!(first.iter().map(|row| row.0).collect::<Vec<_>>(), [0, 1]);
    drop(one);
    // Postgres ends a session a moment after its connection.
    until(async || journal.plain.archiver().await.unwrap().is_some(), "the lock was never free again").await;
    let again: Vec<(i16, String)> = sqlx::query_as(on).fetch_all(&journal.db).await.unwrap();
    assert_eq!(first, again, "archiving is switched on once");
    journal.drop().await;
}

#[tokio::test]
async fn a_day_is_due_a_full_day_after_it_ended() {
    let Some(journal) = Journal::start("due").await else { return };
    let (now, yesterday, before) = (journal.now, journal.now - DAY, journal.now - 2 * DAY);
    // A day without facts is there too, and is not given.
    for at in [FIRST, before, yesterday] {
        journal.partition(at).await;
    }
    journal.append(&[before, before, yesterday, now]).await;
    let sql = "select to_char(from_ms($1) at time zone 'utc', 'YYYY-MM-DD')";
    let due: String = sqlx::query_scalar(sql).bind(before).fetch_one(&journal.db).await.unwrap();
    // The days are those of UTC, whatever the zone of a session. In one of these two it is another day by now.
    let given_in = async |zone: &str| {
        let mut session = journal.db.acquire().await.unwrap();
        sqlx::query("select set_config('timezone', $1, false)").bind(zone).execute(&mut *session).await.unwrap();
        let sql = "select to_char(next_unarchived_fact_day(0::smallint), 'YYYY-MM-DD')";
        let given: Option<String> = sqlx::query_scalar(sql).fetch_one(&mut *session).await.unwrap();
        session.close().await.unwrap();
        given
    };
    let (east, west) = ("Etc/GMT-14", "Etc/GMT+12");
    assert_eq!([given_in(east).await, given_in(west).await], [Some(due.clone()), Some(due.clone())]);
    let mut archiver = journal.archiver().await;
    assert_eq!(archive(&mut archiver).await.unwrap(), done(&due, 1, 2));
    assert_eq!(archiver.next_day().await.unwrap(), None, "yesterday or today was given");
    assert_eq!([given_in(east).await, given_in(west).await], [None, None]);
    journal.drop().await;
}

/// A page is cut as the journal's others are: `a_page_ends_before_the_fact_that_takes_it_over_the_bound`.
#[tokio::test]
async fn the_facts_of_a_day_come_in_pages_and_as_they_were_written() {
    let Some(journal) = Journal::start("pages").await else { return };
    journal.partition(FIRST).await;
    journal.partition(SECOND).await;
    let (half, most) = (vec![b'y'; MOST_BYTES / 2], vec![b'x'; MOST_BYTES]);
    let written: [(i64, &[u8]); 7] = [
        (FIRST, b"0"),
        (SECOND, b"\x00\xff"),
        (SECOND + 1, &half),
        (SECOND + 2, &half),
        (SECOND + 3, b""),
        (SECOND + 4, &most),
        (journal.now, b"7"),
    ];
    for (seq, (at, payload)) in (0..).zip(written) {
        journal.leader.append(1, seq, &[NewFact { at, kind: "test", payload }], &[], &[], LEASE).await.unwrap();
    }
    let mut archiver = journal.archiver().await;
    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-01", 1, 1));
    let day = archiver.next_day().await.unwrap().expect("no day is due");
    let mut page = async |after, limit| {
        let page = archiver.facts(&day, after, limit).await.unwrap();
        for entry in &page {
            let (at, payload) = written[usize::try_from(entry.seq).unwrap() - 1];
            assert!((entry.at, entry.kind.as_str(), &entry.payload[..]) == (at, "test", payload), "seq {}", entry.seq);
        }
        page.iter().map(|entry| entry.seq).collect::<Vec<_>>()
    };
    assert_eq!(page(0, 10).await, [2, 3], "the day before is not of this day, and the second half does not fit");
    assert_eq!(page(2, 10).await, [3, 4, 5]);
    assert_eq!(page(2, 1).await, [3]);
    assert_eq!(page(5, 10).await, [6]);
    assert!(page(6, 10).await.is_empty(), "the day after is not of this day");
    journal.drop().await;
}

#[tokio::test]
async fn archiving_begins_under_a_running_leader() {
    let Some(journal) = Journal::start("running").await else { return };
    journal.partition(FIRST).await;
    journal.append(&[FIRST; 1000]).await;

    // A batch that stays open: it holds the lease row and has written into the old day and into today's.
    let mut batch = journal.db.begin().await.unwrap();
    let sql = "with lease as (update core_lease set last_seq = 1002 returning shard)
               insert into fact select shard, seq, from_ms(at), 'test', ''
               from lease, (values (1001, $1), (1002, $2)) as f (seq, at)";
    sqlx::query(sql).bind(FIRST).bind(journal.now).execute(&mut *batch).await.unwrap();
    let start = Instant::now();
    let turn = async {
        let mut archiver = journal.archiver().await;
        let day = archiver.next_day().await.unwrap().expect("no day is due");
        (archiver.facts(&day, 0, 5000).await.unwrap().len(), archiver)
    };
    let (read, mut archiver) =
        tokio::time::timeout(Duration::from_secs(5), turn).await.expect("it waits for the batch");
    let turn = start.elapsed();
    assert_eq!(read, 1000);
    batch.commit().await.unwrap();

    // The reverse: the leader goes on while a day is read and recorded, again and again.
    let (mut slowest, mut batches, start) = (Duration::ZERO, 0, Instant::now());
    let leads = async {
        while start.elapsed() < Duration::from_secs(1) {
            let sent = Instant::now();
            journal.append(&[journal.now]).await;
            slowest = slowest.max(sent.elapsed());
            batches += 1;
        }
    };
    let archives = async {
        let mut days = 0;
        while start.elapsed() < Duration::from_secs(1) {
            // Nothing is due from the second time on, unless the record goes.
            assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-01", 1, 1001));
            sqlx::raw_sql("delete from fact_archive").execute(&journal.db).await.unwrap();
            days += 1;
        }
        days
    };
    let ((), days) = tokio::join!(leads, archives);
    println!(
        "the lock, the day and its {read} facts took {turn:?} under an open batch; {batches} batches beside {days} times the day, the slowest in {slowest:?}"
    );
    assert!(batches > 10, "{batches}");
    journal.drop().await;
}

#[tokio::test]
async fn days_that_wait_for_their_archive_are_told_of() {
    let Some(journal) = Journal::start("told").await else { return };
    journal.partition(FIRST).await;
    journal.partition(SECOND).await;
    journal.append(&[FIRST, SECOND]).await;
    journal.plain.put_snapshot(2, b"state").await.unwrap();
    let mut archiver = journal.archiver().await;
    let said = async || {
        warned();
        journal.plain.drop_old_fact_partitions(30).await.unwrap();
        warned()
    };
    let words = "days of the journal that are older than 30 days and wait for their archive";
    let both = said().await;
    assert!(both.contains("WARN") && both.contains(&format!("{words}: 2, the oldest is 2020-01-01")), "{both}");
    assert_eq!(both.lines().count(), 1, "once for the call: {both}");
    archive(&mut archiver).await.unwrap();
    let one = said().await;
    assert!(one.contains(&format!("{words}: 1, the oldest is 2020-01-02")), "{one}");
    archive(&mut archiver).await.unwrap();
    assert_eq!(said().await, "", "none waits any more");
    assert!(journal.old().await.is_empty());
    journal.drop().await;
}

#[tokio::test]
async fn two_shards_do_not_hold_each_others_days_without_the_switch() {
    let Some(journal) = Journal::start("shards").await else { return };
    journal.partition(FIRST).await;
    journal.partition(SECOND).await;
    let (other, _) = lead(&journal.url, 1).await;
    assert_eq!(journal.append(&[FIRST, SECOND]).await, 2);
    assert_eq!(append(&other, &[FIRST, FIRST, SECOND]).await, 3);
    journal.plain.put_snapshot(2, b"state").await.unwrap();
    other.put_snapshot(3, b"state").await.unwrap();

    let mut archiver = journal.archiver().await;
    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-01", 1, 1), "its own facts");
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, ["fact_20200102"], "shard 1 never archived, and keeps nothing");

    // Shard 1 archives what is left, and that changes nothing for shard 0.
    let mut others = other.archiver().await.unwrap().unwrap();
    assert_eq!(archive(&mut others).await.unwrap(), done("2020-01-02", 3, 3));
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(journal.old().await, ["fact_20200102"], "shard 0 has not archived it");
    assert_eq!(archive(&mut archiver).await.unwrap(), done("2020-01-02", 2, 2));
    journal.plain.drop_old_fact_partitions(30).await.unwrap();
    assert!(journal.old().await.is_empty());
    journal.drop().await;
}

#[tokio::test]
async fn a_reader_finds_the_archived_day_that_goes_on_after_a_seq() {
    let Some(journal) = Journal::start("reader").await else { return };
    journal.partition(FIRST).await;
    journal.partition(SECOND).await;
    journal.append(&[FIRST, FIRST, SECOND, SECOND, journal.now]).await;
    let after = async |seq| {
        let found = journal.plain.archived_after(seq).await.unwrap();
        found.map(|ArchivedDay { day, first_seq, last_seq }| (day.to_string(), first_seq, last_seq))
    };
    assert_eq!(after(0).await, None, "nothing is archived");
    let mut archiver = journal.archiver().await;
    let mut days: Vec<Day> = vec![];
    for _ in 0..2 {
        days.extend(archiver.next_day().await.unwrap());
        archive(&mut archiver).await.unwrap();
    }
    assert!(days.len() == 2 && days[0] < days[1], "{days:?}");
    assert_eq!(after(0).await, done("2020-01-01", 1, 2));
    assert_eq!(after(1).await, done("2020-01-01", 1, 2));
    assert_eq!(after(2).await, done("2020-01-02", 3, 4));
    assert_eq!(after(4).await, None);
    let other = Store::connect(&journal.url, 1, 1).await.unwrap();
    assert_eq!(other.archived_after(0).await.unwrap(), None, "another shard's");
    journal.drop().await;
}
