//! The facts journal against a real Postgres. Needs `TEST_DATABASE_URL`, and says so when it is missing.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use ostro_store::{MOST_BYTES, NewFact, NewKey, Store, StoreError};
use sqlx::postgres::PgConnectOptions;

const LEASE: Duration = Duration::from_secs(10);
/// 2020-01-01 00:00:01 UTC: long before any partition that upkeep makes.
const LONG_AGO: i64 = 1_577_836_801_000;

/// A database of its own for each test, named apart from the other suites'.
async fn database(name: &str) -> Option<String> {
    database_in(name, None).await
}

/// The same, with a default time zone for the database's sessions.
async fn database_in(name: &str, zone: Option<&str>) -> Option<String> {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        // In CI a skipped suite would show as a pass.
        assert!(
            std::env::var_os("CI").is_none(),
            "SKIPPED: TEST_DATABASE_URL is not set (and CI is set, so the suite fails)"
        );
        eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
        return None;
    };
    let name = format!("ostro_test_journal_{name}");
    let admin = sqlx::PgPool::connect(&url).await.unwrap();
    let mut setup = vec![format!("drop database if exists {name} with (force)"), format!("create database {name}")];
    setup.extend(zone.map(|zone| format!("alter database {name} set timezone = '{zone}'")));
    for sql in setup {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
    }
    let url = format!("{}/{name}", url.rsplit_once('/').unwrap().0);
    let store = Store::connect(&url, 0, 1).await.unwrap();
    store.migrate().await.unwrap();
    store.keep_fact_partitions().await.unwrap();
    Some(url)
}

async fn drop_database(url: &str) {
    let (server, name) = url.rsplit_once('/').unwrap();
    let admin = sqlx::PgPool::connect(&format!("{server}/postgres")).await.unwrap();
    let sql = format!("drop database {name} with (force)");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
}

/// Holder names are unique per test: takeovers end sessions by that name.
async fn leader(url: &str, holder: &str) -> Store {
    Store::connect_as(url, 0, holder).await.unwrap()
}

fn fact(at: i64, payload: &[u8]) -> NewFact<'_> {
    NewFact { at, kind: "test", payload }
}

async fn last_seq(store: &Store) -> i64 {
    store.read_after(0, 1_000_000).await.unwrap().last().map_or(0, |entry| entry.seq)
}

/// Returns once every one of these sessions waits for a lock, so the test knows the race is really on.
async fn waiting(observer: &sqlx::PgPool, holders: &[&str]) {
    let sql = "select count(*) from pg_stat_activity where application_name = any($1) and wait_event_type = 'Lock'";
    let all = async {
        while sqlx::query_scalar::<_, i64>(sql).bind(holders).fetch_one(observer).await.unwrap() < holders.len() as i64
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    assert!(tokio::time::timeout(Duration::from_secs(5), all).await.is_ok(), "not all of them waited for a lock");
}

/// Partitions are cut on UTC days, and the upkeep names them by the session's date. The store relies on sqlx opening
/// every session in UTC whatever the database's zone, and this pins it: a zone ahead of UTC would leave today's day
/// without a partition, and a zone behind would lose the last day ahead. One of the two zones below is wrong at any
/// hour, so the test would show the fault whenever it runs.
#[tokio::test]
async fn a_database_time_zone_does_not_move_the_partitions() {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    /// As `FACT_DAYS_AHEAD` in the store.
    const DAYS_AHEAD: i64 = 7;
    for (name, zone) in [("zone_east", "Etc/GMT-14"), ("zone_west", "Etc/GMT+12")] {
        let Some(url) = database_in(name, Some(zone)).await else { return };
        let store = leader(&url, name).await;
        let held = store.take_over(name, "a:1", LEASE).await.unwrap().unwrap();
        let today = held.now - held.now % DAY;
        let last = today + (DAYS_AHEAD + 1) * DAY - 1;
        let facts = [fact(held.now, b"now"), fact(last, b"last day ahead")];
        assert_eq!(store.append(held.epoch, 0, &facts, &[], LEASE).await.unwrap(), 2, "{zone}");
    }
}

#[tokio::test]
async fn inv3_a_batch_is_fenced_by_epoch_and_previous_seq() {
    let Some(url) = database("fence").await else { return };
    let (a, b) = (leader(&url, "journal-fence-a").await, leader(&url, "journal-fence-b").await);
    let held = a.take_over("journal-fence-a", "a:1", LEASE).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (1, 0));
    let now = held.now;
    assert_eq!(a.append(1, 0, &[fact(now, b"1"), fact(now, b"2")], &[], LEASE).await.unwrap(), 2);
    assert!(matches!(a.append(1, 0, &[fact(now, b"x")], &[], LEASE).await, Err(StoreError::Fenced(1))));
    assert!(matches!(a.append(1, 5, &[fact(now, b"x")], &[], LEASE).await, Err(StoreError::Fenced(1))));

    a.release(1).await.unwrap();
    let held = b.take_over("journal-fence-b", "b:1", LEASE).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (2, 2));
    assert!(matches!(a.append(1, 2, &[fact(now, b"x")], &[], LEASE).await, Err(StoreError::Fenced(1))));

    // Two writers with the same epoch and the same previous seq, both waiting for the lease row when it comes free:
    // the second re-reads the row and finds the journal moved.
    let c = leader(&url, "journal-fence-c").await;
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let facts = [fact(now, b"3"), fact(now, b"4")];
    let mut row = observer.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *row).await.unwrap();
    let (one, two, ()) = tokio::join!(b.append(2, 2, &facts, &[], LEASE), c.append(2, 2, &facts, &[], LEASE), async {
        waiting(&observer, &["journal-fence-b", "journal-fence-c"]).await;
        row.rollback().await.unwrap();
    });
    let won = [&one, &two].iter().filter(|outcome| matches!(outcome, Ok(4))).count();
    let fenced = [&one, &two].iter().filter(|outcome| matches!(outcome, Err(StoreError::Fenced(2)))).count();
    assert_eq!((won, fenced), (1, 1), "{one:?} {two:?}");

    // Two standbys taking over at the same moment: the second re-reads the row and finds the lease held.
    assert_eq!(b.append(2, 4, &[], &[], Duration::ZERO).await.unwrap(), 4);
    let (d, e) = (leader(&url, "journal-fence-d").await, leader(&url, "journal-fence-e").await);
    let mut row = observer.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *row).await.unwrap();
    let (one, two, ()) = tokio::join!(
        d.take_over("journal-fence-d", "d:1", LEASE),
        e.take_over("journal-fence-e", "e:1", LEASE),
        async {
            waiting(&observer, &["journal-fence-d", "journal-fence-e"]).await;
            row.rollback().await.unwrap();
        }
    );
    let won: Vec<_> = [one.unwrap(), two.unwrap()].into_iter().flatten().collect();
    assert_eq!(won.iter().map(|held| (held.epoch, held.last_seq)).collect::<Vec<_>>(), [(3, 4)]);

    let entries = b.read_after(0, 100).await.unwrap();
    let seqs: Vec<i64> = entries.iter().map(|entry| entry.seq).collect();
    assert_eq!(seqs, [1, 2, 3, 4]);
    let payloads: Vec<&[u8]> = entries.iter().map(|entry| entry.payload.as_slice()).collect();
    assert_eq!(payloads, [b"1", b"2", b"3", b"4"]);
}

#[tokio::test]
async fn inv8_a_run_key_is_stored_once() {
    let Some(url) = database("run_key").await else { return };
    let a = leader(&url, "journal-run-key-a").await;
    let now = a.take_over("journal-run-key-a", "a:1", LEASE).await.unwrap().unwrap().now;
    let key = |run| NewKey { flow: "f", key: "k", run, generation: 1 };
    assert_eq!(a.append(1, 0, &[fact(now, b"1")], &[key(7)], LEASE).await.unwrap(), 1);
    assert_eq!(a.find_key("f", "k").await.unwrap(), Some(7));
    assert_eq!(a.find_key("f", "other").await.unwrap(), None);

    let clash = a.append(1, 1, &[fact(now, b"2")], &[key(8)], LEASE).await;
    assert!(matches!(clash, Err(StoreError::KeyClash(_))), "{clash:?}");
    assert_eq!(a.find_key("f", "k").await.unwrap(), Some(7));
    assert_eq!(a.read_after(0, 100).await.unwrap().len(), 1, "the batch's facts are not there");
    assert_eq!(a.leader().await.unwrap().unwrap().last_seq, 1);
    assert_eq!(a.append(1, 1, &[fact(now, b"2")], &[], LEASE).await.unwrap(), 2, "the journal did not move");
}

#[tokio::test]
async fn the_lease_is_taken_only_after_it_expires() {
    let Some(url) = database("lease").await else { return };
    let (a, b) = (leader(&url, "journal-lease-a").await, leader(&url, "journal-lease-b").await);
    let held = a.take_over("journal-lease-a", "a:1", Duration::from_millis(300)).await.unwrap().unwrap();
    assert_eq!(a.append(1, 0, &[fact(held.now, b"1")], &[], LEASE).await.unwrap(), 1);
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let session = "select pid from pg_stat_activity where application_name = 'journal-lease-a'";
    let pid: i32 = sqlx::query_scalar(session).fetch_one(&observer).await.unwrap();
    assert!(b.take_over("journal-lease-b", "b:1", LEASE).await.unwrap().is_none(), "held by another");
    assert!(a.take_over("journal-lease-a", "a:1", LEASE).await.unwrap().is_none(), "held by itself");
    assert_eq!(sqlx::query_scalar::<_, i32>(session).fetch_one(&observer).await.unwrap(), pid, "nobody was ended");
    assert!(matches!(Store::connect_as(&url, 0, "ostro").await, Err(StoreError::Holder(_))), "plain stores' name");
    let plain = Store::connect(&url, 0, 1).await.unwrap();
    let misnamed = plain.take_over("journal-lease-a", "a:1", LEASE).await;
    assert!(matches!(misnamed, Err(StoreError::Holder(_))), "{misnamed:?}");
    let info = b.leader().await.unwrap().unwrap();
    assert_eq!(
        (info.epoch, info.holder.as_str(), info.address.as_str(), info.last_seq),
        (1, "journal-lease-a", "a:1", 1)
    );

    // The batch above renewed the lease for longer than the takeover granted.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(b.take_over("journal-lease-b", "b:1", LEASE).await.unwrap().is_none());
    // An empty batch only renews; this one until now.
    assert_eq!(a.append(1, 1, &[], &[], Duration::ZERO).await.unwrap(), 1);
    assert!(b.leader().await.unwrap().is_none());
    let held = b.take_over("journal-lease-b", "b:1", LEASE).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (2, 1));

    b.release(2).await.unwrap();
    assert!(b.leader().await.unwrap().is_none());
    assert_eq!(a.take_over("journal-lease-a", "a:1", LEASE).await.unwrap().unwrap().epoch, 3, "released: no wait");
    assert!(matches!(b.release(2).await, Err(StoreError::Fenced(2))));
}

#[tokio::test]
async fn a_takeover_ends_a_stalled_holder() {
    let Some(url) = database("stall").await else { return };
    let a = leader(&url, "journal-stall-a").await;
    a.take_over("journal-stall-a", "a:1", Duration::from_millis(200)).await.unwrap().unwrap();
    // A session of the old holder froze inside a batch, holding the lease row, with no timeout of its own.
    let options: PgConnectOptions = url.parse().unwrap();
    let stalled = sqlx::PgPool::connect_with(options.application_name("journal-stall-a")).await.unwrap();
    let mut batch = stalled.begin().await.unwrap();
    sqlx::query("update core_lease set address = address").execute(&mut *batch).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let b = leader(&url, "journal-stall-b").await;
    let taken = tokio::time::timeout(Duration::from_secs(5), b.take_over("journal-stall-b", "b:1", LEASE))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(taken.unwrap().epoch, 2);
    let sessions = "select count(*) from pg_stat_activity where application_name = 'journal-stall-a'";
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_, i64>(sessions).fetch_one(&observer).await.unwrap(), 0);
    assert!(batch.commit().await.is_err());
    assert!(matches!(a.append(1, 0, &[], &[], LEASE).await, Err(StoreError::Fenced(1))));
}

/// The connection ends while `COMMIT` waits: the caller cannot know the outcome. Before `COMMIT` it can.
#[tokio::test]
async fn an_error_during_commit_is_an_unknown_outcome() {
    let Some(url) = database("unknown").await else { return };
    let a = leader(&url, "journal-unknown-a").await;
    let now = a.take_over("journal-unknown-a", "a:1", LEASE).await.unwrap().unwrap().now;
    let test = sqlx::PgPool::connect(&url).await.unwrap();

    // Before `COMMIT`: the lease row is locked by another transaction, so the batch fails on its lock timeout.
    let mut lock = test.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *lock).await.unwrap();
    let early = a.append(1, 0, &[fact(now, b"1")], &[], LEASE).await;
    assert!(matches!(early, Err(StoreError::Database(_))), "{early:?}");
    lock.rollback().await.unwrap();

    // At `COMMIT`: a deferred trigger holds it open until the test ends the session.
    sqlx::raw_sql(
        "create function wait_at_commit() returns trigger language plpgsql as
             $$ begin perform pg_advisory_xact_lock(7); return null; end $$;
         create constraint trigger wait_at_commit after update on core_lease deferrable initially deferred
             for each row execute function wait_at_commit();",
    )
    .execute(&test)
    .await
    .unwrap();
    let mut gate = test.acquire().await.unwrap();
    sqlx::query("select pg_advisory_lock(7)").execute(&mut *gate).await.unwrap();
    let append = tokio::spawn({
        let a = a.clone();
        async move { a.append(1, 0, &[fact(now, b"1")], &[], LEASE).await }
    });
    let at_commit = "select pid from pg_stat_activity
                     where application_name = 'journal-unknown-a' and query = 'COMMIT' and wait_event_type = 'Lock'";
    let pid: i32 = loop {
        if let Some(pid) = sqlx::query_scalar(at_commit).fetch_optional(&test).await.unwrap() {
            break pid;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    sqlx::query("select pg_terminate_backend($1)").bind(pid).execute(&test).await.unwrap();
    let outcome = append.await.unwrap();
    assert!(matches!(outcome, Err(StoreError::Unknown(_))), "{outcome:?}");
}

#[tokio::test]
async fn facts_are_read_in_order_with_their_bytes() {
    let Some(url) = database("read").await else { return };
    let a = leader(&url, "journal-read-a").await;
    let now = a.take_over("journal-read-a", "a:1", LEASE).await.unwrap().unwrap().now;
    let bodies: [&[u8]; 4] = [b"", b"\x00\xff", b"{\"a\":1}", &[7; 3000]];
    let facts: Vec<_> = bodies.iter().enumerate().map(|(n, body)| fact(now + n as i64, body)).collect();
    assert_eq!(a.append(1, 0, &facts, &[], LEASE).await.unwrap(), 4);
    let entries = a.read_after(1, 2).await.unwrap();
    let read: Vec<_> = entries.iter().map(|e| (e.seq, e.at, e.kind.as_str(), e.payload.as_slice())).collect();
    assert_eq!(read, [(2, now + 1, "test", bodies[1]), (3, now + 2, "test", bodies[2])]);
    assert_eq!(a.read_after(3, 10).await.unwrap()[0].payload, bodies[3]);
    assert!(a.read_after(4, 10).await.unwrap().is_empty());
}

/// A reader holds a page in memory, so what a page has is bounded in bytes too; but every page gets it further.
#[tokio::test]
async fn a_page_ends_before_the_fact_that_takes_it_over_the_bound() {
    let Some(url) = database("page_bytes").await else { return };
    let a = leader(&url, "journal-page-bytes-a").await;
    let held = a.take_over("journal-page-bytes-a", "a:1", LEASE).await.unwrap().unwrap();
    let (most, half) = (vec![b'x'; MOST_BYTES], vec![b'y'; MOST_BYTES / 2]);
    let mut seq = 0;
    // As many bytes as one batch may have, then one more; two halves, which fill a page to the byte; small ones.
    for (n, payload) in [&most[..], b"z", &half, &half, b"", b"", &most].into_iter().enumerate() {
        seq = a.append(1, seq, &[fact(held.now + n as i64, payload)], &[], LEASE).await.unwrap();
    }
    let small = vec![fact(held.now + 7, b"small"); 1000];
    a.append(1, seq, &small, &[], LEASE).await.unwrap();
    let page = async |after| {
        let page = a.read_page(after, 1000).await.unwrap();
        let bytes: usize = page.facts.iter().map(|entry| entry.payload.len()).sum();
        assert!(bytes <= MOST_BYTES || page.facts.len() == 1, "{bytes} bytes");
        (page.facts.iter().map(|entry| entry.seq).collect::<Vec<_>>(), page.before.map(|at| at - held.now))
    };
    // The fact before a page comes with its time alone, and takes nothing of the bound.
    assert_eq!(page(0).await, (vec![1], None));
    assert_eq!(page(1).await, (vec![2, 3], Some(0)));
    assert_eq!(page(2).await, (vec![3, 4, 5, 6], Some(1)));
    assert_eq!(page(6).await, (vec![7], Some(5)));
    assert_eq!(page(7).await, ((8..=1007).collect(), Some(6)));
    assert_eq!(page(1007).await, (vec![], None), "nothing follows, so nothing is told");
    // No batch can write a larger fact. A reader that got none for one would stand still at it for ever.
    let sql = "update fact set payload = payload || 'more' where seq = 7";
    sqlx::raw_sql(sql).execute(&sqlx::PgPool::connect(&url).await.unwrap()).await.unwrap();
    assert_eq!(page(6).await, (vec![7], Some(5)));
    drop_database(&url).await;
}

#[tokio::test]
async fn a_standby_hears_of_a_commit() {
    let Some(url) = database("listen").await else { return };
    let standby = Store::connect(&url, 0, 2).await.unwrap();
    let mut tail = standby.listen().await.unwrap();
    // Another shard's commit is not this standby's business.
    let other = Store::connect_as(&url, 1, "journal-listen-other").await.unwrap();
    let now = other.take_over("journal-listen-other", "o:1", LEASE).await.unwrap().unwrap().now;
    other.append(1, 0, &[fact(now, b"1"), fact(now, b"2"), fact(now, b"3")], &[], LEASE).await.unwrap();
    let a = leader(&url, "journal-listen-a").await;
    a.take_over("journal-listen-a", "a:1", LEASE).await.unwrap().unwrap();
    a.append(1, 0, &[fact(now, b"1")], &[], LEASE).await.unwrap();
    assert_eq!(tokio::time::timeout(Duration::from_secs(5), tail.recv()).await.unwrap().unwrap(), 1);
}

#[tokio::test]
async fn only_the_latest_three_snapshots_stay() {
    let Some(url) = database("snapshot").await else { return };
    let store = leader(&url, "journal-snapshot-a").await;
    let now = store.take_over("journal-snapshot-a", "a:1", LEASE).await.unwrap().unwrap().now;
    assert_eq!(store.append(1, 0, &[fact(now, b"1"); 5], &[], LEASE).await.unwrap(), 5);
    assert_eq!(store.latest_snapshot().await.unwrap(), None);
    for seq in 1..=5 {
        store.put_snapshot(seq, format!("state at {seq}").as_bytes()).await.unwrap();
    }
    let ahead = store.put_snapshot(6, b"from a journal that does not exist").await;
    assert!(matches!(ahead, Err(StoreError::SnapshotAhead(6))), "{ahead:?}");
    assert_eq!(store.latest_snapshot().await.unwrap(), Some((5, b"state at 5".to_vec())));
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let kept: Vec<i64> = sqlx::query_scalar("select seq from snapshot order by seq").fetch_all(&pool).await.unwrap();
    assert_eq!(kept, [3, 4, 5]);
}

#[tokio::test]
async fn fact_partitions_are_made_ahead_and_dropped_only_behind_a_snapshot() {
    let Some(url) = database("partitions").await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let ahead = "select count(*) from pg_class
                 where relname in ('fact_' || to_char(current_date, 'YYYYMMDD'),
                                   'fact_' || to_char(current_date + 7, 'YYYYMMDD'))";
    assert_eq!(sqlx::query_scalar::<_, i64>(ahead).fetch_one(&pool).await.unwrap(), 2);
    sqlx::raw_sql("create table fact_20200101 partition of fact for values from ('2020-01-01Z') to ('2020-01-02Z')")
        .execute(&pool)
        .await
        .unwrap();

    let a = leader(&url, "journal-partitions-a").await;
    let now = a.take_over("journal-partitions-a", "a:1", LEASE).await.unwrap().unwrap().now;
    let facts = [fact(LONG_AGO, b"1"), fact(LONG_AGO, b"2"), fact(now, b"3"), fact(now, b"4"), fact(now, b"5")];
    a.append(1, 0, &facts, &[], LEASE).await.unwrap();
    let old = "select count(*) from pg_class where relname = 'fact_20200101'";
    // Every kept snapshot must stay usable, so the oldest kept one decides: it passes seq 2 only with the fourth.
    for (snapshot, left) in [(None, 1), (Some(1), 1), (Some(2), 1), (Some(3), 1), (Some(4), 0)] {
        if let Some(seq) = snapshot {
            a.put_snapshot(seq, b"state").await.unwrap();
        }
        a.drop_old_fact_partitions().await.unwrap();
        assert_eq!(sqlx::query_scalar::<_, i64>(old).fetch_one(&pool).await.unwrap(), left, "{snapshot:?}");
    }
    assert_eq!(a.read_after(0, 10).await.unwrap().iter().map(|e| e.seq).collect::<Vec<_>>(), [3, 4, 5]);
    assert_eq!(sqlx::query_scalar::<_, i64>(ahead).fetch_one(&pool).await.unwrap(), 2, "recent ones stay");
}

/// Partitions that someone else made, such as a default one, must not keep every core from starting: upkeep runs
/// at each start.
#[tokio::test]
async fn partition_upkeep_leaves_other_partitions_alone() {
    let Some(url) = database("others").await else { return };
    let store = Store::connect(&url, 0, 1).await.unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::raw_sql("create table fact_default partition of fact default").execute(&pool).await.unwrap();
    store.keep_fact_partitions().await.unwrap();
    store.drop_old_fact_partitions().await.unwrap();
    let left = "select count(*) from pg_class where relname = 'fact_default'";
    assert_eq!(sqlx::query_scalar::<_, i64>(left).fetch_one(&pool).await.unwrap(), 1);
}

/// A standby asks every second. While the lease is held, asking must not wait for the batch being written.
#[tokio::test]
async fn a_standby_does_not_wait_for_a_batch() {
    let Some(url) = database("poll").await else { return };
    let (a, b) = (leader(&url, "journal-poll-a").await, leader(&url, "journal-poll-b").await);
    let held = a.take_over("journal-poll-a", "a:1", LEASE).await.unwrap().unwrap();
    // Another session holds the lease row, so the leader's batch has to wait for it, as a batch does while it writes.
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let mut row = observer.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *row).await.unwrap();
    let batch = tokio::spawn({
        let a = a.clone();
        async move { a.append(1, 0, &[fact(held.now, b"1")], &[], LEASE).await }
    });
    waiting(&observer, &["journal-poll-a"]).await;
    let asked = tokio::time::timeout(Duration::from_secs(2), b.take_over("journal-poll-b", "b:1", LEASE)).await;
    row.rollback().await.unwrap();
    let batch = batch.await.unwrap();
    assert_eq!(asked.expect("the standby waited for the batch").unwrap(), None, "the lease is held");
    assert_eq!(batch.unwrap(), 1);
}

/// A batch that writes into an old partition while it is being dropped: the drop must see the batch's facts.
#[tokio::test]
async fn a_partition_is_not_dropped_under_a_batch_that_writes_into_it() {
    let Some(url) = database("drop_race").await else { return };
    let test = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::raw_sql("create table fact_20200101 partition of fact for values from ('2020-01-01Z') to ('2020-01-02Z')")
        .execute(&test)
        .await
        .unwrap();
    let a = leader(&url, "journal-drop-race-a").await;
    a.take_over("journal-drop-race-a", "a:1", LEASE).await.unwrap().unwrap();
    a.append(1, 0, &[fact(LONG_AGO, b"1"), fact(LONG_AGO, b"2")], &[], LEASE).await.unwrap();
    a.put_snapshot(2, b"state").await.unwrap();

    // The next batch has written its fact and waits in `COMMIT` until the test lets it go.
    sqlx::raw_sql(
        "create function wait_at_commit() returns trigger language plpgsql as
             $$ begin perform pg_advisory_xact_lock(7); return null; end $$;
         create constraint trigger wait_at_commit after update on core_lease deferrable initially deferred
             for each row execute function wait_at_commit();",
    )
    .execute(&test)
    .await
    .unwrap();
    let mut gate = test.acquire().await.unwrap();
    sqlx::query("select pg_advisory_lock(7)").execute(&mut *gate).await.unwrap();
    let append = tokio::spawn({
        let a = a.clone();
        async move { a.append(1, 2, &[fact(LONG_AGO, b"3")], &[], LEASE).await }
    });
    waiting(&test, &["journal-drop-race-a"]).await;
    let upkeep = Store::connect(&url, 0, 1).await.unwrap();
    let drop = tokio::spawn(async move { upkeep.drop_old_fact_partitions().await });
    let dropping = "select count(*) from pg_stat_activity
                    where query like '%drop_old_fact_partitions%' and wait_event_type = 'Lock'";
    let started = async {
        while sqlx::query_scalar::<_, i64>(dropping).fetch_one(&test).await.unwrap() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let started = tokio::time::timeout(Duration::from_secs(5), started).await;
    assert!(started.is_ok(), "the drop never waited for the batch");
    sqlx::query("select pg_advisory_unlock(7)").execute(&mut *gate).await.unwrap();

    assert_eq!(append.await.unwrap().unwrap(), 3);
    drop.await.unwrap().unwrap();
    let seqs: Vec<i64> = a.read_after(0, 10).await.unwrap().iter().map(|entry| entry.seq).collect();
    assert_eq!(seqs, [1, 2, 3], "a committed fact that no snapshot covers was dropped");
}

#[tokio::test]
async fn a_batch_over_the_caps_is_refused_before_it_is_sent() {
    let Some(url) = database("caps").await else { return };
    let a = leader(&url, "journal-caps-a").await;
    let now = a.take_over("journal-caps-a", "a:1", LEASE).await.unwrap().unwrap().now;
    let many = vec![fact(now, b"1"); ostro_store::MOST_ROWS + 1];
    assert!(matches!(a.append(1, 0, &many, &[], LEASE).await, Err(StoreError::TooBig { .. })));
    let large = vec![0; ostro_store::MOST_BYTES + 1];
    assert!(matches!(a.append(1, 0, &[fact(now, &large)], &[], LEASE).await, Err(StoreError::TooBig { .. })));
    assert_eq!(last_seq(&a).await, 0);
    assert_eq!(a.append(1, 0, &many[1..], &[], LEASE).await.unwrap(), ostro_store::MOST_ROWS as i64);
}
