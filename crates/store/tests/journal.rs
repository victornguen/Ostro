//! The facts journal against a real Postgres. Needs `TEST_DATABASE_URL`, and says so when it is missing.
#![allow(clippy::unwrap_used)]

use std::time::{Duration, Instant};

use ostro_store::{AccessChange, Actor, AuditFilter, MOST_BYTES, NewAudit, NewFact, NewKey, Store, StoreError};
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
    let url = empty_database(name, zone).await?;
    let store = Store::connect(&url, 0, 1).await.unwrap();
    store.migrate().await.unwrap();
    store.keep_partitions().await.unwrap();
    Some(url)
}

/// Without a schema.
async fn empty_database(name: &str, zone: Option<&str>) -> Option<String> {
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
    Some(format!("{}/{name}", url.rsplit_once('/').unwrap().0))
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

fn row(at: i64, actor: &str) -> NewAudit {
    let by = Actor { name: actor.into(), ..Actor::default() };
    NewAudit { at, by, action: "Trigger", target: "run:1".into(), details: serde_json::json!({}) }
}

async fn last_seq(store: &Store) -> i64 {
    store.read_after(0, 1_000_000).await.unwrap().last().map_or(0, |entry| entry.seq)
}

/// Returns once every one of these sessions waits for a lock, so the test knows the race is really on.
/// Not for that of the notifications: a leader's store sends them by a session of its own, whatever its batches wait for.
async fn waiting(observer: &sqlx::PgPool, holders: &[&str]) {
    let sql = "select count(*) from pg_stat_activity
               where application_name = any($1) and wait_event_type = 'Lock' and datname = current_database()
                 and query not like 'select pg_notify%'";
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
    /// As in the store.
    const DAYS_AHEAD: i64 = 7;
    for (name, zone) in [("zone_east", "Etc/GMT-14"), ("zone_west", "Etc/GMT+12")] {
        let Some(url) = database_in(name, Some(zone)).await else { return };
        let store = leader(&url, name).await;
        let held = store.take_over(name, "a:1", LEASE).await.unwrap().unwrap();
        let today = held.now - held.now % DAY;
        let last = today + (DAYS_AHEAD + 1) * DAY - 1;
        let facts = [fact(held.now, b"now"), fact(last, b"last day ahead")];
        let rows = facts.each_ref().map(|fact| row(fact.at, "alice"));
        assert_eq!(store.append(held.epoch, 0, &facts, &[], &rows, LEASE).await.unwrap(), 2, "{zone}");
    }
}

#[tokio::test]
async fn inv3_a_batch_is_fenced_by_epoch_and_previous_seq() {
    let Some(url) = database("fence").await else { return };
    let (a, b) = (leader(&url, "journal-fence-a").await, leader(&url, "journal-fence-b").await);
    let held = a.take_over("journal-fence-a", "a:1", LEASE).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (1, 0));
    let now = held.now;
    assert_eq!(a.append(1, 0, &[fact(now, b"1"), fact(now, b"2")], &[], &[], LEASE).await.unwrap(), 2);
    assert!(matches!(a.append(1, 0, &[fact(now, b"x")], &[], &[], LEASE).await, Err(StoreError::Fenced(1))));
    assert!(matches!(a.append(1, 5, &[fact(now, b"x")], &[], &[], LEASE).await, Err(StoreError::Fenced(1))));

    a.release(1).await.unwrap();
    let held = b.take_over("journal-fence-b", "b:1", LEASE).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (2, 2));
    assert!(matches!(a.append(1, 2, &[fact(now, b"x")], &[], &[], LEASE).await, Err(StoreError::Fenced(1))));

    // Two writers with the same epoch and the same previous seq, both waiting for the lease row when it comes free:
    // the second re-reads the row and finds the journal moved.
    let c = leader(&url, "journal-fence-c").await;
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let facts = [fact(now, b"3"), fact(now, b"4")];
    let mut row = observer.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *row).await.unwrap();
    let (one, two, ()) =
        tokio::join!(b.append(2, 2, &facts, &[], &[], LEASE), c.append(2, 2, &facts, &[], &[], LEASE), async {
            waiting(&observer, &["journal-fence-b", "journal-fence-c"]).await;
            row.rollback().await.unwrap();
        });
    let won = [&one, &two].iter().filter(|outcome| matches!(outcome, Ok(4))).count();
    let fenced = [&one, &two].iter().filter(|outcome| matches!(outcome, Err(StoreError::Fenced(2)))).count();
    assert_eq!((won, fenced), (1, 1), "{one:?} {two:?}");

    // Two standbys taking over at the same moment: the second re-reads the row and finds the lease held.
    assert_eq!(b.append(2, 4, &[], &[], &[], Duration::ZERO).await.unwrap(), 4);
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
    assert_eq!(a.append(1, 0, &[fact(now, b"1")], &[key(7)], &[], LEASE).await.unwrap(), 1);
    assert_eq!(a.find_key("f", "k").await.unwrap(), Some(7));
    assert_eq!(a.find_key("f", "other").await.unwrap(), None);

    let clash = a.append(1, 1, &[fact(now, b"2")], &[key(8)], &[], LEASE).await;
    assert!(matches!(clash, Err(StoreError::KeyClash(_))), "{clash:?}");
    assert_eq!(a.find_key("f", "k").await.unwrap(), Some(7));
    assert_eq!(a.read_after(0, 100).await.unwrap().len(), 1, "the batch's facts are not there");
    assert_eq!(a.leader().await.unwrap().unwrap().last_seq, 1);
    assert_eq!(a.append(1, 1, &[fact(now, b"2")], &[], &[], LEASE).await.unwrap(), 2, "the journal did not move");
}

#[tokio::test]
async fn the_lease_is_taken_only_after_it_expires() {
    let Some(url) = database("lease").await else { return };
    let (a, b) = (leader(&url, "journal-lease-a").await, leader(&url, "journal-lease-b").await);
    let held = a.take_over("journal-lease-a", "a:1", Duration::from_millis(300)).await.unwrap().unwrap();
    assert_eq!(a.append(1, 0, &[fact(held.now, b"1")], &[], &[], LEASE).await.unwrap(), 1);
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
    assert_eq!(a.append(1, 1, &[], &[], &[], Duration::ZERO).await.unwrap(), 1);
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
    assert!(matches!(a.append(1, 0, &[], &[], &[], LEASE).await, Err(StoreError::Fenced(1))));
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
    let early = a.append(1, 0, &[fact(now, b"1")], &[], &[], LEASE).await;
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
        async move { a.append(1, 0, &[fact(now, b"1")], &[], &[], LEASE).await }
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
    assert_eq!(a.append(1, 0, &facts, &[], &[], LEASE).await.unwrap(), 4);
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
        seq = a.append(1, seq, &[fact(held.now + n as i64, payload)], &[], &[], LEASE).await.unwrap();
    }
    let small = vec![fact(held.now + 7, b"small"); 1000];
    a.append(1, seq, &small, &[], &[], LEASE).await.unwrap();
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
    other.append(1, 0, &[fact(now, b"1"), fact(now, b"2"), fact(now, b"3")], &[], &[], LEASE).await.unwrap();
    let a = leader(&url, "journal-listen-a").await;
    a.take_over("journal-listen-a", "a:1", LEASE).await.unwrap().unwrap();
    a.append(1, 0, &[fact(now, b"1")], &[], &[], LEASE).await.unwrap();
    assert_eq!(tokio::time::timeout(Duration::from_secs(5), tail.recv()).await.unwrap().unwrap(), 1);
}

#[tokio::test]
async fn only_the_latest_three_snapshots_stay() {
    let Some(url) = database("snapshot").await else { return };
    let store = leader(&url, "journal-snapshot-a").await;
    let now = store.take_over("journal-snapshot-a", "a:1", LEASE).await.unwrap().unwrap().now;
    assert_eq!(store.append(1, 0, &[fact(now, b"1"); 5], &[], &[], LEASE).await.unwrap(), 5);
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
    a.append(1, 0, &facts, &[], &[], LEASE).await.unwrap();
    let old = "select count(*) from pg_class where relname = 'fact_20200101'";
    // Every kept snapshot must stay usable, so the oldest kept one decides: it passes seq 2 only with the fourth.
    for (snapshot, left) in [(None, 1), (Some(1), 1), (Some(2), 1), (Some(3), 1), (Some(4), 0)] {
        if let Some(seq) = snapshot {
            a.put_snapshot(seq, b"state").await.unwrap();
        }
        a.drop_old_fact_partitions(30).await.unwrap();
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
    store.keep_partitions().await.unwrap();
    store.drop_old_fact_partitions(30).await.unwrap();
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
        async move { a.append(1, 0, &[fact(held.now, b"1")], &[], &[], LEASE).await }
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
    a.append(1, 0, &[fact(LONG_AGO, b"1"), fact(LONG_AGO, b"2")], &[], &[], LEASE).await.unwrap();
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
        async move { a.append(1, 2, &[fact(LONG_AGO, b"3")], &[], &[], LEASE).await }
    });
    waiting(&test, &["journal-drop-race-a"]).await;
    let upkeep = Store::connect(&url, 0, 1).await.unwrap();
    let drop = tokio::spawn(async move { upkeep.drop_old_fact_partitions(30).await });
    let dropping = "select count(*) from pg_stat_activity
                    where query like '%drop_old_fact_days%' and wait_event_type = 'Lock'";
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
    assert!(matches!(a.append(1, 0, &many, &[], &[], LEASE).await, Err(StoreError::TooBig { .. })));
    let large = vec![0; ostro_store::MOST_BYTES + 1];
    assert!(matches!(a.append(1, 0, &[fact(now, &large)], &[], &[], LEASE).await, Err(StoreError::TooBig { .. })));
    assert_eq!(last_seq(&a).await, 0);
    assert_eq!(a.append(1, 0, &many[1..], &[], &[], LEASE).await.unwrap(), ostro_store::MOST_ROWS as i64);
}

/// Runs the first migration as every build from before `changes/` does at the start of each term: it refuses a table of
/// migrations with a row that it does not know, and waits for sqlx's lock. Then it makes the partitions it knows of.
async fn strict(pool: &sqlx::PgPool) {
    // Shorter than a term may wait for it.
    let run = tokio::time::timeout(Duration::from_secs(3), async { sqlx::migrate!("./migrations").run(pool).await });
    run.await.unwrap().unwrap();
    sqlx::query("select keep_fact_partitions(7)").execute(pool).await.unwrap();
}

/// From now on `body` runs inside the change that makes `fact_archive`, in its transaction, as if it were part of it.
async fn inside_the_change(pool: &sqlx::PgPool, body: &str) {
    let sql = format!(
        "create function inside_the_change() returns event_trigger language plpgsql as $$ begin
             if exists (select from pg_event_trigger_ddl_commands() where object_identity = 'public.fact_archive') then
                 {body}
             end if;
         end $$;
         create event trigger inside_the_change on ddl_command_end when tag in ('CREATE TABLE')
             execute function inside_the_change();"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(pool).await.unwrap();
}

/// What this build has in `changes/`: versions, and the names as an error lists them.
fn changes() -> (Vec<i64>, String) {
    let changes = sqlx::migrate!("./changes");
    let names: Vec<_> = changes.iter().map(|change| format!("{:04} {}", change.version, change.description)).collect();
    assert!(names[0] == "0002 fact archive" && names.len() >= 2, "{names:?}");
    (changes.iter().map(|change| change.version).collect(), names.join(", "))
}

const CHANGES: &str = "select version, installed_on::text from schema_change order by version";

#[tokio::test]
async fn a_change_this_build_does_not_know_does_not_stop_it() {
    let Some(url) = database("unknown_change").await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let sql = "create table of_a_newer_build (n integer);
               insert into schema_change (version, description, success, checksum, execution_time)
               values (9999, 'of a newer build', true, 'x', 0)";
    sqlx::raw_sql(sql).execute(&pool).await.unwrap();
    let store = Store::connect(&url, 0, 1).await.unwrap();
    store.create().await.unwrap();
    store.migrate().await.unwrap();
    store.check_schema().await.unwrap();
    let a = leader(&url, "journal-unknown-change-a").await;
    let held = a.take_over("journal-unknown-change-a", "a:1", LEASE).await.unwrap().unwrap();
    assert_eq!(a.append(held.epoch, 0, &[fact(held.now, b"1")], &[], &[], LEASE).await.unwrap(), 1);
    drop_database(&url).await;
}

#[tokio::test]
async fn a_database_migrated_by_the_strict_rule_takes_the_later_changes() {
    let Some(url) = empty_database("strict", None).await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    strict(&pool).await;
    let store = Store::connect(&url, 0, 1).await.unwrap();
    let (versions, names) = changes();
    let lacks = format!("the schema lacks what this build needs: {names}");
    assert_eq!(store.check_schema().await.unwrap_err().to_string(), lacks);
    store.migrate().await.unwrap();
    store.check_schema().await.unwrap();
    let first: Vec<(i64, String)> = sqlx::query_as(CHANGES).fetch_all(&pool).await.unwrap();
    assert_eq!(first.iter().map(|change| change.0).collect::<Vec<_>>(), versions);
    sqlx::raw_sql("select shard, day, first_seq, last_seq, archived_at from fact_archive")
        .execute(&pool)
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let second: Vec<(i64, String)> = sqlx::query_as(CHANGES).fetch_all(&pool).await.unwrap();
    assert_eq!(first, second, "the second time does nothing");
    // Another change under the same number is not the one that this build needs, and is not run over.
    sqlx::raw_sql("update schema_change set checksum = 'x'").execute(&pool).await.unwrap();
    assert_eq!(store.check_schema().await.unwrap_err().to_string(), lacks);
    assert!(matches!(store.migrate().await, Err(StoreError::Migration(_))));
    // The older build finds what it knows, and no more: its next term begins as before.
    strict(&pool).await;
    drop_database(&url).await;
}

#[tokio::test]
async fn a_change_longer_than_the_lease_completes() {
    const LEASE: Duration = Duration::from_secs(5);
    let Some(url) = empty_database("long_change", None).await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    strict(&pool).await;
    inside_the_change(&pool, "perform pg_sleep(6);").await;
    let store = Store::connect(&url, 0, 1).await.unwrap();
    let start = Instant::now();
    let change = tokio::spawn(async move { store.migrate().await });
    let sleeping =
        "select count(*) from pg_stat_activity where datname = current_database() and wait_event = 'PgSleep'";
    while sqlx::query_scalar::<_, i64>(sleeping).fetch_one(&pool).await.unwrap() == 0 {
        assert!(start.elapsed() < Duration::from_secs(5) && !change.is_finished(), "the change never slept");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Meanwhile an older build begins a term, which runs its migrations, and leads.
    let a = leader(&url, "journal-long-change-a").await;
    let held = a.take_over("journal-long-change-a", "a:1", LEASE).await.unwrap().unwrap();
    strict(&pool).await;
    let (mut seq, mut slowest) = (0, Duration::ZERO);
    while !change.is_finished() {
        let sent = Instant::now();
        seq = a.append(held.epoch, seq, &[fact(held.now, b"1")], &[], &[], LEASE).await.unwrap();
        slowest = slowest.max(sent.elapsed());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    change.await.unwrap().unwrap();
    let took = start.elapsed();
    println!("the change took {took:?}; {seq} batches meanwhile, the slowest in {slowest:?}");
    assert!(took >= Duration::from_secs(6) && seq > 100, "{took:?}, {seq} batches");
    let made: Vec<(i64, String)> = sqlx::query_as(CHANGES).fetch_all(&pool).await.unwrap();
    assert_eq!(made.iter().map(|change| change.0).collect::<Vec<_>>(), changes().0);
    drop_database(&url).await;
}

/// The change needs a lock that conflicts with every batch.
#[tokio::test]
async fn a_change_does_not_wait_behind_the_leaders_writes_for_ever() {
    let Some(url) = empty_database("locked_change", None).await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    strict(&pool).await;
    inside_the_change(&pool, "lock table core_lease in access exclusive mode;").await;
    let store = Store::connect(&url, 0, 1).await.unwrap();
    let a = leader(&url, "journal-locked-change-a").await;
    let held = a.take_over("journal-locked-change-a", "a:1", LEASE).await.unwrap().unwrap();
    let gives_up = |tried: Result<(), StoreError>| {
        let refused = tried.unwrap_err().to_string();
        assert!(refused.contains("lock timeout"), "{refused}");
    };

    // A batch that stays open.
    let mut batch = pool.begin().await.unwrap();
    sqlx::query("update core_lease set address = address").execute(&mut *batch).await.unwrap();
    let start = Instant::now();
    let tried = tokio::time::timeout(Duration::from_secs(5), store.migrate()).await;
    let waited = start.elapsed();
    gives_up(tried.expect("it waits for as long as the batch lasts"));
    batch.commit().await.unwrap();

    // The reverse: the change waits for a dump, and the leader's batch behind the change.
    let mut dump = pool.begin().await.unwrap();
    sqlx::raw_sql("lock table core_lease in access share mode").execute(&mut *dump).await.unwrap();
    let (mut behind, mut delays) = (vec![], vec![]);
    for seq in 0..5 {
        let change = tokio::spawn({
            let store = store.clone();
            async move { (store.migrate().await, Instant::now()) }
        });
        waiting(&pool, &["ostro"]).await;
        let sent = Instant::now();
        a.append(held.epoch, seq, &[fact(held.now, b"1")], &[], &[], LEASE).await.unwrap();
        delays.push(sent.elapsed());
        let (tried, gone) = change.await.unwrap();
        gives_up(tried);
        behind.push(gone.saturating_duration_since(sent));
    }
    println!("the change gave up after {waited:?}; batches were behind it for {behind:?} and took {delays:?}");
    // 200 ms, and what a busy machine adds. Not how long the batches took: a commit of theirs may be slow by itself.
    assert!(behind.iter().all(|behind| *behind < Duration::from_millis(700)), "{behind:?}");
    dump.rollback().await.unwrap();

    store.migrate().await.unwrap();
    assert_eq!(a.append(held.epoch, 5, &[fact(held.now, b"1")], &[], &[], LEASE).await.unwrap(), 6);
    drop_database(&url).await;
}

/// A statement that waits for the turn would keep an old snapshot, for which `create index concurrently` by the node that
/// has the turn waits, as each needs the other to end first.
#[tokio::test]
async fn a_node_that_waits_for_its_turn_holds_nothing_open() {
    let Some(url) = empty_database("turn", None).await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    strict(&pool).await;
    let mut turn = pool.acquire().await.unwrap();
    sqlx::raw_sql("select pg_advisory_lock(1751741301, 0); set lock_timeout = '200ms'")
        .execute(&mut *turn)
        .await
        .unwrap();
    let store = Store::connect(&url, 0, 1).await.unwrap();
    let waits = tokio::spawn(async move { store.migrate().await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    for n in 0..5 {
        let sql = format!("create index concurrently on_seq_{n} on snapshot (seq)");
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&mut *turn).await.unwrap();
    }
    if waits.is_finished() {
        panic!("it does not wait any more: {:?}", waits.await.unwrap());
    }
    sqlx::raw_sql("select pg_advisory_unlock(1751741301, 0)").execute(&mut *turn).await.unwrap();
    waits.await.unwrap().unwrap();
    drop_database(&url).await;
}

#[tokio::test]
async fn two_nodes_that_start_together_apply_each_change_once() {
    let Some(url) = empty_database("together", None).await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    // A sequence counts the tries that were rolled back too. The pause has the other one get there meanwhile.
    sqlx::raw_sql("create sequence tries").execute(&pool).await.unwrap();
    inside_the_change(&pool, "perform nextval('tries'), pg_sleep(0.5);").await;
    let (a, b) = (Store::connect(&url, 0, 1).await.unwrap(), Store::connect(&url, 1, 1).await.unwrap());
    let (one, two) = tokio::join!(a.create(), b.create());
    one.unwrap();
    two.unwrap();
    let tries: (i64, bool) = sqlx::query_as("select last_value, is_called from tries").fetch_one(&pool).await.unwrap();
    assert_eq!(tries, (1, true));
    drop_database(&url).await;
}

/// Newest days first, and no further than the page needs: a list that read every day would be slow on a large table.
#[tokio::test]
async fn a_page_of_the_audit_reads_only_the_days_it_needs() {
    let Some(url) = database("audit_plan").await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    // The 60 days from 2020-01-01, 1,000 rows each.
    sqlx::raw_sql(
        "do $$ begin for n in 0..59 loop
             execute format('create table audit_%s partition of audit for values from (%L) to (%L)', n,
                            timestamptz '2020-01-01Z' + n * interval '1 day',
                            timestamptz '2020-01-02Z' + n * interval '1 day');
         end loop; end $$;
         insert into audit (shard, at, epoch, actor, proven, groups, via, action, target, details)
             select 0, timestamptz '2020-01-01Z' + n * interval '86.4 seconds', 1, 'a' || n % 20, 'token', '{}', '',
                    'Trigger', 'run:' || n, '{}' from generate_series(0, 59999) n;
         analyze audit;
         -- `analyze` looks into every day, and a session tells of its looks up to a second late: after the reset
         -- below, on a slow machine, which then counted all of them.
         select pg_stat_force_next_flush();",
    )
    .execute(&pool)
    .await
    .unwrap();
    // Postgres counts the looks into each partition, and tells of a session's when it ends at the latest.
    let looked_into = async |filter: AuditFilter| {
        sqlx::query("select pg_stat_reset()").execute(&pool).await.unwrap();
        let store = Store::connect(&url, 0, 1).await.unwrap();
        assert_eq!(store.audit(&filter, 100).await.unwrap().rows.len(), 100);
        drop(store);
        let sql = "select relname::text from pg_stat_user_tables
                   where relname ~ '^audit_' and coalesce(idx_scan, 0) + coalesce(seq_scan, 0) > 0";
        let counted = async {
            loop {
                let days: Vec<String> = sqlx::query_scalar(sql).fetch_all(&pool).await.unwrap();
                if !days.is_empty() {
                    return days;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), counted).await.unwrap()
    };
    // The days made ahead are empty, and are looked into first.
    let days = looked_into(AuditFilter::default()).await;
    assert!(days.contains(&"audit_59".to_owned()) && !days.contains(&"audit_58".to_owned()), "{days:?}");
    assert!(days.len() <= 9, "{days:?}");
    // In the middle of day 30.
    let before = Some((1_577_836_800_000 + 30 * 86_400_000 + 43_200_000, 0));
    assert_eq!(looked_into(AuditFilter { before, ..AuditFilter::default() }).await, ["audit_30"]);
    drop_database(&url).await;
}

/// Rows that fill an answer end the reading: the ones after them would be read, sent and kept for nothing.
#[tokio::test]
async fn a_full_page_of_large_audit_rows_reads_few_more_than_it_gives() {
    let Some(url) = database("audit_large").await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    // 400 rows of 200,000 bytes: 15 of them fill an answer.
    sqlx::raw_sql(
        "create table audit_long_ago partition of audit for values from ('2020-01-01Z') to ('2020-01-02Z');
         insert into audit (shard, at, epoch, actor, proven, groups, via, action, target, details)
             select 0, timestamptz '2020-01-01Z' + n * interval '1 second', 1, 'a', 'token',
                    array[repeat('g', 200000)], '', 'Trigger', 'run:' || n, '{}' from generate_series(1, 400) n;
         analyze audit;
         select pg_stat_reset();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = Store::connect(&url, 0, 1).await.unwrap();
    let page = store.audit(&AuditFilter::default(), 1000).await.unwrap();
    assert_eq!((page.rows.len(), page.more), (15, true));
    assert_eq!(page.rows[14].target, "run:386");
    drop(store);
    // Postgres tells of a session's reads when it ends at the latest.
    let sql = "select coalesce(idx_tup_fetch, 0) + coalesce(seq_tup_read, 0) from pg_stat_user_tables
               where relname = 'audit_long_ago'";
    let counted = async {
        loop {
            let read: i64 = sqlx::query_scalar(sql).fetch_one(&pool).await.unwrap();
            if read > 0 {
                return read;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let read = tokio::time::timeout(Duration::from_secs(10), counted).await.unwrap();
    assert!((16..=50).contains(&read), "{read} rows were read");
    drop_database(&url).await;
}

/// A question that takes too long is ended at both ends, and the connection is good for the next one.
#[tokio::test]
async fn a_slow_answer_from_the_audit_is_given_up() {
    let Some(url) = database("audit_slow").await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let store = Store::connect(&url, 0, 1).await.unwrap();
    let mut held = pool.begin().await.unwrap();
    sqlx::query("lock table audit in access exclusive mode").execute(&mut *held).await.unwrap();
    let asked = Instant::now();
    let answer = store.audit(&AuditFilter::default(), 1).await;
    assert!(matches!(answer, Err(StoreError::Slow)), "{answer:?}");
    assert!((4..8).contains(&asked.elapsed().as_secs()), "{:?}", asked.elapsed());
    held.rollback().await.unwrap();
    assert!(store.audit(&AuditFilter::default(), 1).await.unwrap().rows.is_empty());
    drop_database(&url).await;
}

/// A leader makes today's as its term begins, and then, at once and every hour, those of the days ahead. Without a
/// partition for its day no batch can be committed.
#[tokio::test]
async fn upkeep_makes_the_days_of_both_tables() {
    let Some(url) = empty_database("both_days", None).await else { return };
    let (store, pool) = (Store::connect(&url, 0, 1).await.unwrap(), sqlx::PgPool::connect(&url).await.unwrap());
    store.migrate().await.unwrap();
    let days = async |table| {
        let sql = "select array_agg(day::date - current_date order by day)
                   from generate_series(current_date - 9, current_date + 9, interval '1 day') day
                   where to_regclass($1 || '_' || to_char(day, 'YYYYMMDD')) is not null";
        sqlx::query_scalar::<_, Option<Vec<i32>>>(sql).bind(table).fetch_one(&pool).await.unwrap()
    };
    store.keep_today().await.unwrap();
    assert_eq!((days("fact").await, days("audit").await), (Some(vec![0]), Some(vec![0])));
    store.keep_partitions().await.unwrap();
    let all = Some(Vec::from_iter(0..=7));
    assert_eq!((days("fact").await, days("audit").await), (all.clone(), all));
    drop_database(&url).await;
}

/// The database's address by way of this process. From the signal on, nothing passes on the connections that are open
/// then, and nothing closes them, as when a host vanishes. New ones work.
async fn through(url: &str) -> (String, tokio::sync::watch::Sender<()>) {
    let options: PgConnectOptions = url.parse().unwrap();
    let target = format!("{}:{}", options.get_host(), options.get_port());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (silent, silenced) = tokio::sync::watch::channel(());
    tokio::spawn(async move {
        loop {
            let (mut inbound, _) = listener.accept().await.unwrap();
            let (target, mut silenced) = (target.clone(), silenced.clone());
            silenced.mark_unchanged();
            tokio::spawn(async move {
                let mut outbound = tokio::net::TcpStream::connect(target).await.unwrap();
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                    _ = silenced.changed() => std::future::pending().await,
                }
            });
        }
    });
    let (server, name) = url.rsplit_once('/').unwrap();
    (format!("{}@127.0.0.1:{port}/{name}", server.rsplit_once('@').unwrap().0), silent)
}

/// How long the store takes until it answers again, whatever it refuses before that.
async fn answers_again(store: &Store) -> Duration {
    let start = Instant::now();
    let again = async { while store.last_seq().await.is_err() {} };
    assert!(tokio::time::timeout(Duration::from_secs(60), again).await.is_ok(), "it never answers again");
    start.elapsed()
}

/// Otherwise each one costs whoever gets it the whole wait for a connection, one after the other.
#[tokio::test]
async fn an_idle_connection_that_fell_silent_is_replaced_at_once() {
    let Some(url) = database("silent_idle").await else { return };
    let (by_way, silent) = through(&url).await;
    let store = Store::connect(&by_way, 0, 1).await.unwrap();
    store.last_seq().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await; // it is back in the pool
    silent.send_replace(());
    tokio::time::timeout(Duration::from_secs(3), store.last_seq()).await.expect("it was not replaced").unwrap();
    drop_database(&url).await;
}

/// The caller's own limit ends the wait, and must not cost the pool the connection's place for good.
#[tokio::test]
async fn a_read_that_was_given_up_on_a_silent_connection_frees_its_place() {
    let Some(url) = database("silent_read").await else { return };
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let (by_way, silent) = through(&url).await;
    let store = Store::connect(&by_way, 0, 1).await.unwrap();
    let mut lock = observer.begin().await.unwrap();
    sqlx::raw_sql("lock table core_lease in access exclusive mode").execute(&mut *lock).await.unwrap();
    let given_up = tokio::time::timeout(Duration::from_secs(1), store.last_seq()).await;
    assert!(given_up.is_err(), "the read did not wait for the lock: {given_up:?}");
    silent.send_replace(());
    lock.rollback().await.unwrap();
    // As long as Postgres might still be at the statement, had it only been slow.
    let took = answers_again(&store).await;
    println!("free {took:?} after the silence");
    assert!(took < Duration::from_secs(40), "{took:?}");
    drop_database(&url).await;
}

/// The longest that a silent connection keeps its place: this read gives up 5 s after the silence at most, and how long
/// Postgres has been at its last statement then is not known. No sooner either: it may be at it for 30 s more.
#[tokio::test]
async fn a_read_of_the_record_that_was_given_up_on_a_silent_connection_frees_its_place() {
    let Some(url) = database("silent_record").await else { return };
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let (by_way, silent) = through(&url).await;
    let store = Store::connect(&by_way, 0, 1).await.unwrap();
    let mut lock = observer.begin().await.unwrap();
    sqlx::raw_sql("lock table audit in access exclusive mode").execute(&mut *lock).await.unwrap();
    let filter = AuditFilter::default();
    let (given_up, since) =
        tokio::join!(tokio::time::timeout(Duration::from_secs(60), store.audit(&filter, 1)), async {
            waiting(&observer, &["ostro"]).await;
            silent.send_replace(());
            lock.rollback().await.unwrap();
            Instant::now()
        });
    assert!(matches!(given_up, Ok(Err(StoreError::Slow))), "{given_up:?}");
    answers_again(&store).await;
    let took = since.elapsed();
    println!("free {took:?} after the silence");
    assert!((35..45).contains(&took.as_secs()), "{took:?}");
    drop_database(&url).await;
}

/// As the projector does after each of its failures.
#[tokio::test]
async fn a_tail_that_is_dropped_on_a_silent_connection_costs_the_store_none() {
    let Some(url) = database("silent_tail").await else { return };
    let (by_way, silent) = through(&url).await;
    let store = Store::connect(&by_way, 0, 1).await.unwrap();
    let tail = store.listen().await.unwrap();
    silent.send_replace(());
    drop(tail);
    let took = answers_again(&store).await;
    assert!(took < Duration::from_secs(10), "{took:?}");
    drop_database(&url).await;
}

/// Nobody else limits that wait. The change was sent, so it may have been made.
#[tokio::test]
async fn a_change_of_access_that_is_never_answered_is_given_up_as_unknown() {
    let Some(url) = database("silent_change").await else { return };
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    leader(&url, "journal-silent-change").await.take_over("journal-silent-change", "a:1", LEASE).await.unwrap();
    let (by_way, silent) = through(&url).await;
    let store = Store::connect(&by_way, 0, 1).await.unwrap();
    let mut lock = observer.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *lock).await.unwrap();
    let change = AccessChange::PutRole { name: "r".into(), permissions: vec!["read".into()] };
    let by = Actor::default();
    let (changed, took) = tokio::join!(
        async {
            let start = Instant::now();
            let changed = tokio::time::timeout(Duration::from_secs(60), store.change_access(1, &change, &by)).await;
            (changed.expect("nothing ends the wait"), start.elapsed())
        },
        async {
            waiting(&observer, &["ostro"]).await;
            silent.send_replace(());
            lock.rollback().await.unwrap();
        }
    )
    .0;
    assert!(matches!(changed, Err(StoreError::Unknown(_))), "{changed:?}");
    assert!((35..45).contains(&took.as_secs()), "{took:?}");
    store.last_seq().await.unwrap();
    drop_database(&url).await;
}

/// Whoever gives up a statement leaves it running at Postgres. If its place were free before it ends, callers that come
/// again and again would open ever more sessions, just when the database is slow.
#[tokio::test]
async fn reads_that_are_given_up_take_no_more_sessions_than_the_pool_has_places() {
    let Some(url) = database("slow_reads").await else { return };
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    // The pool under test is the only one here, once the session that made the schema is gone.
    let sessions = async || -> i64 {
        let sql =
            "select count(*) from pg_stat_activity where application_name = 'ostro' and datname = current_database()";
        sqlx::query_scalar(sql).fetch_one(&observer).await.unwrap()
    };
    let start = Instant::now();
    while sessions().await > 0 {
        assert!(start.elapsed() < Duration::from_secs(5), "the session that made the schema stays");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let store = Store::connect(&url, 0, 2).await.unwrap();
    // Each read waits for this lock until Postgres ends it after 10 s.
    let mut lock = observer.begin().await.unwrap();
    sqlx::raw_sql("lock table core_lease in access exclusive mode").execute(&mut *lock).await.unwrap();
    let mut callers = tokio::task::JoinSet::new();
    for _ in 0..6 {
        let store = store.clone();
        callers.spawn(async move {
            loop {
                drop(tokio::time::timeout(Duration::from_secs(1), store.last_seq()).await);
            }
        });
    }
    let (start, mut most) = (Instant::now(), 0);
    while start.elapsed() < Duration::from_secs(15) {
        most = most.max(sessions().await);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    callers.shutdown().await;
    lock.rollback().await.unwrap();
    assert_eq!(most, 2);
    drop_database(&url).await;
}

/// The connection is there, and falls silent with the statement that would make it listen.
#[tokio::test]
async fn a_tail_that_gets_no_answer_when_it_begins_is_given_up() {
    let Some(url) = database("silent_listen").await else { return };
    let options: PgConnectOptions = url.parse().unwrap();
    let target = format!("{}:{}", options.get_host(), options.get_port());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (inbound, _) = listener.accept().await.unwrap();
            let outbound = tokio::net::TcpStream::connect(&target).await.unwrap();
            let ((mut asks, mut told), (mut answers, mut to)) = (inbound.into_split(), outbound.into_split());
            tokio::spawn(async move { tokio::io::copy(&mut answers, &mut told).await });
            tokio::spawn(async move {
                let mut bytes = vec![0; 1 << 16];
                loop {
                    let read = tokio::io::AsyncReadExt::read(&mut asks, &mut bytes).await.unwrap_or(0);
                    if read == 0 {
                        break;
                    }
                    if bytes[..read].windows(6).any(|word| word == b"LISTEN") {
                        std::future::pending::<()>().await;
                    }
                    tokio::io::AsyncWriteExt::write_all(&mut to, &bytes[..read]).await.unwrap();
                }
            });
        }
    });
    let (server, name) = url.rsplit_once('/').unwrap();
    let by_way = format!("{}@127.0.0.1:{port}/{name}", server.rsplit_once('@').unwrap().0);
    let store = Store::connect(&by_way, 0, 1).await.unwrap();
    let listens = tokio::time::timeout(Duration::from_secs(20), store.listen()).await.expect("nothing ends the wait");
    assert!(matches!(listens, Err(StoreError::Slow)), "{:?}", listens.err());
    drop_database(&url).await;
}

/// sqlx would listen again by itself, and wait for that without a limit. Who reads the tail does it, with one.
#[tokio::test]
async fn a_tail_whose_session_ended_says_so() {
    let Some(url) = database("ended_tail").await else { return };
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let store = Store::connect(&url, 0, 1).await.unwrap();
    let mut tail = store.listen().await.unwrap();
    let sql = "select count(pg_terminate_backend(pid)) from pg_stat_activity
               where query like 'LISTEN%' and datname = current_database()";
    assert_eq!(sqlx::query_scalar::<_, i64>(sql).fetch_one(&observer).await.unwrap(), 1);
    let heard = tokio::time::timeout(Duration::from_secs(5), tail.recv()).await.expect("it listens on");
    assert!(heard.is_err(), "{heard:?}");
    drop_database(&url).await;
}
