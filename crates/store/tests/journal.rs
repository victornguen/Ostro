//! The facts journal against a real Postgres. Needs `TEST_DATABASE_URL`, and says so when it is missing.
#![allow(clippy::unwrap_used, clippy::panic)]

mod kit;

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
    kit::create(&admin, &name).await;
    if let Some(zone) = zone {
        let sql = format!("alter database {name} set timezone = '{zone}'");
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
    }
    Some(format!("{}/{name}", url.rsplit_once('/').unwrap().0))
}

/// For what only Postgres does: to tell of commits. What followers have of it everywhere is in
/// `a_follower_has_a_commit_within_the_time_of_its_poll`.
async fn notifying(name: &str) -> Option<String> {
    let url = std::env::var("TEST_DATABASE_URL");
    if let Ok(url) = url
        && kit::yugabyte(&sqlx::PgPool::connect(&url).await.unwrap()).await
    {
        eprintln!("NOT RUN: YugabyteDB tells nobody of commits, and no store listens there");
        return None;
    }
    database(name).await
}

async fn drop_database(url: &str) {
    kit::drop(url).await;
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
    kit::until_waiting(observer, &named(holders), holders.len() as i64).await;
}

/// The same for two that may be at two nodes, each with an observer there.
async fn both_waiting(one: (&sqlx::PgPool, &str), other: (&sqlx::PgPool, &str)) {
    kit::until_each_waits(&[(one.0, &named(&[one.1])), (other.0, &named(&[other.1]))]).await;
}

fn named(holders: &[&str]) -> String {
    format!("application_name in ('{}') and query not like 'select pg_notify%'", holders.join("', '"))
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
        drop_database(&url).await;
    }
}

#[tokio::test]
async fn inv3_a_batch_is_fenced_by_epoch_and_previous_seq() {
    let Some(url) = database("fence").await else { return };
    // Each pair that meets comes from two nodes if there are two.
    let url_2 = kit::second(&url);
    let (a, b) = (leader(&url, "journal-fence-a").await, leader(&url_2, "journal-fence-b").await);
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
    let observer_2 = sqlx::PgPool::connect(&url_2).await.unwrap();
    let facts = [fact(now, b"3"), fact(now, b"4")];
    let mut row = observer.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *row).await.unwrap();
    let (one, two, ()) =
        tokio::join!(b.append(2, 2, &facts, &[], &[], LEASE), c.append(2, 2, &facts, &[], &[], LEASE), async {
            both_waiting((&observer_2, "journal-fence-b"), (&observer, "journal-fence-c")).await;
            row.rollback().await.unwrap();
        });
    let won = [&one, &two].iter().filter(|outcome| matches!(outcome, Ok(4))).count();
    let fenced = [&one, &two].iter().filter(|outcome| matches!(outcome, Err(StoreError::Fenced(2)))).count();
    assert_eq!((won, fenced), (1, 1), "{one:?} {two:?}");

    // Two standbys taking over at the same moment: the second re-reads the row and finds the lease held.
    assert_eq!(b.append(2, 4, &[], &[], &[], Duration::ZERO).await.unwrap(), 4);
    let (d, e) = (leader(&url, "journal-fence-d").await, leader(&url_2, "journal-fence-e").await);
    let mut row = observer.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *row).await.unwrap();
    let (one, two, ()) = tokio::join!(
        d.take_over("journal-fence-d", "d:1", LEASE),
        e.take_over("journal-fence-e", "e:1", LEASE),
        async {
            both_waiting((&observer, "journal-fence-d"), (&observer_2, "journal-fence-e")).await;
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
    drop_database(&url).await;
}

/// Writes and takeovers that meet at the lease's row, in both orders. The sessions are not named after the holder, so
/// that it is the fence that decides and not that a takeover ends them. Who takes over does so from the other node if
/// there are two.
#[tokio::test]
async fn inv3_of_a_batch_and_a_takeover_that_meet_the_later_sees_the_earlier() {
    let Some(url) = database("fence_meet").await else { return };
    let url_2 = kit::second(&url);
    let (old, next) = (leader(&url, "journal-meet-a").await, leader(&url_2, "journal-meet-b").await);
    let now = old.take_over("journal-meet-a", "a:1", LEASE).await.unwrap().unwrap().now;
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let observer_2 = sqlx::PgPool::connect(&url_2).await.unwrap();
    sqlx::query("update core_lease set holder = 'gone'").execute(&observer).await.unwrap();

    // The takeover is first and not committed: the batch waits, and then finds the new epoch.
    let mut takeover = observer_2.begin().await.unwrap();
    let sql = "update core_lease set epoch = epoch + 1, holder = 'gone'";
    sqlx::query(sql).execute(&mut *takeover).await.unwrap();
    let key = [NewKey { flow: "f", key: "k", run: 7, generation: 1 }];
    let rows = [row(now, "alice")];
    let facts = [fact(now, b"old")];
    let (late, ()) = tokio::join!(old.append(1, 0, &facts, &key, &rows, LEASE), async {
        waiting(&observer, &["journal-meet-a"]).await;
        takeover.commit().await.unwrap();
    });
    assert!(matches!(late, Err(StoreError::Fenced(1))), "{late:?}");
    assert!(matches!(old.append(1, 0, &[], &[], &[], LEASE).await, Err(StoreError::Fenced(1))));
    assert_eq!((last_seq(&next).await, next.find_key("f", "k").await.unwrap()), (0, None));
    assert!(next.audit(&AuditFilter::default(), 10).await.unwrap().rows.is_empty());

    // The batch is first and not committed: the takeover waits, and then finds a lease that was renewed, or, if it was
    // not for long enough, the journal's new end.
    kit::commits_can_be_held(&observer).await;
    for (seq, lasts) in [(1, LEASE), (2, Duration::ZERO)] {
        sqlx::query("update core_lease set expires_at = clock_timestamp() - interval '1 second'")
            .execute(&observer)
            .await
            .unwrap();
        let gate = kit::hold_commits(&observer, seq).await;
        let batch = tokio::spawn({
            let old = old.clone();
            async move { old.append(2, seq - 1, &[fact(now, b"new")], &[], &[], lasts).await }
        });
        waiting(&observer, &["journal-meet-a"]).await;
        let (taken, batch) = tokio::join!(next.take_over("journal-meet-b", "b:1", LEASE), async {
            both_waiting((&observer, "journal-meet-a"), (&observer_2, "journal-meet-b")).await;
            gate.rollback().await.unwrap();
            batch.await.unwrap()
        });
        assert_eq!(batch.unwrap(), seq);
        let taken = taken.unwrap().map(|held| (held.epoch, held.last_seq));
        assert_eq!(taken, (lasts == Duration::ZERO).then_some((3, 2)));
    }

    // And with nobody that holds them, in whatever order they come.
    let (mut epoch, mut seq) = (3, 2);
    for _ in 0..30 {
        let sql = "update core_lease set holder = 'gone', expires_at = clock_timestamp() - interval '1 second'";
        sqlx::query(sql).execute(&observer).await.unwrap();
        let (batch, taken) = tokio::join!(
            old.append(epoch, seq, &facts, &[], &[], Duration::ZERO),
            next.take_over("journal-meet-b", "b:1", LEASE)
        );
        let taken = taken.unwrap().unwrap();
        epoch += 1;
        match batch {
            Ok(end) => seq = end,
            Err(StoreError::Fenced(of)) => assert_eq!(of, epoch - 1),
            other => panic!("{other:?}"),
        }
        assert_eq!((taken.epoch, taken.last_seq, last_seq(&next).await), (epoch, seq, seq));
    }
    drop_database(&url).await;
}

/// Whoever waits for the lease's row gives up by itself, also where `lock_timeout` does not count for a row: then it is
/// the statement's limit, which YugabyteDB keeps up to two seconds late.
#[tokio::test]
async fn nobody_waits_for_the_row_of_the_lease_without_end() {
    let Some(url) = database("row_bound").await else { return };
    let a = leader(&url, "journal-row-bound-a").await;
    let held = a.take_over("journal-row-bound-a", "a:1", LEASE).await.unwrap().unwrap();
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let yugabyte = kit::yugabyte(&observer).await;
    // In Postgres it is the second of `lock_timeout`, well before the 5 s of the statement.
    let most = Duration::from_secs(if yugabyte { 8 } else { 3 });
    let sql = "update core_lease set holder = 'gone', expires_at = clock_timestamp() - interval '1 second'";
    sqlx::query(sql).execute(&observer).await.unwrap();
    let mut row = observer.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *row).await.unwrap();
    let plain = Store::connect(&url, 0, 1).await.unwrap();
    let role = AccessChange::PutRole { name: "nightly".into(), permissions: vec!["read".into()] };
    let gives_up = |what: &str, start: Instant, error: Option<StoreError>| {
        let error = error.unwrap_or_else(|| panic!("{what}: it had the row"));
        assert!(if yugabyte { error.cancelled() } else { error.locked() }, "{what}: {error:?}");
        assert!(start.elapsed() < most, "{what}: {:?}", start.elapsed());
    };
    let start = Instant::now();
    gives_up("batch", start, a.append(1, 0, &[fact(held.now, b"1")], &[], &[], LEASE).await.err());
    let start = Instant::now();
    gives_up("takeover", start, a.take_over("journal-row-bound-a", "a:1", LEASE).await.err());
    let start = Instant::now();
    gives_up("release", start, a.release(1).await.err());
    let start = Instant::now();
    gives_up("roles", start, plain.change_access(1, &role, &Actor::default()).await.err());
    row.rollback().await.unwrap();
    assert_eq!(a.append(1, 0, &[fact(held.now, b"1")], &[], &[], LEASE).await.unwrap(), 1, "and nothing was left");
    drop_database(&url).await;
}

/// Whoever gave up a takeover does not lead, so one that got the row after that would leave the journal without a
/// leader for as long as the lease lasts.
#[tokio::test]
async fn a_takeover_that_nobody_waits_for_any_more_does_not_take_the_lease() {
    let Some(url) = database("gave_up").await else { return };
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    leader(&url, "journal-gave-up-a").await.take_over("journal-gave-up-a", "a:1", LEASE).await.unwrap().unwrap();
    let sql = "update core_lease set holder = 'gone', expires_at = clock_timestamp() - interval '1 second'";
    sqlx::query(sql).execute(&observer).await.unwrap();
    let b = leader(&url, "journal-gave-up-b").await;
    let mut row = observer.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *row).await.unwrap();
    // As a node does: with the wait, the store goes too. Well before the database itself would end the wait.
    let taking = tokio::spawn(async move { b.take_over("journal-gave-up-b", "b:1", LEASE).await });
    waiting(&observer, &["journal-gave-up-b"]).await;
    taking.abort();
    assert!(taking.await.unwrap_err().is_cancelled(), "it ended before it was given up");
    waiting(&observer, &["journal-gave-up-b"]).await;
    row.rollback().await.unwrap();

    let there = "select count(*) from pg_stat_activity where application_name = 'journal-gave-up-b'";
    let start = Instant::now();
    while sqlx::query_scalar::<_, i64>(there).fetch_one(&observer).await.unwrap() > 0 {
        assert!(start.elapsed() < Duration::from_secs(10), "its session stays");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let lease = "select epoch, holder, expires_at < clock_timestamp() from core_lease";
    let lease: (i64, String, bool) = sqlx::query_as(lease).fetch_one(&observer).await.unwrap();
    assert_eq!(lease, (1, "gone".to_owned(), true));
    let c = leader(&url, "journal-gave-up-c").await;
    assert_eq!(c.take_over("journal-gave-up-c", "c:1", LEASE).await.unwrap().unwrap().epoch, 2);
    drop_database(&url).await;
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

    // Nor can one batch have the same key twice.
    let new = |key, run| NewKey { flow: "f", key, run, generation: 1 };
    let clash = a.append(1, 2, &[fact(now, b"3")], &[new("new", 9), new("new", 10)], &[], LEASE).await;
    assert!(matches!(clash, Err(StoreError::KeyClash(_))), "{clash:?}");
    // One that is taken is found among others, and one that only looks like it is another.
    let clash = a.append(1, 2, &[], &[new("new", 9), new("k", 10)], &[], LEASE).await;
    assert!(matches!(clash, Err(StoreError::KeyClash(_))), "{clash:?}");
    assert_eq!(
        a.append(1, 2, &[], &[NewKey { flow: "k", key: "f", run: 11, generation: 1 }], &[], LEASE).await.unwrap(),
        2
    );

    // Another row that is there twice is no clash of keys: a flow would be told that its run exists.
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query("update core_lease set last_seq = 1").execute(&pool).await.unwrap();
    let twice = a.append(1, 1, &[fact(now, b"2")], &[], &[], LEASE).await;
    assert!(matches!(twice, Err(StoreError::Database(_))), "{twice:?}");
    let twice = a.append(1, 1, &[fact(now, b"2")], &[new("new", 9)], &[], LEASE).await;
    assert!(matches!(&twice, Err(StoreError::Database(error)) if error.to_string().contains("fact_")), "{twice:?}");
    assert_eq!(a.find_key("f", "new").await.unwrap(), None);
    drop_database(&url).await;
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
    drop_database(&url).await;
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
    drop_database(&url).await;
}

/// The connection ends while `COMMIT` waits: the caller cannot know the outcome. Before `COMMIT` it can.
#[tokio::test]
async fn an_error_during_commit_is_an_unknown_outcome() {
    let Some(url) = database("unknown").await else { return };
    let a = leader(&url, "journal-unknown-a").await;
    let now = a.take_over("journal-unknown-a", "a:1", LEASE).await.unwrap().unwrap().now;
    let test = sqlx::PgPool::connect(&url).await.unwrap();

    // Before `COMMIT`: the lease row is locked by another transaction, so the batch fails on its lock timeout, or in
    // YugabyteDB, where that does not count for a row, on its statement's.
    let mut lock = test.begin().await.unwrap();
    sqlx::query("select from core_lease for update").execute(&mut *lock).await.unwrap();
    let early = a.append(1, 0, &[fact(now, b"1")], &[], &[], LEASE).await;
    assert!(matches!(early, Err(StoreError::Database(_))), "{early:?}");
    lock.rollback().await.unwrap();

    // At `COMMIT`: a deferred check holds it open until the test ends the session.
    kit::commits_can_be_held(&test).await;
    let gate = kit::hold_commits(&test, 1).await;
    let append = tokio::spawn({
        let a = a.clone();
        async move { a.append(1, 0, &[fact(now, b"1")], &[], &[], LEASE).await }
    });
    let at_commit = "application_name = 'journal-unknown-a' and query = 'COMMIT'";
    kit::until_waiting(&test, at_commit, 1).await;
    let end = format!("select count(pg_terminate_backend(pid)) from pg_stat_activity where {at_commit}");
    let ended: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(end)).fetch_one(&test).await.unwrap();
    assert_eq!(ended, 1);
    let outcome = append.await.unwrap();
    assert!(matches!(outcome, Err(StoreError::Unknown(_))), "{outcome:?}");
    gate.rollback().await.unwrap();
    drop_database(&url).await;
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
    drop_database(&url).await;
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
    let Some(url) = notifying("listen").await else { return };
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
    drop_database(&url).await;
}

/// Whether it is told of them or not: it looks each second, as every server does, and a tail that is never told
/// anything is no error, which would be reported and tried again for ever.
#[tokio::test]
async fn a_follower_has_a_commit_within_the_time_of_its_poll() {
    const POLL: Duration = Duration::from_secs(1);
    let Some(url) = database("follow").await else { return };
    let standby = Store::connect(&url, 0, 2).await.unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let yugabyte = kit::yugabyte(&pool).await;
    assert_eq!(standby.notifies(), !yugabyte);
    let database = standby.database().unwrap();
    assert_eq!(database.yugabyte, yugabyte);
    assert!(database.version.starts_with(if yugabyte { "20" } else { "PostgreSQL " }), "{database:?}");
    let a = leader(&url, "journal-follow-a").await;
    let now = a.take_over("journal-follow-a", "a:1", LEASE).await.unwrap().unwrap().now;
    let mut tail = standby.listen().await.unwrap();
    let (mut seen, mut told) = (0, 0);
    for seq in 1..=3 {
        a.append(1, seq - 1, &[fact(now, b"1")], &[], &[], LEASE).await.unwrap();
        let committed = Instant::now();
        while seen < seq {
            tokio::select! {
                heard = tail.recv() => {
                    heard.unwrap();
                    told += 1;
                }
                () = tokio::time::sleep(POLL) => {}
            }
            seen = standby.read_after(seen, 10).await.unwrap().last().map_or(seen, |entry| entry.seq);
        }
        // And what a busy machine adds.
        assert!(committed.elapsed() < POLL * 2, "{:?}", committed.elapsed());
    }
    assert!(!yugabyte || told == 0, "a tail of YugabyteDB said something");
    // Nor is there a session that would tell or listen.
    let sql = "select count(*) from pg_stat_activity
               where datname = current_database() and (query ~* '^listen' or query like 'select pg_notify%')
                 and pid <> pg_backend_pid()";
    let sessions: i64 = sqlx::query_scalar(sql).fetch_one(&pool).await.unwrap();
    assert!(!yugabyte || sessions == 0, "{sessions}");
    drop_database(&url).await;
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
    drop_database(&url).await;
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
        kit::drop_old_facts(&a, 30).await.unwrap();
        assert_eq!(sqlx::query_scalar::<_, i64>(old).fetch_one(&pool).await.unwrap(), left, "{snapshot:?}");
    }
    assert_eq!(a.read_after(0, 10).await.unwrap().iter().map(|e| e.seq).collect::<Vec<_>>(), [3, 4, 5]);
    assert_eq!(sqlx::query_scalar::<_, i64>(ahead).fetch_one(&pool).await.unwrap(), 2, "recent ones stay");
    drop_database(&url).await;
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
    kit::drop_old_facts(&store, 30).await.unwrap();
    let left = "select count(*) from pg_class where relname = 'fact_default'";
    assert_eq!(sqlx::query_scalar::<_, i64>(left).fetch_one(&pool).await.unwrap(), 1);
    drop_database(&url).await;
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
    drop_database(&url).await;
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
    kit::commits_can_be_held(&test).await;
    let gate = kit::hold_commits(&test, 3).await;
    let append = tokio::spawn({
        let a = a.clone();
        async move { a.append(1, 2, &[fact(LONG_AGO, b"3")], &[], &[], LEASE).await }
    });
    waiting(&test, &["journal-drop-race-a"]).await;
    let upkeep = Store::connect(&url, 0, 1).await.unwrap();
    let drop = tokio::spawn(async move { kit::drop_old_facts(&upkeep, 30).await });
    // The batch still waits, and the drop for the batch.
    kit::until_waiting(&test, "query = 'COMMIT' or query like '%drop_old_fact_days%'", 2).await;
    gate.rollback().await.unwrap();

    assert_eq!(append.await.unwrap().unwrap(), 3);
    drop.await.unwrap().unwrap();
    let seqs: Vec<i64> = a.read_after(0, 10).await.unwrap().iter().map(|entry| entry.seq).collect();
    assert_eq!(seqs, [1, 2, 3], "a committed fact that no snapshot covers was dropped");
    drop_database(&url).await;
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
    drop_database(&url).await;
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
    let yugabyte = kit::yugabyte(&pool).await;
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
    // In YugabyteDB it is tried three times, two seconds apart, and each wait ends up to two seconds late:
    // 9.8 to 11.3 s in all.
    let most = Duration::from_secs(if yugabyte { 14 } else { 5 });
    let tried = tokio::time::timeout(most, store.migrate()).await;
    let waited = start.elapsed();
    gives_up(tried.expect("it waits for as long as the batch lasts"));
    batch.commit().await.unwrap();

    // The reverse: the change waits for a dump, and the leader's batch behind the change.
    let mut dump = pool.begin().await.unwrap();
    sqlx::raw_sql("lock table core_lease in access share mode").execute(&mut *dump).await.unwrap();
    let (mut behind, mut delays, mut seq) = (vec![], vec![], 0);
    while behind.len() < 5 {
        assert!(seq < 15, "most batches were behind no change: {behind:?}");
        let change = tokio::spawn({
            let store = store.clone();
            async move { (store.migrate().await, Instant::now()) }
        });
        waiting(&pool, &["ostro"]).await;
        let sent = Instant::now();
        // The batch has a second for its own lock. The leader sends it again after that, as after any error before the
        // commit.
        while let Err(refused) = a.append(held.epoch, seq, &[fact(held.now, b"1")], &[], &[], LEASE).await {
            assert!(yugabyte && refused.locked(), "{refused}");
        }
        seq += 1;
        delays.push(sent.elapsed());
        let done = Instant::now();
        let (tried, gone) = change.await.unwrap();
        gives_up(tried);
        // In YugabyteDB the change is tried a few times. A batch that is through is behind none of them any more.
        let gone = if yugabyte { gone.min(done) } else { gone };
        let round = gone.saturating_duration_since(sent);
        // There the try that was seen to wait may have ended before the batch was sent, which then met nobody: the round
        // is made again. In Postgres `waiting` is sure of it, and the 200 ms of the change may be over when a busy
        // machine gets to the batch.
        if !yugabyte || round > Duration::from_millis(50) {
            behind.push(round);
        }
    }
    println!("the change gave up after {waited:?}; batches were behind it for {behind:?} and took {delays:?}");
    // Not how long the batches took: a commit of theirs may be slow by itself.
    assert!(behind.iter().all(|behind| *behind < kit::behind_a_lock(yugabyte)), "{behind:?}");
    dump.rollback().await.unwrap();

    store.migrate().await.unwrap();
    assert_eq!(a.append(held.epoch, seq, &[fact(held.now, b"1")], &[], &[], LEASE).await.unwrap(), seq + 1);
    drop_database(&url).await;
}

/// In YugabyteDB a limit of a lock counts also what the answer about a free table takes, so there a change is made
/// again a few times. In Postgres it says that somebody is in the way, and whoever asked for the change comes back.
#[tokio::test]
async fn a_change_that_found_a_table_locked_for_a_moment_is_made_by_yugabyte() {
    let Some(url) = empty_database("locked_moment", None).await else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    strict(&pool).await;
    inside_the_change(&pool, "lock table core_lease in access exclusive mode;").await;
    let store = Store::connect(&url, 0, 1).await.unwrap();
    let mut dump = pool.begin().await.unwrap();
    sqlx::raw_sql("lock table core_lease in access share mode").execute(&mut *dump).await.unwrap();
    let (tried, ()) = tokio::join!(store.migrate(), async {
        // Until after the first try, and before the last.
        waiting(&pool, &["ostro"]).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        dump.rollback().await.unwrap();
    });
    if kit::yugabyte(&pool).await {
        tried.unwrap();
    } else {
        let refused = tried.unwrap_err().to_string();
        assert!(refused.contains("lock timeout"), "{refused}");
        store.migrate().await.unwrap();
    }
    let made: Vec<(i64, String)> = sqlx::query_as(CHANGES).fetch_all(&pool).await.unwrap();
    assert_eq!(made.iter().map(|change| change.0).collect::<Vec<_>>(), changes().0);
    drop_database(&url).await;
}

/// A server does not start with a database that would take its tables for a tablet each. Postgres knows no such thing.
/// The leader's own store does not ask: a server makes it only after the other.
#[tokio::test]
async fn a_yugabyte_database_that_is_not_colocated_is_refused() {
    let Some(url) = empty_database("not_colocated", None).await else { return };
    let admin = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap()).await.unwrap();
    if !kit::yugabyte(&admin).await {
        eprintln!("NOT RUN: Postgres has no databases that are not colocated, and takes each");
        Store::connect(&url, 0, 1).await.unwrap();
        return drop_database(&url).await;
    }
    drop_database(&url).await;
    sqlx::raw_sql("create database ostro_test_journal_not_colocated with colocation = false")
        .execute(&admin)
        .await
        .unwrap();
    let said = "this database cannot be used: the database ostro_test_journal_not_colocated is not colocated, so each \
                table, index and day would be a tablet of its own: make one with `create database \
                ostro_test_journal_not_colocated with colocation = true`";
    let history = ostro_store::History::new(&url, 0).unwrap();
    for refused in [Store::connect(&url, 0, 1).await.err(), history.projector().await.err()] {
        let refused = refused.unwrap();
        assert!(matches!(refused, StoreError::Unfit(_)), "{refused:?}");
        assert_eq!(refused.to_string(), said);
    }
    // And nothing was made in it.
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let sql = "select count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace
               where n.nspname in ('public', 'history') and c.relkind = 'r'";
    assert_eq!(sqlx::query_scalar::<_, i64>(sql).fetch_one(&pool).await.unwrap(), 0);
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
    sqlx::raw_sql("create sequence tries; create sequence once; select nextval('once')").execute(&pool).await.unwrap();
    inside_the_change(&pool, "perform nextval('tries'), pg_sleep(0.5);").await;
    let (a, b) = (Store::connect(&url, 0, 1).await.unwrap(), Store::connect(&url, 1, 1).await.unwrap());
    let (one, two) = tokio::join!(a.create(), b.create());
    one.unwrap();
    two.unwrap();
    // A session of YugabyteDB takes a hundred numbers at a time: there, each node that tried would have taken as many.
    let sql = "select t.last_value, t.is_called, o.last_value from tries t, once o";
    let tries: (i64, bool, i64) = sqlx::query_as(sql).fetch_one(&pool).await.unwrap();
    assert!(tries.1 && tries.0 == tries.2, "{tries:?}");
    assert!(tries.2 == 1 || kit::yugabyte(&pool).await, "{tries:?}");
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
    // In the middle of day 30.
    let before = Some((1_577_836_800_000 + 30 * 86_400_000 + 43_200_000, 0));
    if kit::yugabyte(&pool).await {
        // It does not know that the days are in the order of the list, and looks for the newest rows of each. But the
        // days after the page it leaves out, and of the others it reads a few rows, not what they hold.
        eprintln!("NOT RUN: that a page looks into no older day than it needs holds in Postgres alone");
        let days = looked_into(AuditFilter { before, ..AuditFilter::default() }).await;
        assert!(days.contains(&"audit_30".to_owned()) && !days.contains(&"audit_31".to_owned()), "{days:?}");
        assert!(days.iter().all(|day| day.len() < "audit_20270101".len()), "{days:?}");
        let read = kit::rows_read_for_pages(&pool).await;
        println!("a page of 100 rows read {read} rows of 31 days with 30,500");
        // 50 at a time of each day.
        assert!((101..=31 * 50 + 100).contains(&read), "{read} rows were read");
        return drop_database(&url).await;
    }
    // The days made ahead are empty, and are looked into first.
    let days = looked_into(AuditFilter::default()).await;
    assert!(days.contains(&"audit_59".to_owned()) && !days.contains(&"audit_58".to_owned()), "{days:?}");
    assert!(days.len() <= 9, "{days:?}");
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
    let yugabyte = kit::yugabyte(&pool).await;
    drop(store);
    // Postgres tells of a session's reads when it ends at the latest.
    let sql = "select coalesce(idx_tup_fetch, 0) + coalesce(seq_tup_read, 0) from pg_stat_user_tables
               where relname = 'audit_long_ago'";
    let counted = async {
        loop {
            let read: i64 = if yugabyte {
                kit::rows_read_for_pages(&pool).await
            } else {
                sqlx::query_scalar(sql).fetch_one(&pool).await.unwrap()
            };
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

/// A term begins with this. After YugabyteDB has lost a node, a statement that would make a table may not end for longer
/// than a lease, also where the table is there. So none is sent then: here each of them fails, and says of which table.
#[tokio::test]
async fn keep_today_asks_for_no_lock_when_the_days_are_there() {
    let Some(url) = database("today_there").await else { return };
    let (store, pool) = (Store::connect(&url, 0, 1).await.unwrap(), sqlx::PgPool::connect(&url).await.unwrap());
    let run = async |sql: String| {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&pool).await.unwrap();
    };
    for table in ["fact", "audit"] {
        let makes = format!("function keep_{table}_partitions(days_ahead integer) returns void language plpgsql");
        run(format!("create or replace {makes} as $$ begin raise exception 'a day of {table} is made'; end $$")).await;
    }
    store.keep_today().await.unwrap();
    store.keep_partitions().await.unwrap();

    // Only that of the table that lacks a day is called, and only if it is one of the days that are asked for. Those of
    // the journal come first, so the record's are missing alone at first.
    let sql = "select to_char(current_date + 7, 'YYYYMMDD'), to_char(current_date, 'YYYYMMDD')";
    let (last, today): (String, String) = sqlx::query_as(sql).fetch_one(&pool).await.unwrap();
    for table in ["audit", "fact"] {
        run(format!("drop table {table}_{last}")).await;
        store.keep_today().await.unwrap();
        let made = store.keep_partitions().await.unwrap_err().to_string();
        assert!(made.contains(&format!("a day of {table} is made")), "{made}");
    }
    for table in ["audit", "fact"] {
        run(format!("drop table {table}_{today}")).await;
        let made = store.keep_today().await.unwrap_err().to_string();
        assert!(made.contains(&format!("a day of {table} is made")), "{made}");
    }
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
    let Some(url) = notifying("silent_tail").await else { return };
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
    let Some(url) = notifying("silent_listen").await else { return };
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
    let Some(url) = notifying("ended_tail").await else { return };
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
