//! What the leader tells the followers of its commits, against a real Postgres. Needs `TEST_DATABASE_URL`, and says so
//! when it is missing. Apart from the journal's suite, and one test at a time: some of them keep the lock that Postgres
//! has for the notifications of the whole server, and its log, busy on purpose.
#![allow(clippy::unwrap_used, clippy::panic)]

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once};
use std::time::{Duration, Instant};

use ostro_store::{NewFact, Store, Tail};
use sqlx::postgres::PgConnectOptions;
use tokio::sync::{Mutex, MutexGuard};
use tracing_subscriber::filter::LevelFilter;

const LEASE: Duration = Duration::from_secs(10);

thread_local! {
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(vec![]) };
}

/// Writes to [`LOG`]. `#[tokio::test]` runs all of a test, the leader's notifier included, on one thread.
struct Log;

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.with_borrow_mut(|log| log.write(bytes))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A database of its own for each test, named apart from the other suites', and the turn of the test.
async fn database(name: &str) -> Option<(String, MutexGuard<'static, ()>)> {
    static TURN: Mutex<()> = Mutex::const_new(());
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        // In CI a skipped suite would show as a pass.
        assert!(
            std::env::var_os("CI").is_none(),
            "SKIPPED: TEST_DATABASE_URL is not set (and CI is set, so the suite fails)"
        );
        eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
        return None;
    };
    // One subscriber for all tests, as in the suite of the archive.
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        tracing_subscriber::fmt().with_max_level(LevelFilter::WARN).with_ansi(false).with_writer(|| Log).init();
    });
    let turn = TURN.lock().await;
    let name = format!("ostro_test_notify_{name}");
    let admin = sqlx::PgPool::connect(&url).await.unwrap();
    for sql in [format!("drop database if exists {name} with (force)"), format!("create database {name}")] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
    }
    let url = format!("{}/{name}", url.rsplit_once('/').unwrap().0);
    let store = Store::connect(&url, 0, 1).await.unwrap();
    store.migrate().await.unwrap();
    store.keep_partitions().await.unwrap();
    Some((url, turn))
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

/// What the standby hears next, while the leader renews its lease as it does when it has nothing to write: a
/// notification that waits too long for its turn on the server is lost.
async fn heard(leader: &Store, last_seq: i64, tail: &mut Tail) -> i64 {
    for _ in 0..20 {
        if let Ok(seq) = tokio::time::timeout(Duration::from_millis(500), tail.recv()).await {
            return seq.unwrap();
        }
        leader.append(1, last_seq, &[], &[], &[], LEASE).await.unwrap();
    }
    panic!("nobody told the standby")
}

/// Sessions in the database of `TEST_DATABASE_URL`, whose role must be a superuser to set the delay: each of their
/// commits takes 100 ms, and they take the lock of the notifications in turns, until they are dropped. The first of
/// these turns are over when this returns, and at least a dozen sessions wait for theirs.
async fn noise(observer: &sqlx::PgPool) -> tokio::task::JoinSet<()> {
    let elsewhere = std::env::var("TEST_DATABASE_URL").unwrap();
    let mut busy = tokio::task::JoinSet::new();
    for _ in 0..15 {
        let options: PgConnectOptions = elsewhere.parse().unwrap();
        let options = options.options([("commit_delay", "100000"), ("commit_siblings", "0")]);
        busy.spawn(async move {
            let mut session = sqlx::ConnectOptions::connect(&options).await.unwrap();
            loop {
                let sql = "select pg_notify('elsewhere', ''), pg_logical_emit_message(true, 'elsewhere', '')";
                sqlx::raw_sql(sql).execute(&mut session).await.unwrap();
            }
        });
    }
    let start = Instant::now();
    while queue(observer).await.0 < 12 {
        assert!(start.elapsed() < Duration::from_secs(5), "the others never queued for the lock");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    busy
}

/// How many wait for the lock of the notifications, and how many of them are the leader's `journal-elsewhere-a`.
async fn queue(observer: &sqlx::PgPool) -> (i64, i64) {
    let sql = "select count(*), count(*) filter (where application_name = 'journal-elsewhere-a')
               from pg_locks join pg_stat_activity using (pid)
               where locktype = 'object' and classid = 'pg_database'::regclass and objid = 0 and not granted";
    sqlx::query_as(sql).fetch_one(observer).await.unwrap()
}

/// Postgres has one lock for the notifications of all its databases, and a transaction that notifies keeps it until its
/// commit is on disk and on the standby. A batch that took it would wait behind every such commit on the server.
#[tokio::test]
async fn commits_with_notifications_in_another_database_do_not_hold_up_a_batch() {
    let Some((url, _turn)) = database("elsewhere").await else { return };
    let standby = Store::connect(&url, 0, 2).await.unwrap();
    let mut tail = standby.listen().await.unwrap();
    let a = leader(&url, "journal-elsewhere-a").await;
    let now = a.take_over("journal-elsewhere-a", "a:1", LEASE).await.unwrap().unwrap().now;

    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let mut busy = noise(&observer).await;
    let batches = tokio::spawn(async move {
        for seq in 0..5 {
            a.append(1, seq, &[fact(now, b"1")], &[], &[], LEASE).await.unwrap();
        }
        a
    });
    // Not how long the batches take: they also wait for the disk, which those commits keep busy.
    while !batches.is_finished() {
        assert_eq!(queue(&observer).await.1, 0, "the leader's session waits behind the others");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let a = batches.await.unwrap();
    let queued = queue(&observer).await.0;
    assert!(queued >= 12, "the others were done before the batches were: {queued} in the queue");
    busy.shutdown().await;

    // The standby hears of the last batch, though perhaps not of each.
    while heard(&a, 5, &mut tail).await != 5 {}
    drop_database(&url).await;
}

/// The wait for the lock of the notifications is limited, and by nothing but `lock_timeout`: it comes in the commit,
/// where the statement's time no longer counts. One notification is given up, and a later one arrives.
#[tokio::test]
async fn a_notification_that_waits_too_long_is_given_up_and_a_later_one_arrives() {
    let Some((url, _turn)) = database("given_up").await else { return };
    let standby = Store::connect(&url, 0, 2).await.unwrap();
    let mut tail = standby.listen().await.unwrap();
    let a = leader(&url, "journal-given-up-a").await;
    a.take_over("journal-given-up-a", "a:1", LEASE).await.unwrap().unwrap();
    let observer = sqlx::PgPool::connect(&url).await.unwrap();
    let mut busy = noise(&observer).await;

    // The next session of the leader's notifier shows that it gave up the one before.
    let mut waits: BTreeMap<i32, f64> = BTreeMap::new();
    let start = Instant::now();
    while waits.len() < 2 {
        assert!(start.elapsed() < Duration::from_secs(20), "it never gave up: {waits:?}");
        a.append(1, 0, &[], &[], &[], LEASE).await.unwrap();
        for _ in 0..20 {
            let sql = "select pid, extract(epoch from clock_timestamp() - query_start)::float8 from pg_stat_activity
                       where datname = current_database() and application_name = 'ostro' and wait_event_type = 'Lock'
                         and query like 'select pg_notify%'";
            let seen: Option<(i32, f64)> = sqlx::query_as(sql).fetch_optional(&observer).await.unwrap();
            if let Some((pid, waited)) = seen {
                let longest = waits.entry(pid).or_insert(waited);
                *longest = longest.max(waited);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    // 15 turns of 100 ms are longer than this.
    assert!(waits.values().all(|waited| *waited < 1.0), "it waited too long, in s: {waits:?}");
    busy.shutdown().await;
    assert_eq!(heard(&a, 0, &mut tail).await, 0);
    drop_database(&url).await;
}

/// A host that vanished answers nothing and closes nothing, and sqlx would wait for ever.
#[tokio::test]
async fn a_notifier_whose_connection_falls_silent_makes_a_new_one_and_says_so_once() {
    let Some((url, _turn)) = database("silent").await else { return };
    let standby = Store::connect(&url, 0, 2).await.unwrap();
    let mut tail = standby.listen().await.unwrap();
    // Passes on every connection but the second and the third.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let options: PgConnectOptions = url.parse().unwrap();
    let target = format!("{}:{}", options.get_host(), options.get_port());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        loop {
            let (mut inbound, _) = listener.accept().await.unwrap();
            let (number, target) = (accepted.fetch_add(1, Ordering::SeqCst) + 1, target.clone());
            tokio::spawn(async move {
                if number == 2 || number == 3 {
                    std::future::pending::<()>().await;
                }
                let mut outbound = tokio::net::TcpStream::connect(target).await.unwrap();
                drop(tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await);
            });
        }
    });
    let (server, name) = url.rsplit_once('/').unwrap();
    let through = format!("{}@127.0.0.1:{port}/{name}", server.rsplit_once('@').unwrap().0);
    let a = leader(&through, "journal-silent-a").await;
    a.take_over("journal-silent-a", "a:1", LEASE).await.unwrap().unwrap();
    assert_eq!(connections.load(Ordering::SeqCst), 1, "the next must be the notifier's");
    a.append(1, 0, &[], &[], &[], LEASE).await.unwrap();
    assert_eq!(heard(&a, 0, &mut tail).await, 0);
    assert!(connections.load(Ordering::SeqCst) >= 4, "it heard through a connection that passes nothing on");
    let log = String::from_utf8(LOG.take()).unwrap();
    assert_eq!(log.matches("a notification of commits is lost").count(), 1, "{log}");
    drop_database(&url).await;
}
