//! What a journal promises, held against both of its kinds: always the one in memory, and the one in Postgres with
//! `TEST_DATABASE_URL`, which says so when it is missing. What only Postgres has is in `journal.rs`.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ostro_store::{
    Actor, AuditFilter, AuditRow, Entry, LeaderInfo, MOST_BYTES, MOST_ROWS, NewAudit, NewFact, NewKey, Store,
    StoreError,
};
use serde_json::json;
use tokio::sync::Barrier;

/// Longer than any test takes.
const LEASE: Duration = Duration::from_secs(300);

struct Journal {
    /// Leads nothing.
    plain: Store,
    /// `None`: in memory.
    url: Option<String>,
}

impl Journal {
    fn memory() -> Self {
        Self { plain: Store::memory(), url: None }
    }

    /// In a database of the test's own.
    async fn postgres(case: &str) -> Option<Self> {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            // In CI a skipped suite would show as a pass.
            assert!(std::env::var_os("CI").is_none(), "SKIPPED: TEST_DATABASE_URL is not set (and CI is set)");
            eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
            return None;
        };
        // Postgres cuts a name at 63 bytes.
        let name = format!("ostro_test_either_{}", &case[..case.len().min(40)]);
        let admin = sqlx::PgPool::connect(&url).await.unwrap();
        for sql in [format!("drop database if exists {name} with (force)"), format!("create database {name}")] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
        }
        let url = format!("{}/{name}", url.rsplit_once('/').unwrap().0);
        Some(Self { plain: Store::connect(&url, 0, 2).await.unwrap(), url: Some(url) })
    }

    /// The store that `holder` leads with. In Postgres it has sessions of its own, named after the holder; in memory
    /// there is nothing to name.
    async fn store_of(&self, holder: &str) -> Result<Store, StoreError> {
        match &self.url {
            Some(url) => Store::connect_as(url, 0, holder).await,
            None => Ok(self.plain.clone()),
        }
    }
}

/// Takes the database with it, also when the case failed.
impl Drop for Journal {
    fn drop(&mut self) {
        let Some(url) = self.url.take() else { return };
        // A runtime cannot wait inside another, so on a thread of its own.
        let dropped = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let (server, name) = url.rsplit_once('/').unwrap();
                let admin = sqlx::PgPool::connect(&format!("{server}/postgres")).await.unwrap();
                let sql = format!("drop database {name} with (force)");
                sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
            });
        });
        // A second panic would hide why the case failed.
        assert!(dropped.join().is_ok() || std::thread::panicking(), "the test's database is still there");
    }
}

/// Each case is a test in the module `memory` and one in `postgres`.
macro_rules! on_both {
    ($($case:ident)*) => {
        mod memory {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $case() {
                let journal = super::Journal::memory();
                journal.plain.create().await.unwrap();
                journal.plain.keep_partitions().await.unwrap();
                super::$case(&journal).await;
            })*
        }
        mod postgres {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $case() {
                let Some(journal) = super::Journal::postgres(stringify!($case)).await else { return };
                journal.plain.create().await.unwrap();
                journal.plain.keep_partitions().await.unwrap();
                super::$case(&journal).await;
            })*
        }
    };
}

on_both! {
    inv3_a_batch_is_fenced_by_epoch_and_previous_seq
    inv3_of_two_batches_after_the_same_seq_one_is_written
    of_several_that_ask_for_a_free_lease_at_once_one_gets_it
    a_reader_sees_all_of_a_batch_or_nothing
    inv8_a_run_key_is_stored_once_and_a_clash_writes_nothing
    the_lease_is_taken_only_after_it_expires_or_is_released
    a_holder_name_that_postgres_would_not_keep_is_refused
    facts_are_read_back_as_written_and_nothing_follows_the_last
    pages_are_in_order_and_end_at_the_byte_bound
    a_batch_over_the_caps_is_refused
    inv3_an_audit_row_is_written_with_its_batch_or_not_at_all
    the_audit_is_read_newest_first_by_pages_and_filters
    a_page_of_the_audit_ends_before_it_is_too_large_to_send
    the_latest_snapshot_is_read_back_as_written
    upkeep_leaves_the_journal_as_it_is
}

fn fact(at: i64, payload: &[u8]) -> NewFact<'_> {
    NewFact { at, kind: "test", payload }
}

fn fenced<T: std::fmt::Debug>(result: Result<T, StoreError>, by: i64) {
    assert!(matches!(result, Err(StoreError::Fenced(epoch)) if epoch == by), "{result:?}");
}

async fn payloads(store: &Store) -> Vec<Vec<u8>> {
    store.read_after(0, 1_000).await.unwrap().into_iter().map(|entry| entry.payload).collect()
}

async fn inv3_a_batch_is_fenced_by_epoch_and_previous_seq(journal: &Journal) {
    let (a, b) = (journal.store_of("a").await.unwrap(), journal.store_of("b").await.unwrap());
    // Nobody has led yet: there is nothing to write under, not even an epoch 0.
    fenced(a.append(0, 0, &[], &[], &[], LEASE).await, 0);
    fenced(a.append(1, 0, &[], &[], &[], LEASE).await, 1);
    fenced(a.release(0).await, 0);
    assert_eq!(a.last_seq().await.unwrap(), 0);

    let held = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (1, 0));
    let now = held.now;
    assert_eq!(a.append(1, 0, &[fact(now, b"1"), fact(now, b"2")], &[], &[], LEASE).await.unwrap(), 2);
    for (epoch, prev_seq) in [(1, 0), (1, 1), (1, 3), (0, 2), (2, 2)] {
        fenced(a.append(epoch, prev_seq, &[fact(now, b"x")], &[], &[], LEASE).await, epoch);
    }
    assert_eq!(a.last_seq().await.unwrap(), 2);

    // What is refused does not renew the lease either.
    assert_eq!(a.append(1, 2, &[], &[], &[], Duration::ZERO).await.unwrap(), 2);
    fenced(a.append(1, 1, &[], &[], &[], LEASE).await, 1);
    assert_eq!(journal.plain.leader().await.unwrap(), None);

    let held = b.take_over("b", "b:1", LEASE).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (2, 2));
    // The old leader still knows exactly where the journal ends.
    fenced(a.append(1, 2, &[fact(now, b"x")], &[], &[], LEASE).await, 1);
    assert_eq!(b.append(2, 2, &[fact(now, b"3")], &[], &[], LEASE).await.unwrap(), 3);
    assert_eq!(payloads(&journal.plain).await, [b"1", b"2", b"3"]);
}

/// Each racer has a store of its own: in Postgres two clones of a leader's store would share its one connection, and
/// the second batch would wait for that and never meet the first at the lease row. Whether they meet there is still
/// left to chance here. The test of the same name as the case above, in `journal.rs`, holds the row until both wait.
async fn inv3_of_two_batches_after_the_same_seq_one_is_written(journal: &Journal) {
    const ROUNDS: i64 = 100;
    let stores = [journal.store_of("a").await.unwrap(), journal.store_of("b").await.unwrap()];
    let now = stores[0].take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let start = Arc::new(Barrier::new(2));
    let racers = stores.into_iter().zip([b"a", b"b"]).map(|(store, name)| {
        let start = start.clone();
        tokio::spawn(async move {
            let mut won = vec![];
            for prev_seq in 0..ROUNDS {
                start.wait().await;
                match store.append(1, prev_seq, &[fact(now, name)], &[], &[], LEASE).await {
                    Ok(seq) => won.push((seq, name.to_vec())),
                    lost => fenced(lost, 1),
                }
            }
            won
        })
    });
    let mut won = vec![];
    for racer in racers.collect::<Vec<_>>() {
        won.extend(racer.await.unwrap());
    }
    won.sort();
    let journal = journal.plain.read_after(0, 1_000).await.unwrap();
    assert_eq!(won, journal.into_iter().map(|entry| (entry.seq, entry.payload)).collect::<Vec<_>>());
    assert_eq!(won.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(), (1..=ROUNDS).collect::<Vec<_>>());
}

/// In Postgres that they meet at the lease row is left to chance; `journal.rs` has that race for certain.
async fn of_several_that_ask_for_a_free_lease_at_once_one_gets_it(journal: &Journal) {
    // Postgres takes about a tenth of a second to end the sessions of the last holder, twice in a round.
    let rounds = if journal.url.is_some() { 5 } else { 100 };
    let mut takers = vec![];
    for name in ["a", "b", "c", "d"] {
        takers.push((name, journal.store_of(name).await.unwrap()));
    }
    // It has the lease before each round: a takeover ends the sessions of the holder before it, and in Postgres a taker
    // that had won the last round could be cut off in the middle of asking.
    let last = journal.store_of("last").await.unwrap();
    for round in 0..rounds {
        let held = last.take_over("last", "last:1", LEASE).await.unwrap().unwrap();
        assert_eq!(held.epoch, 2 * round + 1);
        last.release(held.epoch).await.unwrap();
        let start = Arc::new(Barrier::new(takers.len()));
        let asked: Vec<_> = takers
            .iter()
            .cloned()
            .map(|(name, store)| {
                let start = start.clone();
                tokio::spawn(async move {
                    start.wait().await;
                    (name, store.take_over(name, "a:1", LEASE).await.unwrap())
                })
            })
            .collect();
        let mut won = vec![];
        for taker in asked {
            let (name, held) = taker.await.unwrap();
            won.extend(held.map(|held| (name, held.epoch)));
        }
        let leader = journal.plain.leader().await.unwrap().unwrap();
        assert_eq!(won, [(leader.holder.as_str(), 2 * round + 2)], "round {round}");
        last.release(leader.epoch).await.unwrap(); // whoever holds it: a release asks only for the epoch
    }
}

async fn a_reader_sees_all_of_a_batch_or_nothing(journal: &Journal) {
    const BATCHES: i64 = 200;
    const SIZE: i64 = 50;
    let a = journal.store_of("a").await.unwrap();
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let start = Arc::new(Barrier::new(2));
    let reader = tokio::spawn({
        let (plain, start) = (journal.plain.clone(), start.clone());
        async move {
            start.wait().await;
            let mut seen = 0;
            while seen < BATCHES * SIZE {
                // Whole batches fit the limit, so a page that ends inside one shows a part of it.
                seen += plain.read_after(seen, 20 * SIZE).await.unwrap().len() as i64;
                assert_eq!(seen % SIZE, 0, "a part of a batch");
                let last = plain.last_seq().await.unwrap();
                assert!(last >= seen && last % SIZE == 0, "the journal is said to end at {last}, after {seen}");
                // The run that a batch makes is found as soon as its facts are.
                let key = (seen / SIZE).to_string();
                assert_eq!(plain.find_key("f", &key).await.unwrap(), (seen > 0).then_some(seen), "of {seen}");
                tokio::task::yield_now().await;
            }
        }
    });
    start.wait().await;
    for batch in 1..=BATCHES {
        let (key, run) = (batch.to_string(), batch * SIZE);
        let key = NewKey { flow: "f", key: &key, run, generation: 1 };
        a.append(1, run - SIZE, &[fact(now, b"1"); SIZE as usize], &[key], &[], LEASE).await.unwrap();
        tokio::task::yield_now().await;
    }
    tokio::time::timeout(Duration::from_secs(60), reader).await.unwrap().unwrap();
}

async fn inv8_a_run_key_is_stored_once_and_a_clash_writes_nothing(journal: &Journal) {
    let a = journal.store_of("a").await.unwrap();
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let key = |flow, key, run| NewKey { flow, key, run, generation: 1 };
    assert_eq!(a.append(1, 0, &[fact(now, b"1")], &[key("f", "k", 7)], &[], LEASE).await.unwrap(), 1);
    // Free from here on: a batch that is refused must not renew the lease.
    assert_eq!(a.append(1, 1, &[], &[key("g", "k", 8)], &[], Duration::ZERO).await.unwrap(), 1, "another flow's");

    let clash = a.append(1, 1, &[fact(now, b"x")], &[key("f", "new", 9), key("f", "k", 10)], &[], LEASE).await;
    assert!(matches!(clash, Err(StoreError::KeyClash(_))), "{clash:?}");
    let twice = a.append(1, 1, &[fact(now, b"x")], &[key("f", "new", 9), key("f", "new", 10)], &[], LEASE).await;
    assert!(matches!(twice, Err(StoreError::KeyClash(_))), "{twice:?}");
    // The fence comes first: the keys of a leader that was replaced say nothing.
    fenced(a.append(1, 0, &[], &[key("f", "k", 10)], &[], LEASE).await, 1);

    let plain = &journal.plain;
    assert_eq!(plain.leader().await.unwrap(), None);
    assert_eq!(plain.find_key("f", "k").await.unwrap(), Some(7));
    assert_eq!(plain.find_key("g", "k").await.unwrap(), Some(8));
    assert_eq!(plain.find_key("f", "new").await.unwrap(), None);
    assert_eq!(payloads(plain).await, [b"1"]);
    assert_eq!(a.append(1, 1, &[fact(now, b"2")], &[key("f", "new", 9)], &[], LEASE).await.unwrap(), 2);
    assert_eq!(plain.find_key("f", "new").await.unwrap(), Some(9));

    // The same letters, cut elsewhere: two flows, and two keys.
    let alike = [key("a", "bc", 11), key("ab", "c", 12)];
    assert_eq!(a.append(1, 2, &[], &alike, &[], LEASE).await.unwrap(), 2);
    assert_eq!(plain.find_key("a", "bc").await.unwrap(), Some(11));
    assert_eq!(plain.find_key("ab", "c").await.unwrap(), Some(12));
    assert_eq!(plain.find_key("abc", "").await.unwrap(), None);
}

async fn the_lease_is_taken_only_after_it_expires_or_is_released(journal: &Journal) {
    let (a, b, plain) = (journal.store_of("a").await.unwrap(), journal.store_of("b").await.unwrap(), &journal.plain);
    assert_eq!(plain.leader().await.unwrap(), None);
    let held = a.take_over("a", "http://a.test", LEASE).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (1, 0));
    let wall = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap();
    assert!((wall - held.now).abs() < 3_600_000, "{} is not the time in milliseconds", held.now);
    assert_eq!(b.take_over("b", "http://b.test", LEASE).await.unwrap(), None, "held by another");
    assert_eq!(a.take_over("a", "http://a.test", LEASE).await.unwrap(), None, "held by itself");
    let leads = |epoch, holder: &str, last_seq| {
        Some(LeaderInfo { epoch, holder: holder.into(), address: format!("http://{holder}.test"), last_seq })
    };
    assert_eq!(plain.leader().await.unwrap(), leads(1, "a", 0));

    // A batch sets the end of the lease anew, here to a sooner one.
    assert_eq!(a.append(1, 0, &[], &[], &[], Duration::from_secs(1)).await.unwrap(), 0);
    assert_eq!(b.take_over("b", "http://b.test", LEASE).await.unwrap(), None, "not over yet");
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(plain.leader().await.unwrap(), None);
    // As long as nobody took it, its last holder may go on.
    assert_eq!(a.append(1, 0, &[fact(held.now, b"1")], &[], &[], LEASE).await.unwrap(), 1);
    assert_eq!(plain.leader().await.unwrap(), leads(1, "a", 1));
    assert_eq!(b.take_over("b", "http://b.test", LEASE).await.unwrap(), None);

    a.append(1, 1, &[], &[], &[], Duration::ZERO).await.unwrap();
    assert_eq!(plain.leader().await.unwrap(), None);
    let held = b.take_over("b", "http://b.test", Duration::from_millis(100)).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (2, 1));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let held = b.take_over("b", "http://b.test", LEASE).await.unwrap().unwrap();
    assert_eq!((held.epoch, held.last_seq), (3, 1), "its own lease, expired");

    b.release(3).await.unwrap();
    assert_eq!(plain.leader().await.unwrap(), None);
    b.release(3).await.unwrap(); // it is still the last holder
    assert_eq!(a.take_over("a", "http://a.test", LEASE).await.unwrap().unwrap().epoch, 4, "released: no wait");
    fenced(b.release(3).await, 3);
    assert_eq!(plain.leader().await.unwrap(), leads(4, "a", 1));
}

async fn a_holder_name_that_postgres_would_not_keep_is_refused(journal: &Journal) {
    let long = "x".repeat(64);
    for name in ["", "with space", "\u{e9}", "ostro", &long] {
        // In Postgres the name is refused as that of the holder's sessions, in memory when it asks for the lease.
        let asked = match journal.store_of(name).await {
            Ok(store) => store.take_over(name, "a:1", LEASE).await,
            Err(error) => Err(error),
        };
        assert!(matches!(&asked, Err(StoreError::Holder(refused)) if refused == name), "{asked:?}");
    }
    assert_eq!(journal.plain.leader().await.unwrap(), None);
    let longest = &long[1..];
    let store = journal.store_of(longest).await.unwrap();
    assert!(store.take_over(longest, "a:1", LEASE).await.unwrap().is_some());
}

async fn facts_are_read_back_as_written_and_nothing_follows_the_last(journal: &Journal) {
    let (a, plain) = (journal.store_of("a").await.unwrap(), &journal.plain);
    assert!(plain.read_after(0, 10).await.unwrap().is_empty());
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let bodies: [&[u8]; 4] = [b"", b"\x00\xff", b"{\"a\":1}", &[7; 30]];
    let kinds = ["one", "two", "three", "four"];
    let written = |n: usize| Entry {
        seq: n as i64 + 1,
        at: now + n as i64,
        kind: kinds[n].to_owned(),
        payload: bodies[n].to_vec(),
    };
    let new = |n: usize| NewFact { at: now + n as i64, kind: kinds[n], payload: bodies[n] };
    assert_eq!(a.append(1, 0, &[new(0), new(1), new(2)], &[], &[], LEASE).await.unwrap(), 3);
    assert_eq!(a.append(1, 3, &[new(3)], &[], &[], LEASE).await.unwrap(), 4);

    assert_eq!(plain.read_after(0, 1_000).await.unwrap(), [0, 1, 2, 3].map(written));
    assert_eq!(plain.read_after(1, 2).await.unwrap(), [1, 2].map(written));
    let page = plain.read_page(3, 10).await.unwrap();
    assert_eq!((page.before, page.facts), (Some(now + 2), vec![written(3)]));
    for (after, limit) in [(4, 10), (5, 10), (i64::MAX, 10), (0, 0)] {
        let page = plain.read_page(after, limit).await.unwrap();
        assert_eq!((page.before, page.facts), (None, vec![]), "{limit} after {after}");
    }
}

async fn pages_are_in_order_and_end_at_the_byte_bound(journal: &Journal) {
    let a = journal.store_of("a").await.unwrap();
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let (most, half) = (vec![b'x'; MOST_BYTES], vec![b'y'; MOST_BYTES / 2]);
    let mut seq = 0;
    // As many bytes as one batch may have, then one more; two halves, which fill a page to the byte; small ones.
    for (n, payload) in [&most[..], b"z", &half, &half, b"", b"", &most].into_iter().enumerate() {
        seq = a.append(1, seq, &[fact(now + n as i64, payload)], &[], &[], LEASE).await.unwrap();
    }
    a.append(1, seq, &vec![fact(now + 7, b"small"); 1_001], &[], &[], LEASE).await.unwrap();
    let page = async |after| {
        let page = journal.plain.read_page(after, 1_000).await.unwrap();
        (page.facts.iter().map(|entry| entry.seq).collect::<Vec<_>>(), page.before.map(|at| at - now))
    };
    // The fact before a page comes with its time alone, and takes nothing of the bound.
    assert_eq!(page(0).await, (vec![1], None));
    assert_eq!(page(1).await, (vec![2, 3], Some(0)));
    assert_eq!(page(2).await, (vec![3, 4, 5, 6], Some(1)));
    assert_eq!(page(6).await, (vec![7], Some(5)));
    assert_eq!(page(7).await, ((8..=1_007).collect(), Some(6)), "as many facts as were asked for");
    assert_eq!(page(1_007).await, (vec![1_008], Some(7)));
    assert_eq!(page(1_008).await, (vec![], None), "nothing follows, so nothing is told");
}

async fn a_batch_over_the_caps_is_refused(journal: &Journal) {
    let a = journal.store_of("a").await.unwrap();
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let (many, large) = (vec![fact(now, b"1"); MOST_ROWS], vec![0; MOST_BYTES]);
    let key = NewKey { flow: "f", key: "k", run: 1, generation: 1 };
    // Keys are rows too.
    let rows = a.append(1, 0, &many, &[key], &[], LEASE).await;
    assert!(matches!(rows, Err(StoreError::TooBig { rows, bytes: MOST_ROWS }) if rows == MOST_ROWS + 1), "{rows:?}");
    let bytes = a.append(1, 0, &[fact(now, &large), fact(now, b"1")], &[], &[], LEASE).await;
    assert!(matches!(bytes, Err(StoreError::TooBig { rows: 2, bytes }) if bytes == MOST_BYTES + 1), "{bytes:?}");
    // And audit rows.
    let rows = a.append(1, 0, &many, &[], &[row(now, "f")], LEASE).await;
    assert!(matches!(rows, Err(StoreError::TooBig { rows, .. }) if rows == MOST_ROWS + 1), "{rows:?}");
    let bytes = a.append(1, 0, &[fact(now, &large)], &[], &[row(now, "f")], LEASE).await;
    assert!(matches!(bytes, Err(StoreError::TooBig { rows: 2, bytes }) if bytes > MOST_BYTES), "{bytes:?}");
    assert_eq!(a.last_seq().await.unwrap(), 0);
    assert_eq!(a.find_key("f", "k").await.unwrap(), None);
    assert_eq!(audit(&a, AuditFilter::default()).await, []);

    let most = MOST_ROWS as i64;
    assert_eq!(a.append(1, 0, &many, &[], &[], LEASE).await.unwrap(), most);
    assert_eq!(a.append(1, most, &[fact(now, &large)], &[], &[], LEASE).await.unwrap(), most + 1);
}

/// By alice, with a text in each place that has one.
fn row(at: i64, target: &str) -> NewAudit {
    let groups = vec!["data-eng".to_owned(), String::new(), "\"{,}\\ \u{e9}".to_owned()];
    let by = Actor { name: "alice".into(), proven: "token".into(), groups, via: "server-2".into() };
    NewAudit { at, by, action: "Trigger", target: target.into(), details: json!({"key": "k", "n": [1, null]}) }
}

async fn audit(store: &Store, filter: AuditFilter) -> Vec<AuditRow> {
    let page = store.audit(&filter, 1_000).await.unwrap();
    assert!(!page.more);
    page.rows
}

async fn inv3_an_audit_row_is_written_with_its_batch_or_not_at_all(journal: &Journal) {
    let a = journal.store_of("a").await.unwrap();
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let written = |id: i64, epoch: i64, new: NewAudit| {
        let NewAudit { at, by, action, target, details } = new;
        AuditRow { id, at, epoch, by, action: action.into(), target, details }
    };
    let bare = |at| NewAudit { at, by: Actor::default(), action: "AgentGone", target: "a1".into(), details: json!({}) };
    let key = |run| NewKey { flow: "f", key: "k", run, generation: 1 };
    // Several in one batch: their lists of groups differ in length.
    assert_eq!(a.append(1, 0, &[fact(now, b"1")], &[key(1)], &[row(now, "run:1"), bare(now)], LEASE).await.unwrap(), 1);
    // And without a fact, which moves nothing of the journal.
    assert_eq!(a.append(1, 1, &[], &[], &[bare(now + 1)], LEASE).await.unwrap(), 1);
    let (first, second) = (written(1, 1, row(now, "run:1")), written(2, 1, bare(now)));
    let there = [written(3, 1, bare(now + 1)), second, first];
    assert_eq!(audit(&journal.plain, AuditFilter::default()).await, there);

    // A batch that is refused: another previous seq, another epoch, a run key that is taken. Each with a fact and without.
    for facts in [&[fact(now, b"2")][..], &[]] {
        fenced(a.append(1, 0, facts, &[], &[row(now, "run:2")], LEASE).await, 1);
        fenced(a.append(2, 1, facts, &[], &[row(now, "run:2")], LEASE).await, 2);
        assert!(a.append(1, 1, facts, &[key(2)], &[row(now, "run:2")], LEASE).await.is_err());
    }
    a.release(1).await.unwrap();
    let b = journal.store_of("b").await.unwrap();
    assert_eq!(b.take_over("b", "b:1", LEASE).await.unwrap().unwrap().epoch, 2);
    for facts in [&[fact(now, b"2")][..], &[]] {
        fenced(a.append(1, 1, facts, &[], &[row(now, "run:2")], LEASE).await, 1);
    }
    assert_eq!(audit(&journal.plain, AuditFilter::default()).await, there);
    assert_eq!(payloads(&journal.plain).await, [b"1"]);

    // The next leader's rows follow.
    assert_eq!(b.append(2, 1, &[], &[], &[bare(now + 2)], LEASE).await.unwrap(), 1);
    let last = audit(&journal.plain, AuditFilter::default()).await.remove(0);
    assert!(last.epoch == 2 && last.id > there[0].id, "{last:?}");
}

async fn the_audit_is_read_newest_first_by_pages_and_filters(journal: &Journal) {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    let a = journal.store_of("a").await.unwrap();
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let long = "x".repeat(5_000);
    // By times that do not follow the ids, over two days and with equal ones.
    let of = |at, name: &str, action, target: &str| {
        let by = Actor { name: name.into(), ..Actor::default() };
        NewAudit { at, by, action, target: target.into(), details: json!({}) }
    };
    let rows = [
        of(now + DAY, "alice", "Trigger", "run:1"),
        of(now, "bob", "Cancel", "run:1"),
        of(now + 5, "alice", "Cancel", "run:10"),
        of(now + 5, &long, "Trigger", "f"),
        of(now + 5, &format!("{long}y"), "SetPaused", &long),
        of(now + DAY, "", "SetPaused", "f"),
    ];
    a.append(1, 0, &[], &[], &rows, LEASE).await.unwrap();
    let ids = |rows: &[AuditRow]| rows.iter().map(|row| row.id).collect::<Vec<_>>();
    let plain = &journal.plain;
    let order = [6, 1, 5, 4, 3, 2];
    assert_eq!(ids(&audit(plain, AuditFilter::default()).await), order);

    for limit in 1..=7 {
        let (mut seen, mut before) = (vec![], None);
        loop {
            let page = plain.audit(&AuditFilter { before, ..AuditFilter::default() }, limit).await.unwrap();
            seen.extend(ids(&page.rows));
            assert!(page.rows.len() == limit as usize || !page.more, "{page:?}");
            if !page.more {
                break;
            }
            before = page.rows.last().map(|row| (row.at, row.id));
        }
        assert_eq!(seen, order, "{limit} at a time");
    }

    let text = |text: &str| Some(text.to_owned());
    let none = AuditFilter::default;
    for (filter, wanted) in [
        (AuditFilter { actor: text("alice"), ..none() }, vec![1, 3]),
        (AuditFilter { actor: text("Alice"), ..none() }, vec![]),
        (AuditFilter { actor: text(""), ..none() }, vec![6]),
        (AuditFilter { actor: text(&long), ..none() }, vec![4]),
        (AuditFilter { action: text("Cancel"), ..none() }, vec![3, 2]),
        (AuditFilter { target: text("run:1"), ..none() }, vec![1, 2]),
        (AuditFilter { target: text(&long), ..none() }, vec![5]),
        (AuditFilter { since: Some(now + 5), ..none() }, vec![6, 1, 5, 4, 3]),
        (AuditFilter { since: Some(now + 6), ..none() }, vec![6, 1]),
        (AuditFilter { before: Some((now + 5, 5)), ..none() }, vec![4, 3, 2]),
        (AuditFilter { actor: text("alice"), action: text("Cancel"), target: text("run:10"), ..none() }, vec![3]),
        (AuditFilter { actor: text("alice"), action: text("Cancel"), target: text("run:1"), ..none() }, vec![]),
        (AuditFilter { actor: text("alice"), before: Some((now + DAY, 1)), since: Some(now), ..none() }, vec![3]),
    ] {
        assert_eq!(ids(&audit(plain, filter.clone()).await), wanted, "{filter:?}");
    }
}

async fn a_page_of_the_audit_ends_before_it_is_too_large_to_send(journal: &Journal) {
    let a = journal.store_of("a").await.unwrap();
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let large = |n: i64| NewAudit {
        by: Actor { groups: vec!["g".repeat(1_000); 1_000], ..Actor::default() },
        ..row(now + n, "f")
    };
    a.append(1, 0, &[], &[], &[0, 1, 2, 3].map(large), LEASE).await.unwrap();
    let page = journal.plain.audit(&AuditFilter::default(), 100).await.unwrap();
    assert_eq!((page.rows.iter().map(|row| row.id).collect::<Vec<_>>(), page.more), (vec![4, 3, 2], true));
    let filter = AuditFilter { before: Some((now + 1, 2)), ..AuditFilter::default() };
    let page = journal.plain.audit(&filter, 100).await.unwrap();
    assert_eq!((page.rows.len(), page.more), (1, false));
}

async fn the_latest_snapshot_is_read_back_as_written(journal: &Journal) {
    let (a, plain) = (journal.store_of("a").await.unwrap(), &journal.plain);
    let ahead = plain.put_snapshot(0, b"of a journal that nobody has led").await;
    assert!(matches!(ahead, Err(StoreError::SnapshotAhead(0))), "{ahead:?}");
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    assert_eq!(a.append(1, 0, &[fact(now, b"1"); 5], &[], &[], LEASE).await.unwrap(), 5);
    assert_eq!(plain.latest_snapshot().await.unwrap(), None);
    for (seq, body, latest) in [
        (0, &b""[..], (0, &b""[..])),
        (3, b"\x00\xff three", (3, b"\x00\xff three")),
        (5, b"five", (5, b"five")),
        // Two standbys write the same state at the same seq: the first stays.
        (5, b"five again", (5, b"five")),
        // A standby that is behind.
        (4, b"four", (5, b"five")),
    ] {
        plain.put_snapshot(seq, body).await.unwrap();
        assert_eq!(a.latest_snapshot().await.unwrap(), Some((latest.0, latest.1.to_vec())), "after {seq}");
    }
    let ahead = plain.put_snapshot(6, b"of a journal that does not exist").await;
    assert!(matches!(ahead, Err(StoreError::SnapshotAhead(6))), "{ahead:?}");
    assert_eq!(plain.latest_snapshot().await.unwrap(), Some((5, b"five".to_vec())));
}

/// What a leader does at the start of its term and every hour, and a standby after each snapshot.
async fn upkeep_leaves_the_journal_as_it_is(journal: &Journal) {
    let (a, plain) = (journal.store_of("a").await.unwrap(), &journal.plain);
    let now = a.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    let key = NewKey { flow: "f", key: "k", run: 7, generation: 1 };
    a.append(1, 0, &[fact(now, b"1"), fact(now, b"2")], &[key], &[], LEASE).await.unwrap();
    plain.put_snapshot(2, b"two").await.unwrap();
    let leader = plain.leader().await.unwrap();
    plain.create().await.unwrap();
    plain.migrate().await.unwrap();
    plain.check_schema().await.unwrap();
    plain.keep_partitions().await.unwrap();
    plain.drop_old_fact_partitions(30).await.unwrap();
    assert_eq!(payloads(plain).await, [b"1", b"2"]);
    assert_eq!(plain.find_key("f", "k").await.unwrap(), Some(7));
    assert_eq!(plain.latest_snapshot().await.unwrap(), Some((2, b"two".to_vec())));
    assert_eq!(plain.leader().await.unwrap(), leader);
    assert!(leader.is_some());
}

/// Unlike in Postgres, where `a_standby_hears_of_a_commit`: the node's task that listens must neither spin nor report
/// a lost connection for ever, so it waits.
#[tokio::test]
async fn nobody_is_told_of_a_commit_in_memory() {
    let store = Store::memory();
    let mut tail = store.listen().await.unwrap();
    let now = store.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    store.append(1, 0, &[fact(now, b"1")], &[], &[], LEASE).await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(100), tail.recv()).await.is_err());
}

#[tokio::test]
async fn each_journal_in_memory_is_its_own_and_is_not_printed() {
    let (one, other) = (Store::memory(), Store::memory());
    let now = one.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    one.append(1, 0, &[NewFact { at: now, kind: "secret", payload: b"secret" }], &[], &[], LEASE).await.unwrap();
    assert_eq!((other.last_seq().await.unwrap(), other.leader().await.unwrap()), (0, None));
    // Values and params may hold secrets, and a store may be printed with what holds it.
    let printed = format!("{one:?}");
    assert!(!printed.contains("secret") && !printed.contains("115, 101"), "{printed}");
}

/// A local run ends long before its first day would be due.
#[tokio::test]
async fn a_journal_in_memory_has_no_archive() {
    let store = Store::memory();
    let now = store.take_over("a", "a:1", LEASE).await.unwrap().unwrap().now;
    store.append(1, 0, &[fact(now - 3 * 24 * 60 * 60 * 1000, b"1")], &[], &[], LEASE).await.unwrap();
    assert!(store.archiver().await.unwrap().is_none());
    assert_eq!(store.archived_after(0).await.unwrap(), None);
}
