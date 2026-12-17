//! Against a real Postgres. Needs `TEST_DATABASE_URL`, and says so when it is missing.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use ostro_core::graph::{Dag, Graph};
use ostro_core::model::*;
use ostro_core::{Config, Core};
use ostro_store::{Batch, RunFilter, Store, StoreError, XCom};
use serde_json::json;

const LEASE: Duration = Duration::from_secs(10);

/// A database of its own for each test.
async fn store(name: &str) -> Option<(Store, String)> {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
        return None;
    };
    let name = format!("ostro_test_{name}");
    let admin = sqlx::PgPool::connect(&url).await.unwrap();
    for sql in [format!("drop database if exists {name} with (force)"), format!("create database {name}")] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
    }
    let url = format!("{}/{name}", url.rsplit_once('/').unwrap().0);
    let store = Store::connect(&url, 0, 4).await.unwrap();
    store.migrate().await.unwrap();
    store.keep_partitions().await.unwrap();
    Some((store, url))
}

fn dag() -> Arc<Dag> {
    let task = |id: &str, after: &[&str]| {
        json!({"id": id, "after": after, "pool": "p", "pool_slots": 1, "priority": 1, "retries": 1,
               "retry_delay_ms": 1000, "retry_backoff": 1.0, "max_retry_delay_ms": null})
    };
    let graph: Graph = serde_json::from_value(json!({
        "format": 1, "dag_id": "d", "file": "d.py", "worker_group": "default", "catchup": true, "end_ms": null,
        "schedule": {"kind": "every", "ms": 60_000, "anchor": 0, "interval": false}, "start_ms": 1_767_225_600_000i64,
        "max_active_runs": 3, "max_active_tasks": 16, "tasks": [task("a", &[]), task("b", &["a"])]
    }))
    .unwrap();
    Arc::new(Dag::new(graph, "v1".into()).unwrap())
}

#[tokio::test]
async fn inv3_a_core_without_the_lease_writes_nothing() {
    let Some((store, _)) = store("fence").await else { return };
    let first = store.take_lease("one", Duration::from_millis(50)).await.unwrap().unwrap();
    assert_eq!(store.take_lease("two", LEASE).await.unwrap(), None, "the lease is still held");
    assert!(store.renew_lease(first.epoch, Duration::from_millis(50)).await.unwrap());
    tokio::time::sleep(Duration::from_millis(80)).await;
    let second = store.take_lease("two", LEASE).await.unwrap().unwrap();
    assert_eq!(second.epoch, first.epoch + 1);

    let batch = Batch { changes: vec![Change::Pool(PoolRow { name: "p".into(), slots: 1 })], xcoms: vec![] };
    assert!(matches!(store.commit(first.epoch, &batch).await, Err(StoreError::Fenced(1))));
    assert!(store.load().await.unwrap().pools.is_empty());
    assert!(!store.renew_lease(first.epoch, LEASE).await.unwrap());
    store.commit(second.epoch, &batch).await.unwrap();
    assert_eq!(store.load().await.unwrap().pools.len(), 1);
    assert_eq!(store.take_lease("two", LEASE).await.unwrap().unwrap().epoch, 3, "a restarted core need not wait");
}

/// A takeover in the middle of a batch must see all of it or make it fail.
#[tokio::test]
async fn inv3_a_takeover_waits_for_the_batch_that_is_being_written() {
    let Some((store, url)) = store("overlap").await else { return };
    store.take_lease("one", Duration::ZERO).await.unwrap().unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let mut old = pool.begin().await.unwrap();
    sqlx::query("select 1 from core_lease where epoch = 1 for share").execute(&mut *old).await.unwrap();
    sqlx::query("insert into pool values (0, 'late', 1)").execute(&mut *old).await.unwrap();
    let takeover = tokio::spawn({
        let store = store.clone();
        async move { store.take_lease("two", LEASE).await.unwrap().unwrap() }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!takeover.is_finished());
    old.commit().await.unwrap();
    assert_eq!(takeover.await.unwrap().epoch, 2);
    assert_eq!(store.load().await.unwrap().pools[0].name, "late");
}

#[tokio::test]
async fn inv5_the_journal_refuses_a_second_run_with_the_same_key() {
    let Some((store, _)) = store("unique").await else { return };
    let epoch = store.take_lease("one", LEASE).await.unwrap().unwrap().epoch;
    let mut core = Core::restore(epoch, Config::default(), store.load().await.unwrap(), 0).unwrap();
    let mut changes = core.handle(Event::PutDag(dag()), 1_767_225_600_000).changes;
    store.commit(epoch, &Batch { changes: changes.clone(), xcoms: vec![] }).await.unwrap();
    for change in &mut changes {
        if let Change::Run(run) = change {
            run.id += 1000;
        }
    }
    changes.retain(|change| matches!(change, Change::Run(_)));
    assert!(!changes.is_empty());
    let error = store.commit(epoch, &Batch { changes, xcoms: vec![] }).await.unwrap_err();
    assert!(error.to_string().contains("run_shard_dag_id_run_key_key"), "{error}");
}

/// Plays a few hundred events. After each batch, a core rebuilt from Postgres must equal the live one.
#[tokio::test]
async fn inv6_a_core_rebuilt_from_postgres_equals_the_live_one() {
    let Some((store, url)) = store("rebuild").await else { return };
    let lease = store.take_lease("one", LEASE).await.unwrap().unwrap();
    let mut now = 1_767_225_600_123;
    let mut core = Core::restore(lease.epoch, Config::default(), store.load().await.unwrap(), now).unwrap();
    let worker = "w".to_owned();
    let mut events = vec![
        Event::PutPool(PoolRow { name: "p".into(), slots: 2 }),
        Event::PutDag(dag()),
        Event::WorkerUp { worker: worker.clone(), group: "default".into(), capacity: 9, seq: 1, known: vec![] },
    ];
    let outcomes = [
        Outcome::Success { length: Some(3), skip: vec![] },
        Outcome::Failed { retry: true, delay_ms: None },
        Outcome::Reschedule { at: now + 90_000 },
        Outcome::Success { length: None, skip: vec![("b".into(), -1)] },
        Outcome::Skipped,
        Outcome::Lost,
    ];
    for step in 0..150 {
        let (mut batch, mut starts) = (Batch::default(), Vec::new());
        events.push(Event::Tick);
        for event in events.drain(..) {
            let output = core.handle(event, now);
            batch.changes.extend(output.changes);
            starts.extend(output.effects);
        }
        store.commit(lease.epoch, &batch).await.unwrap();
        let rebuilt = Core::restore(lease.epoch + 1, Config::default(), store.load().await.unwrap(), now).unwrap();
        assert_eq!(rebuilt.snapshot(), core.snapshot(), "after step {step}");
        for effect in starts {
            if let Effect::Start { start, .. } = effect {
                let (key, attempt) = (start.key, start.attempt);
                events.push(Event::Started { key, attempt });
                let outcome = outcomes[(attempt % 6) as usize].clone();
                events.push(Event::Finished { worker: worker.clone(), key, attempt, outcome });
            }
        }
        now += 20_017;
    }
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let (runs, finished, journal): (i64, i64, i64) =
        sqlx::query_as("select count(*), count(finished_at), (select count(*) from event) from run")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(runs > 10 && finished > 8 && journal > 100, "{runs} {finished} {journal}");
}

#[tokio::test]
async fn values_of_an_earlier_attempt_are_not_visible() {
    let Some((store, _)) = store("xcom").await else { return };
    let epoch = store.take_lease("one", LEASE).await.unwrap().unwrap().epoch;
    let mut core = Core::restore(epoch, Config::default(), store.load().await.unwrap(), 0).unwrap();
    let mut now = 1_767_225_600_000;
    let worker = "w".to_owned();
    let mut changes = Vec::new();
    for event in [
        Event::PutPool(PoolRow { name: "p".into(), slots: 1 }),
        Event::WorkerUp { worker: worker.clone(), group: "default".into(), capacity: 1, seq: 1, known: vec![] },
    ] {
        changes.extend(core.handle(event, now).changes);
    }
    let mut output = core.handle(Event::PutDag(dag()), now);
    for (outcome, keys) in [
        (Outcome::Failed { retry: true, delay_ms: None }, vec!["old", "both"]),
        (Outcome::Success { length: None, skip: vec![] }, vec!["both", "new"]),
    ] {
        changes.append(&mut output.changes);
        let start =
            output.effects.iter().find_map(|e| if let Effect::Start { start, .. } = e { Some(start) } else { None });
        let start = start.unwrap().clone();
        assert_eq!(start.task_id, "a");
        let (task, attempt) = (start.key, start.attempt);
        let finished = core.handle(Event::Finished { worker: worker.clone(), key: task, attempt, outcome }, now);
        changes.extend(finished.changes);
        let value = |key: &&str| XCom { task, key: key.to_string(), attempt, value: format!("\"{attempt}\"") };
        store
            .commit(epoch, &Batch { changes: std::mem::take(&mut changes), xcoms: keys.iter().map(value).collect() })
            .await
            .unwrap();
        for key in ["old", "both", "new"] {
            let found = store.xcoms("d", &start.run.run_key, "a", key, Some(-1)).await.unwrap();
            let expected = if keys.contains(&key) { vec![(-1, format!("\"{attempt}\""))] } else { vec![] };
            assert_eq!(found, expected, "{key}");
        }
        now += 1000;
        output = core.handle(Event::Tick, now);
    }
    assert_eq!(
        store.find_runs("d", &RunFilter { run_keys: vec!["nothing".into()], ..RunFilter::default() }).await.unwrap(),
        []
    );
}
