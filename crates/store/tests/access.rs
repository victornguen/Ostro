//! The roles and grants beside the journal, against a real Postgres. Needs `TEST_DATABASE_URL`, and says so when it is
//! missing.
#![allow(clippy::unwrap_used, clippy::panic)]

use std::time::Duration;

use ostro_store::{Access, AccessChange, Actor, AuditFilter, Changed, Store, StoreError};
use serde_json::{Value as Json, json};
use sqlx::PgPool;

const LEASE: Duration = Duration::from_secs(60);
const HOLDER: &str = "access-a";

/// A database of the test's own, and a store on it that somebody leads in epoch 1.
async fn led(name: &str) -> Option<(String, Store, Store)> {
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        // In CI a skipped suite would show as a pass.
        assert!(
            std::env::var_os("CI").is_none(),
            "SKIPPED: TEST_DATABASE_URL is not set (and CI is set, so the suite fails)"
        );
        eprintln!("SKIPPED: TEST_DATABASE_URL is not set");
        return None;
    };
    let name = format!("ostro_test_access_{name}");
    let admin = PgPool::connect(&url).await.unwrap();
    for sql in [format!("drop database if exists {name} with (force)"), format!("create database {name}")] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
    }
    let url = format!("{}/{name}", url.rsplit_once('/').unwrap().0);
    let plain = Store::connect(&url, 0, 4).await.unwrap();
    plain.create().await.unwrap();
    plain.keep_partitions().await.unwrap(); // for the audit rows, as a leader does
    let leader = Store::connect_as(&url, 0, HOLDER).await.unwrap();
    assert_eq!(leader.take_over(HOLDER, "a:1", LEASE).await.unwrap().unwrap().epoch, 1);
    Some((url, plain, leader))
}

async fn drop_database(url: &str) {
    let (server, name) = url.rsplit_once('/').unwrap();
    let admin = PgPool::connect(&format!("{server}/postgres")).await.unwrap();
    let sql = format!("drop database {name} with (force)");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap();
}

fn asker() -> Actor {
    Actor { name: "alice".into(), proven: "oidc".into(), groups: words(&["data-eng", "ops"]), via: String::new() }
}

/// The rows about roles and grants, the newest first.
async fn rows(store: &Store) -> Vec<(String, String, Json)> {
    let rows = store.audit(&AuditFilter::default(), 1_000).await.unwrap().rows;
    assert!(rows.iter().all(|row| row.by == asker() && row.epoch == 1), "{rows:?}");
    rows.into_iter().map(|row| (row.action, row.target, row.details)).collect()
}

fn words(words: &[&str]) -> Vec<String> {
    words.iter().map(|word| (*word).to_owned()).collect()
}

fn put(name: &str, permissions: &[&str]) -> AccessChange {
    AccessChange::PutRole { name: name.into(), permissions: words(permissions) }
}

fn delete(name: &str) -> AccessChange {
    AccessChange::DeleteRole { name: name.into() }
}

fn grant(subject: &str, role: &str, built_in: bool) -> AccessChange {
    AccessChange::Grant { subject: subject.into(), role: role.into(), built_in }
}

fn revoke(subject: &str, role: &str, built_in: bool) -> AccessChange {
    AccessChange::Revoke { subject: subject.into(), role: role.into(), built_in }
}

#[tokio::test]
async fn the_change_that_makes_the_roles_tables_is_looked_for_and_made() {
    let Some((url, plain, _leader)) = led("schema").await else { return };
    let pool = PgPool::connect(&url).await.unwrap();
    plain.check_schema().await.unwrap();
    // As in a database of the build before.
    let undo = "drop table access_role, access_grant, access_version; delete from schema_change where version = 4";
    sqlx::raw_sql(undo).execute(&pool).await.unwrap();
    let lacks = plain.check_schema().await.unwrap_err().to_string();
    assert_eq!(lacks, "the schema lacks what this build needs: 0004 roles and grants");
    assert!(matches!(plain.access().await, Err(StoreError::Database(_))));
    plain.migrate().await.unwrap();
    plain.check_schema().await.unwrap();
    assert_eq!(plain.access().await.unwrap(), Access::default());
    drop_database(&url).await;
}

/// Each step, whether it changed something, and what is there then.
#[tokio::test]
async fn the_counter_moves_once_for_each_change_that_changed_something() {
    let Some((url, plain, _leader)) = led("steps").await else { return };
    let (alice, team) = ("user:oidc:alice", "group:data-eng");
    let steps = [
        (put("nightly", &["read", "run"]), true),
        (put("nightly", &["read", "run"]), false),
        (put("nightly", &["read"]), true),
        (grant(alice, "nightly", false), true),
        (grant(alice, "nightly", false), false),
        (grant(team, "nightly", false), true),
        (grant(team, "viewer", true), true),
        (revoke(alice, "viewer", true), false),
        (revoke(team, "viewer", true), true),
        (revoke(team, "viewer", true), false),
    ];
    let mut version = 0;
    for (change, changes) in steps {
        assert_eq!(plain.change_access(1, &change, &asker()).await.unwrap().anything, changes, "{change:?}");
        version += i64::from(changes);
        assert_eq!(plain.access_version().await.unwrap(), version, "{change:?}");
        assert_eq!(rows(&plain).await.len() as i64, version, "one row for each change, none for a no-op: {change:?}");
    }
    let there = plain.access().await.unwrap();
    assert_eq!(there.version, version);
    assert_eq!(there.roles, [("nightly".to_owned(), vec!["read".to_owned()])]);
    let named = |subject: &str| (subject.to_owned(), "nightly".to_owned());
    assert_eq!(there.grants, [named(team), named(alice)]);

    // A role that somebody has stays, and one that is not there is given to nobody.
    let granted = plain.change_access(1, &delete("nightly"), &asker()).await;
    assert!(matches!(granted, Err(StoreError::Granted { grants: 2, .. })), "{granted:?}");
    for unknown in [grant(alice, "nobody-made-it", false), revoke(alice, "nobody-made-it", false)] {
        let unknown = plain.change_access(1, &unknown, &asker()).await;
        assert!(matches!(&unknown, Err(StoreError::NoRole(name)) if name == "nobody-made-it"), "{unknown:?}");
    }
    assert_eq!(plain.access().await.unwrap(), there);
    assert_eq!(rows(&plain).await.len() as i64, version, "what is refused leaves no row");

    for subject in [alice, team] {
        assert!(plain.change_access(1, &revoke(subject, "nightly", false), &asker()).await.unwrap().anything);
    }
    for changes in [true, false] {
        let deleted = plain.change_access(1, &delete("nightly"), &asker()).await;
        assert_eq!(deleted.unwrap().anything, changes);
    }
    let empty = Access { version: version + 3, ..Access::default() };
    assert_eq!(plain.access().await.unwrap(), empty);
    drop_database(&url).await;
}

#[tokio::test]
async fn a_replaced_role_comes_with_what_it_was_and_how_many_have_it() {
    let Some((url, plain, _leader)) = led("replaced").await else { return };
    let put =
        async |permissions: &[&str]| plain.change_access(1, &put("nightly", permissions), &asker()).await.unwrap();
    assert_eq!(put(&["read"]).await, Changed { anything: true, role: Some((vec![], 0)) });
    for subject in ["group:a", "group:b"] {
        let granted = plain.change_access(1, &grant(subject, "nightly", false), &asker()).await.unwrap();
        assert_eq!(granted, Changed { anything: true, role: None });
    }
    assert_eq!(put(&["run", "admin"]).await, Changed { anything: true, role: Some((words(&["read"]), 2)) });

    // The same is in the rows, with what a role that goes could do.
    for subject in ["group:a", "group:b"] {
        plain.change_access(1, &revoke(subject, "nightly", false), &asker()).await.unwrap();
    }
    plain.change_access(1, &delete("nightly"), &asker()).await.unwrap();
    let row = |action: &str, target: &str, details| (action.to_owned(), target.to_owned(), details);
    let role = || json!({"role": "nightly"});
    let wanted = [
        row("DeleteRole", "nightly", json!({"before": ["run", "admin"]})),
        row("Revoke", "group:b", role()),
        row("Revoke", "group:a", role()),
        row("PutRole", "nightly", json!({"before": ["read"], "after": ["run", "admin"], "grants": 2})),
        row("Grant", "group:b", role()),
        row("Grant", "group:a", role()),
        row("PutRole", "nightly", json!({"before": null, "after": ["read"], "grants": 0})),
    ];
    assert_eq!(rows(&plain).await, wanted);
    drop_database(&url).await;
}

#[tokio::test]
async fn there_are_so_many_roles_and_grants_and_no_more() {
    let Some((url, plain, _leader)) = led("bound").await else { return };
    let pool = PgPool::connect(&url).await.unwrap();
    let nearly = "insert into access_role select 0, 'r' || n, array['read'] from generate_series(1, 999) n;
                  insert into access_grant select 0, 'group:' || n, 'r1' from generate_series(1, 9999) n;
                  insert into access_role select 1, 'r' || n, array['read'] from generate_series(1, 5) n";
    sqlx::raw_sql(nearly).execute(&pool).await.unwrap();
    for last in [put("last", &["read"]), grant("group:last", "last", false)] {
        assert!(plain.change_access(1, &last, &asker()).await.unwrap().anything);
    }
    let before = plain.access().await.unwrap();
    assert_eq!((before.roles.len(), before.grants.len()), (1_000, 10_000));
    for (more, most) in [(put("more", &["read"]), 1_000), (grant("group:more", "last", false), 10_000)] {
        let refused = plain.change_access(1, &more, &asker()).await;
        assert!(matches!(refused, Err(StoreError::Full { most: of, .. }) if of == most), "{more:?}: {refused:?}");
    }
    assert_eq!(plain.access().await.unwrap(), before);
    // What makes no more of them goes on.
    for (change, changes) in [
        (grant("group:last", "last", false), false),
        (put("last", &["run"]), true),
        (revoke("group:last", "last", false), true),
        (grant("group:more", "last", false), true),
    ] {
        assert_eq!(plain.change_access(1, &change, &asker()).await.unwrap().anything, changes, "{change:?}");
    }
    drop_database(&url).await;
}

/// As a build that knew more built-in roles leaves it when it is rolled back: what it gave can still be taken away.
#[tokio::test]
async fn a_grant_of_a_role_that_is_unknown_now_can_be_revoked() {
    let Some((url, plain, _leader)) = led("unknown").await else { return };
    plain.change_access(1, &grant("group:data-eng", "auditor", true), &asker()).await.unwrap();
    assert!(plain.change_access(1, &revoke("group:data-eng", "auditor", false), &asker()).await.unwrap().anything);
    assert_eq!(plain.access().await.unwrap().grants, []);
    drop_database(&url).await;
}

#[tokio::test]
async fn inv3_a_change_of_roles_with_an_old_epoch_writes_nothing() {
    let Some((url, plain, leader)) = led("fence").await else { return };
    let grant = grant("group:data-eng", "nightly", false);
    for change in [put("nightly", &["read"]), grant] {
        assert!(plain.change_access(1, &change, &asker()).await.unwrap().anything);
    }
    let (before, recorded) = (plain.access().await.unwrap(), rows(&plain).await);
    assert_eq!(recorded.len(), 2);
    leader.release(1).await.unwrap();
    let next = Store::connect_as(&url, 0, "access-b").await.unwrap();
    assert_eq!(next.take_over("access-b", "b:1", LEASE).await.unwrap().unwrap().epoch, 2);
    let changes = [
        put("nightly", &["admin"]),
        put("another", &["admin"]),
        delete("nightly"),
        revoke("group:data-eng", "nightly", false),
        super_user(),
    ];
    for epoch in [0, 1, 3] {
        for change in &changes {
            let refused = plain.change_access(epoch, change, &asker()).await;
            assert!(matches!(refused, Err(StoreError::Fenced(of)) if of == epoch), "{change:?}: {refused:?}");
        }
    }
    // Nor of a shard that nobody leads.
    let other = Store::connect(&url, 1, 1).await.unwrap();
    assert!(matches!(other.change_access(2, &super_user(), &asker()).await, Err(StoreError::Fenced(2))));
    assert_eq!(plain.access().await.unwrap(), before);

    // One that waits for the lease row while another core takes it finds the new epoch there.
    let pool = PgPool::connect(&url).await.unwrap();
    let mut takeover = pool.begin().await.unwrap();
    sqlx::query("update core_lease set epoch = 3").execute(&mut *takeover).await.unwrap();
    let (change, by) = (super_user(), asker());
    let (late, ()) = tokio::join!(plain.change_access(2, &change, &by), async {
        let sql = "select exists (select from pg_stat_activity where datname = current_database() \
                   and wait_event_type = 'Lock')";
        for _ in 0..1000 {
            if sqlx::query_scalar(sql).fetch_one(&pool).await.unwrap() {
                return takeover.commit().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("the change did not wait for the lease row");
    });
    assert!(matches!(late, Err(StoreError::Fenced(2))), "{late:?}");
    assert_eq!((plain.access().await.unwrap(), rows(&plain).await), (before, recorded));
    drop_database(&url).await;
}

/// The row stands alone before anything is removed, so a leader that is none any more must fail at it.
#[tokio::test]
async fn inv3_a_cleanup_is_recorded_only_under_the_lease_of_its_epoch() {
    let Some((url, plain, leader)) = led("cleanup").await else { return };
    let ages = json!({"journal_days": 30, "history_days": null, "audit_days": 7});
    plain.record_cleanup(1, &asker(), ages.clone()).await.unwrap();
    leader.release(1).await.unwrap();
    let next = Store::connect_as(&url, 0, "access-b").await.unwrap();
    assert_eq!(next.take_over("access-b", "b:1", LEASE).await.unwrap().unwrap().epoch, 2);
    for epoch in [0, 1, 3] {
        let refused = plain.record_cleanup(epoch, &asker(), ages.clone()).await;
        assert!(matches!(refused, Err(StoreError::Fenced(of)) if of == epoch), "{refused:?}");
    }
    assert_eq!(rows(&plain).await, [("Cleanup".to_owned(), "data".to_owned(), ages)]);
    drop_database(&url).await;
}

fn super_user() -> AccessChange {
    grant("user:token:mallory", "admin", true)
}

/// Without that, a role could go while it is being given.
#[tokio::test]
async fn a_role_is_not_deleted_beside_a_grant_of_it() {
    let Some((url, plain, _leader)) = led("race").await else { return };
    let (given, gone, by) = (grant("group:g", "r", false), delete("r"), asker());
    for _ in 0..50 {
        plain.change_access(1, &put("r", &["read"]), &asker()).await.unwrap();
        let (granted, deleted) = tokio::join!(plain.change_access(1, &given, &by), plain.change_access(1, &gone, &by));
        let there = plain.access().await.unwrap();
        match (&granted, &deleted) {
            (Ok(Changed { anything: true, .. }), Err(StoreError::Granted { grants: 1, .. })) => {
                assert_eq!(there.roles.len(), 1)
            }
            (Err(StoreError::NoRole(_)), Ok(Changed { anything: true, .. })) => assert!(there.grants.is_empty()),
            other => panic!("{other:?}"),
        }
        drop(plain.change_access(1, &revoke("group:g", "r", false), &asker()).await);
    }
    drop_database(&url).await;
}

#[tokio::test]
async fn a_journal_in_memory_has_no_roles_and_takes_none() {
    let memory = Store::memory();
    assert_eq!(memory.access().await.unwrap(), Access::default());
    assert_eq!(memory.access_version().await.unwrap(), 0);
    assert!(matches!(memory.change_access(0, &super_user(), &asker()).await, Err(StoreError::NoRoles)));
}
